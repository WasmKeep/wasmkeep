//! The removal of an ended actor's ownership record and last history
//! ([ADR 0054], sections 3 to 5 and 7): the protocol, generic over
//! [`Store`] and [`Clock`] so the simulation in `sim/` drives this code.
//!
//! - [`Mark`]: the **removal mark** `wasmkeep-owner-removed 1`, written
//!   over an ownership record `If-Match` the version the remover's hold
//!   wrote. It ends the hold: no node writes over a mark except to finish
//!   it ([`finish`]), so it keeps every acquirer off while history goes.
//! - The **ended index** (`ended/<class>/<record>/<generation>`, an empty
//!   object, [`ended_key`]; for a record segment shortened with a hash,
//!   the name in its body, [`entry_body`]): a hint written after the
//!   release of an ended-shaped hold landed. Nothing is removed because
//!   it exists.
//! - [`remove`]: steps 3 to 7 of a removal, run by a holder at generation
//!   *G* that judged the actor ended: the app's generation floor raised to
//!   *G* ([`raise_floor`]), the mark, the history's deletes (only keys at
//!   or below *G*, [`removable`]), the mark's delete, the entries.
//! - [`finish`]: a mark older than [`stale_mark_ms`] finished by whoever
//!   meets it, after claiming it (a conditional write of the same mark
//!   with a new time): only one claimer goes on.
//!
//! Every request of [`remove`] and [`finish`] is fenced: `may_send` is
//! asked before each one (the caller's node lease valid, the app neither
//! deleted nor restoring, before a deadline taken before the lease's end),
//! each is bounded by the caller's `attempt` (#612), and the mark's
//! delete is never sent once `give_up` ended (a timer of
//! [`forget_delete_bound_ms`] made before the mark's write, or before the
//! claim). A store's DELETE takes no condition (`object_store` 0.14.2):
//! what is left is a delete already sent that the network holds past that
//! deadline (ADR 0054, Failure cases).
//!
//! [ADR 0054]: ../../../docs/adr/0054-ownership-records-that-are-removed.md

use crate::app_format::floor::Minor;
use crate::generation_floor::{self, FloorError, GenerationFloor};
use crate::lease::{BucketError, Clock, LeaseConfig, Version};
use crate::node_lease::forget_delete_bound_ms;
use crate::replication::{Listing, SegmentId};
use crate::state_root::{Family, StateRoot};
use crate::store::Store;

/// The mark's first line.
pub const MARK_HEADER: &str = "wasmkeep-owner-removed 1";

/// The release whose tree writes the mark and the ended index, and the
/// upgrade floor they need (ADR 0054, section 7).
pub const SINCE: Minor = Minor {
    major: 0,
    minor: 15,
};

/// The capability word every node that knows the mark and the ended
/// index announces.
pub const WORD: &str = "records-removed";

/// `ended_record_age` by default (ms): a record is removed once it was
/// not written for a day.
pub const DEFAULT_AGE_MS: u64 = 24 * 60 * 60 * 1000;

/// The least `ended_record_age` (ms), two hours: above an operator delete
/// request's expiry (one hour, ADR 0028, section 3) and far above the
/// bound on a late upload.
pub const MIN_AGE_MS: u64 = 2 * 60 * 60 * 1000;

/// How long a request a node sent may still be applied by the bucket
/// (ms): the late-write bound the nodes assume (`LATE_WRITES`, 40 s: the
/// bucket client's 30 s request timeout plus a lease's ttl at the
/// defaults).
pub const LATE_REQUEST_MS: u64 = 40_000;

/// How old a mark must be, by its own date on the reader's clock, before
/// it is claimed and finished by someone else: [`forget_delete_bound_ms`]
/// (after which no earlier writer of the mark sends its delete) plus
/// [`LATE_REQUEST_MS`] (after which none sent is still applied) plus the
/// skew allowed (51 s at the defaults). A claim never meets an earlier
/// DELETE still in flight: a remover's held DELETE landing on a claimed
/// mark, then the finisher's own DELETE landing on the record an
/// acquisition wrote over the absent key meanwhile, would delete a live
/// record. Longer than a node lease's mark
/// ([`crate::lease_removal::stale_mark_ms`]) for that reason: a holder
/// never writes its ownership record again, so a record deleted under it
/// is not noticed as a lost lease would be.
pub fn stale_mark_ms(config: &LeaseConfig) -> u64 {
    forget_delete_bound_ms(config)
        .saturating_add(LATE_REQUEST_MS)
        .saturating_add(config.max_skew_ms())
}

/// The removal mark (ADR 0054, section 4, step 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    /// *G*: the generation of the remover's hold, at or below which every
    /// history key it deletes lies, and to which the app's generation
    /// floor was raised before the mark was written.
    pub generation: u64,
    /// When it was written, or last claimed (the writer's clock, ms since
    /// the epoch).
    pub at_ms: u64,
}

impl Mark {
    /// The stored form, exactly.
    pub fn encode(&self) -> Vec<u8> {
        format!("{MARK_HEADER}\n{}\n{}\n", self.generation, self.at_ms).into_bytes()
    }

    /// A mark, if `body` is exactly one ([`Self::encode`]'s bytes, no
    /// more, no less).
    pub fn decode(body: &[u8]) -> Option<Self> {
        let rest = std::str::from_utf8(body)
            .ok()?
            .strip_prefix(MARK_HEADER)?
            .strip_prefix('\n')?;
        let mut lines = rest.split('\n');
        let generation = crate::recorded_head::number(lines.next()?)?;
        let at_ms = crate::recorded_head::number(lines.next()?)?;
        let mark = Self { generation, at_ms };
        (mark.encode() == body).then_some(mark)
    }

    /// Whether the mark is older than [`stale_mark_ms`] at `now_ms` (the
    /// reader's clock).
    pub fn stale(&self, now_ms: u64, config: &LeaseConfig) -> bool {
        now_ms.saturating_sub(self.at_ms) > stale_mark_ms(config)
    }
}

/// Whether a node adopts a local database of an actor whose history is
/// empty as its first snapshot (ADR 0054, section 4, "Local files on
/// other nodes"): only while no removal can have run in the app. A
/// removal raises the app's generation floor to its generation before
/// it deletes anything, so an app whose generation floor is above 0 may have
/// removed the actor: its local file is set aside, never adopted. A
/// replicated database can lack its sidecar (written without an fsync,
/// and after the upload lands), so no file is told apart by it.
pub fn adopts_local(generation_floor: u64) -> bool {
    generation_floor == 0
}

/// Whether the landed release of `hold` clears the actor's entries at or
/// below its generation (ADR 0054, section 3, amendment 16): the hold
/// restored an ended actor (`woke_ended`: a delete's own database at its
/// head) or replaced its database (an operator restore), it wrote since
/// (an upload of its own generation acknowledged, or a tail kept: writes
/// acknowledged on a witness), and its release is not ended-shaped itself
/// (`shaped`: that one writes an entry instead). An entry is a hint, so a
/// clear is never unsafe; without it idle expiry would skip the actor,
/// written again, until the removal pass judged it, and the pass waits
/// for a record unwritten for `ended_record_age`, which every wake of the
/// actor puts off. A later generation alone is no proof of a write (a
/// delete's second erase acquires and releases one generation up), so
/// only the hold that saw both ends decides.
pub fn release_clears(hold: &crate::node_lease::Hold, woke_ended: bool, shaped: bool) -> bool {
    use crate::recorded_head::Position;
    let wrote = matches!(
        hold.head.acknowledged,
        Some(Position::Known { generation, .. }) if generation == hold.generation
    );
    let tail = !matches!(hold.head.peers.released_tail(hold.generation), Ok(None));
    woke_ended && !shaped && (wrote || tail)
}

/// The ended index's folder of `class`, relative to the bucket prefix,
/// ending in `/`: `state/<t>/<a>/ended/<class>/`.
pub fn ended_class(root: &StateRoot, class: &str) -> String {
    format!("{}/", root.key(Family::Ended, class))
}

/// A possible fence above a delete (#661): just a segment, its snapshot
/// and a direct child in a later generation. Only the restored database
/// can prove the parent a delete and the child a fence.
pub fn possible_fence(listing: &Listing, count: usize) -> Option<(SegmentId, SegmentId)> {
    let (3, [a, b], [reset]) = (
        count,
        listing.segments.as_slice(),
        listing.snapshots.as_slice(),
    ) else {
        return None;
    };
    let (base, child) = if a.id == *reset { (a, b) } else { (b, a) };
    (base.id == *reset && child.parent() == *reset && child.id.generation > reset.generation)
        .then_some((*reset, child.id))
}

/// The ended index's folder of one actor, relative to the bucket prefix,
/// ending in `/`: `record` is the last segment of its ownership record's
/// key, as a listing of `owners/<class>/` shows it.
pub fn ended_actor(root: &StateRoot, class: &str, record: &str) -> String {
    format!("{}{record}/", ended_class(root, class))
}

/// The entry of the hold at `generation`: a fresh key per hold, so no
/// write recreates a key a removal may be deleting (ADR 0054, section 3).
pub fn ended_key(root: &StateRoot, class: &str, record: &str, generation: u64) -> String {
    format!("{}{generation:020}", ended_actor(root, class, record))
}

/// The first line of an entry's body, when it has one (#610).
pub const ENTRY_HEADER: &str = "wasmkeep-ended 1";

/// The body of an entry whose record's key segment cannot be told back
/// into the actor's name (a long name shortened with a hash): the header
/// line, then the name, to the end of the body. Every other entry is
/// empty, as 0.15 writes them. A reader of 0.15 lists entries by key and
/// never reads a body.
pub fn entry_body(name: &str) -> Vec<u8> {
    format!("{ENTRY_HEADER}\n{name}").into_bytes()
}

/// The actor's name an entry's body carries ([`entry_body`]), if it is
/// one: `None` for an empty body or anything else. A hint: the reader
/// checks that the name gives the entry's record segment before using it.
pub fn entry_name(body: &[u8]) -> Option<&str> {
    let name = std::str::from_utf8(body)
        .ok()?
        .strip_prefix(ENTRY_HEADER)?
        .strip_prefix('\n')?;
    (!name.is_empty()).then_some(name)
}

/// An entry's record segment and generation, from its key relative to
/// its class folder (`<record>/<generation>`); `None` for anything else.
pub fn parse_entry(rest: &str) -> Option<(&str, u64)> {
    let (record, generation) = rest.rsplit_once('/')?;
    if record.is_empty()
        || record.contains('/')
        || generation.len() != 20
        || !generation.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some((record, generation.parse().ok()?))
}

/// The history keys (relative to the actor's prefix) a removal at `g`
/// deletes, in their order: every object older than the head first, then
/// the snapshot at the head, then the segment at the head; any prefix of
/// these deletes leaves an empty database to restore, or nothing. Only
/// keys of a segment or a snapshot whose generation, and whose parent's
/// for a segment, is at or below `g`: anything else (another shape, or a
/// key above `g`) is left, and given apart.
pub fn removable(keys: &[String], g: u64) -> (Vec<String>, Vec<String>) {
    let mut kept = Vec::new();
    let mut deletable: Vec<(SegmentId, u8, String)> = Vec::new();
    for key in keys {
        let one = Listing::from_keys([key.as_str()]);
        let at = match (one.segments.as_slice(), one.snapshots.as_slice()) {
            ([s], []) if s.id.generation <= g && s.parent_generation <= g => (s.id, 2),
            ([], [id]) if id.generation <= g => (*id, 1),
            _ => {
                kept.push(key.clone());
                continue;
            }
        };
        deletable.push((at.0, at.1, key.clone()));
    }
    let head = deletable.iter().map(|(id, _, _)| *id).max();
    // Older objects first (in key order), then the head's snapshot, then
    // the head's segment.
    deletable.sort_by_key(|(id, kind, key)| (Some(*id) == head, *kind, key.clone()));
    (deletable.into_iter().map(|(_, _, key)| key).collect(), kept)
}

/// Why a removal or a finish stopped before its end.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RemovalError {
    /// `may_send` said no before a request: this node's lease, the app's
    /// fences, or the deadline. Nothing more was sent.
    #[error("fenced: no request sent past this node's lease or the app's fences")]
    Fenced,
    /// The app's generation floor cannot be raised (unreadable, absent,
    /// or the bucket did not answer).
    #[error("raising the generation floor: {0}")]
    Floor(String),
    /// The bucket did not answer a request.
    #[error("the bucket: {0}")]
    Bucket(String),
}

impl From<BucketError> for RemovalError {
    fn from(e: BucketError) -> Self {
        Self::Bucket(e.to_string())
    }
}

/// How a removal or a finish ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removed {
    /// The mark, the history and the entries are gone.
    Done,
    /// The mark's condition failed: the record is not the hold's (another
    /// node took the actor), or another finisher claimed the mark first.
    /// Nothing of the history was deleted.
    Changed,
    /// The mark stays (its delete given up, or a request fenced after it
    /// was written): a finisher ends it once it is stale.
    Unfinished,
}

/// Deliberate faults of a removal, for a simulation's broken variants
/// only (simulation builds).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fault {
    /// The real code.
    #[default]
    None,
    /// The remover raises the floor after its mark, once the mark is
    /// deleted, not before the mark. (Raised between the mark's write and
    /// its delete, it would still be in time: every acquirer waits for
    /// the mark, and a finisher raises it too.)
    FloorAfterMark,
    /// The remover sends past its lease and its deadline: a remover paused
    /// after its mark that comes back.
    Unfenced,
    /// A finisher deletes without claiming the mark first.
    Unclaimed,
    /// The remover skips the floor's raise whenever its round raised the
    /// floor at all, even below its own generation: a round's raise
    /// trusted past what it covered (ADR 0054, amendment 26).
    CoverTrusted,
    /// The mark's delete goes through the client that repeats a request whose answer
    /// was a 5xx, though it took effect.
    MarkRepeated,
}

/// Removal jobs at once, at the least: what a round with little to remove
/// runs, as every pass did before 0.17.
pub const JOBS_MIN: usize = 4;

/// Removal jobs at once, at the most: half the node's restore reads at
/// once (32, `RESTORE_READS` in the server), since a job may restore its
/// actor (a deleted actor's snapshot takes a read), and the requests'
/// restores keep the other half.
pub const JOBS_MAX: usize = 16;

/// Actors a round of the pass examines, at most: four times the jobs it
/// may run, so a full round can keep [`JOBS_MAX`] busy though some are
/// not due, and the floor is raised once for many removals.
pub const ROUND: usize = 4 * JOBS_MAX;

/// Removal jobs at once for a round with `due` actors to remove, `room`
/// resident slots to spare on the node (ADR 0054, amendment 26): as many
/// as are due, from [`JOBS_MIN`] to [`JOBS_MAX`], and above [`JOBS_MIN`]
/// only into the room, since a job holds a resident slot while it runs and
/// a removal never makes room by evicting an actor in use.
#[must_use]
pub fn jobs_for(due: usize, room: usize) -> usize {
    due.clamp(JOBS_MIN, JOBS_MAX).min(room).max(JOBS_MIN)
}

/// Up to `max` items taken from `queues` in turn, one from each queue
/// that has any, then the next round (ADR 0054, amendment 26: a class's
/// backlog no longer holds back the classes that sort after it). Each
/// comes with the index of its queue.
pub fn in_turn<T>(queues: &mut [std::collections::VecDeque<T>], max: usize) -> Vec<(usize, T)> {
    let mut taken = Vec::new();
    while taken.len() < max {
        let before = taken.len();
        for (i, queue) in queues.iter_mut().enumerate() {
            if taken.len() == max {
                break;
            }
            if let Some(item) = queue.pop_front() {
                taken.push((i, item));
            }
        }
        if taken.len() == before {
            break;
        }
    }
    taken
}

/// The generation a round raises the app's floor to before any of its
/// removals: the highest a removal of the round can hold. A removal
/// acquires the record only unchanged since the pass read it
/// (`Owners::acquire_unchanged`), one generation above it, so the round
/// knows each one. A record at the last generation cannot be held, so
/// it counts for nothing here and its removal fails alone. `None`:
/// nothing to remove.
#[must_use]
pub fn round_floor(record_generations: impl IntoIterator<Item = u64>) -> Option<u64> {
    record_generations
        .into_iter()
        .filter_map(|g| g.checked_add(1))
        .max()
}

/// Whether the pass after one that removed `removed` actors waits a pass
/// period first: not when the pass was cut short (`cut`: at its cap of
/// jobs, at its time, or at a class's page limit) after it removed some,
/// since a backlog is left, unless every class has wrapped (its end
/// listed, or its listing failed) since the last wait (`wrapped`): a
/// whole cycle of the index ran. A pass that reached the index's end, met
/// only entries not due yet, or whose jobs all failed or were refused,
/// waits: a bucket that refuses every removal is not asked again at once.
/// So the pass rests at least once a cycle, however long each class and
/// whatever trickle of due actors it meets.
#[must_use]
pub fn waits_after(removed: usize, cut: bool, wrapped: bool) -> bool {
    wrapped || !(cut && removed > 0)
}

/// Where one removal reads and writes, relative to the bucket prefix as
/// the store spells keys.
#[derive(Debug, Clone)]
pub struct Keys {
    /// The ownership record.
    pub record: String,
    /// The app's generation floor ([`generation_floor::key`]).
    pub floor: String,
    /// The actor's history prefix, ending in `/`.
    pub history: String,
    /// The actor's folder of the ended index ([`ended_actor`]).
    pub ended: String,
}

/// Raises the app's generation floor to at least `g`, keeping its
/// `markers` field: a conditional replace on the version read, a lost race
/// read again (8 tries). An absent or unreadable floor is never written
/// (one deleted with its app is never created again): the removal stops
/// there, as every seed would. `may_send` is asked before each write.
///
/// # Errors
/// [`RemovalError::Floor`], or [`RemovalError::Fenced`].
pub async fn raise_floor<S: Store, F: std::future::Future<Output = ()>>(
    store: &S,
    key: &str,
    g: u64,
    may_send: &impl Fn() -> bool,
    attempt: &impl Fn() -> F,
) -> Result<(), RemovalError> {
    raise(store, key, g, true, may_send, attempt)
        .await
        .map(|_| ())
}

/// [`raise_floor`] for a round of the removal pass (amendment 26), only
/// from a floor already above 0: `Ok(false)`, nothing written, while it
/// is 0. The first raise of an app's floor turns off the adoption of a
/// local database over an empty history ([`adopts_local`]), so it stays
/// with a removal whose actor was judged ended first, as before.
///
/// # Errors
/// [`RemovalError::Floor`], or [`RemovalError::Fenced`].
pub async fn raise_floor_above_zero<S: Store, F: std::future::Future<Output = ()>>(
    store: &S,
    key: &str,
    g: u64,
    may_send: &impl Fn() -> bool,
    attempt: &impl Fn() -> F,
) -> Result<bool, RemovalError> {
    raise(store, key, g, false, may_send, attempt).await
}

/// [`raise_floor`], from 0 too only if `from_zero`: whether the floor is
/// at least `g` after.
async fn raise<S: Store, F: std::future::Future<Output = ()>>(
    store: &S,
    key: &str,
    g: u64,
    from_zero: bool,
    may_send: &impl Fn() -> bool,
    attempt: &impl Fn() -> F,
) -> Result<bool, RemovalError> {
    let floor = |e: FloorError| RemovalError::Floor(e.to_string());
    let no_answer = || RemovalError::Floor("no answer from the bucket in time".to_owned());
    for _ in 0..8 {
        let (found, version) = bounded(generation_floor::read(store, key), attempt())
            .await
            .ok_or_else(no_answer)?
            .map_err(floor)?;
        let Some(version) = version else {
            return Err(RemovalError::Floor(format!(
                "the app's generation floor `{key}` is absent"
            )));
        };
        if found.generation >= g {
            return Ok(true);
        }
        if found.generation == 0 && !from_zero {
            return Ok(false);
        }
        if !may_send() {
            return Err(RemovalError::Fenced);
        }
        let to = GenerationFloor {
            generation: g,
            markers: found.markers,
        };
        match bounded(store.replace(key, to.encode(), &version), attempt()).await {
            Some(Ok(_)) => return Ok(true),
            Some(Err(BucketError::Conflict)) => {}
            Some(Err(e)) => return Err(RemovalError::Floor(e.to_string())),
            None => return Err(no_answer()),
        }
    }
    Err(RemovalError::Floor(
        "other writers changed it on every try".to_owned(),
    ))
}

/// `work`'s output, or `None` once `give_up` ended first (polled first,
/// every time: a deadline already passed sends nothing).
async fn before<T>(
    work: impl std::future::Future<Output = T>,
    give_up: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
) -> Option<T> {
    use std::task::Poll;
    let mut work = std::pin::pin!(work);
    let mut give_up = give_up;
    std::future::poll_fn(|cx| {
        if give_up.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        work.as_mut().poll(cx).map(Some)
    })
    .await
}

/// `work`'s output, or `None` once `timer` (one request's bound, made for
/// it: the caller's lease attempt, #612) ended first.
async fn bounded<T>(
    work: impl std::future::Future<Output = T>,
    timer: impl std::future::Future<Output = ()>,
) -> Option<T> {
    let timer = std::pin::pin!(timer);
    before(work, timer).await
}

/// One removal, steps 3 to 7 (ADR 0054, section 4), by the holder at
/// generation `g` of the record at `keys.record`, written at `held`
/// (the version its acquisition wrote), whose restore judged the actor
/// ended; `history` is what that judgment listed (keys relative to the
/// history prefix). `give_up` is a timer of [`forget_delete_bound_ms`]
/// made before this call. `covered`: a floor the caller's round of
/// removals raised before this removal began, answered, in the lease
/// epoch this removal is fenced in (0: none); step 3 is skipped when it is
/// at or above `g` (ADR 0054, amendment 26).
///
/// 3. The generation floor raised to `g`: from here, a record seeded for
///    the actor is above `g`. Not sent when `covered` is at or above `g`:
///    the floor never goes down within an incarnation of the app, so it is
///    already there.
/// 4. The mark written `If-Match` `held`: a failed condition (the node's
///    lease lapsed and another took the actor) stops with
///    [`Removed::Changed`]; the floor raised is harmless.
/// 5. The history's deletes ([`removable`]: keys at or below `g` only).
/// 6. The mark's delete, unconditional, before `give_up`.
/// 7. The actor's ended entries at or below `g`.
///
/// # Errors
/// Fenced before the mark, the floor, or the bucket: nothing of the
/// history deleted. After the mark, a stop is [`Removed::Unfinished`].
#[allow(clippy::too_many_arguments)]
pub async fn remove<S: Store, C: Clock, F: std::future::Future<Output = ()>>(
    store: &S,
    clock: &C,
    keys: &Keys,
    g: u64,
    held: &Version,
    history: &[String],
    covered: u64,
    may_send: impl Fn() -> bool,
    give_up: impl std::future::Future<Output = ()>,
    attempt: impl Fn() -> F,
    #[cfg(madsim)] fault: Fault,
) -> Result<Removed, RemovalError> {
    #[cfg(madsim)]
    let (floor_first, fenced) = (fault != Fault::FloorAfterMark, fault != Fault::Unfenced);
    #[cfg(not(madsim))]
    let (floor_first, fenced) = (true, true);
    // A broken variant trusts any raise of its round, even one below `g`.
    #[cfg(madsim)]
    let covered = if fault == Fault::CoverTrusted && covered > 0 {
        u64::MAX
    } else {
        covered
    };
    // A broken variant's remover sends whatever its lease or its deadline
    // say.
    let may_send = || !fenced || may_send();
    let give_up = async {
        if fenced {
            give_up.await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let mut give_up = std::pin::pin!(give_up);
    if floor_first && g > covered {
        if !may_send() {
            return Err(RemovalError::Fenced);
        }
        raise_floor(store, &keys.floor, g, &may_send, &attempt).await?;
    }
    if !may_send() {
        return Err(RemovalError::Fenced);
    }
    let mark = Mark {
        generation: g,
        at_ms: clock.now_ms(),
    };
    // No answer in time: a write without an answer, which the caller's
    // release then finds (a mark that landed is finished once stale).
    match bounded(store.replace(&keys.record, mark.encode(), held), attempt()).await {
        Some(Ok(_)) => {}
        Some(Err(BucketError::Conflict)) => return Ok(Removed::Changed),
        Some(Err(e)) => return Err(e.into()),
        None => {
            return Err(RemovalError::Bucket(
                "no answer to the mark's write in time".to_owned(),
            ));
        }
    }
    let done = finish_after_mark(
        store,
        keys,
        g,
        history,
        &may_send,
        give_up.as_mut(),
        &attempt,
        #[cfg(madsim)]
        fault,
    )
    .await;
    // A broken variant raises the floor only once its mark is gone.
    if !floor_first && done == Removed::Done {
        let _ = raise_floor(store, &keys.floor, g, &may_send, &attempt).await;
    }
    Ok(done)
}

/// Steps 5 to 7, after the mark (or its claim): the history's deletes,
/// the mark's delete before `give_up`, the entries, each request also
/// within `attempt`. A request with no answer leaves the mark for a
/// finisher; the mark's delete is never sent twice, not by the bucket's client
/// either: whoever finds the record gone may create it at once, and a repeat of a
/// delete that took effect would erase that one under its owner. One that got no
/// answer, or a 5xx, may still land later, so nobody sends another before the mark is
/// stale ([`stale_mark_ms`]).
#[cfg_attr(madsim, allow(clippy::too_many_arguments))] // the fault
async fn finish_after_mark<S: Store, F: std::future::Future<Output = ()>>(
    store: &S,
    keys: &Keys,
    g: u64,
    history: &[String],
    may_send: &impl Fn() -> bool,
    mut give_up: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
    attempt: &impl Fn() -> F,
    #[cfg(madsim)] fault: Fault,
) -> Removed {
    for key in removable(history, g).0 {
        if !may_send() {
            return Removed::Unfinished;
        }
        let key = format!("{}{key}", keys.history);
        if !matches!(
            before(bounded(store.delete(&key), attempt()), give_up.as_mut()).await,
            Some(Some(Ok(())))
        ) {
            return Removed::Unfinished;
        }
    }
    if !may_send() {
        return Removed::Unfinished;
    }
    let delete = async {
        #[cfg(madsim)]
        if fault == Fault::MarkRepeated {
            return store.delete(&keys.record).await;
        }
        store.delete_once(&keys.record).await
    };
    if !matches!(
        before(bounded(delete, attempt()), give_up.as_mut()).await,
        Some(Some(Ok(())))
    ) {
        return Removed::Unfinished;
    }
    // The entries: a hint, past the mark's own life. One left is cleared
    // by the next pass that finds the record absent or changed.
    if may_send() {
        delete_entries(store, &keys.ended, g, attempt).await;
    }
    Removed::Done
}

/// Deletes the entries under `folder` (an actor's ended folder) of a
/// generation at or below `g`, each request within `attempt`; a failure
/// leaves them for the pass.
pub async fn delete_entries<S: Store, F: std::future::Future<Output = ()>>(
    store: &S,
    folder: &str,
    g: u64,
    attempt: &impl Fn() -> F,
) {
    let Some(Ok(listed)) = bounded(store.list(folder), attempt()).await else {
        return;
    };
    for meta in listed {
        let Some(rest) = meta.key.strip_prefix(folder) else {
            continue;
        };
        let Some(generation) = rest
            .parse::<u64>()
            .ok()
            .filter(|_| rest.len() == 20 && rest.bytes().all(|b| b.is_ascii_digit()))
        else {
            continue;
        };
        if generation <= g
            && !matches!(
                bounded(store.delete(&meta.key), attempt()).await,
                Some(Ok(()))
            )
        {
            return;
        }
    }
}

/// Finishes the stale mark `read` found at `keys.record` under `version`
/// (ADR 0054, section 4, "A mark met by others"): claims it (the same
/// mark, a new time, `If-Match` `version`: only one claimer succeeds),
/// raises the floor to its *G* in case, lists the actor's history and
/// deletes only keys at or below *G*, then deletes the mark before
/// `give_up` (a timer made before this call, so before the claim) and the
/// entries. A mark not stale yet is left: [`Removed::Unfinished`].
///
/// # Errors
/// Fenced before the claim, or the bucket did not answer the claim.
#[allow(clippy::too_many_arguments)]
pub async fn finish<S: Store, C: Clock, F: std::future::Future<Output = ()>>(
    store: &S,
    clock: &C,
    config: &LeaseConfig,
    keys: &Keys,
    read: Mark,
    version: &Version,
    may_send: impl Fn() -> bool,
    give_up: impl std::future::Future<Output = ()>,
    attempt: impl Fn() -> F,
    #[cfg(madsim)] fault: Fault,
) -> Result<Removed, RemovalError> {
    let mut give_up = std::pin::pin!(give_up);
    if !read.stale(clock.now_ms(), config) {
        return Ok(Removed::Unfinished);
    }
    if !may_send() {
        return Err(RemovalError::Fenced);
    }
    #[cfg(madsim)]
    let claim = fault != Fault::Unclaimed;
    #[cfg(not(madsim))]
    let claim = true;
    if claim {
        let claimed = Mark {
            generation: read.generation,
            at_ms: clock.now_ms(),
        };
        // Bounded by the mark's deadline alone, not by one request's
        // `attempt` (#702): a claim cut short may still land and date the
        // mark again, so on a slow bucket each meeting would put the
        // finish off again. Past the deadline nothing more is sent anyway.
        match before(
            store.replace(&keys.record, claimed.encode(), version),
            give_up.as_mut(),
        )
        .await
        {
            Some(Ok(_)) => {}
            Some(Err(BucketError::Conflict)) => return Ok(Removed::Changed),
            Some(Err(e)) => return Err(e.into()),
            None => return Ok(Removed::Unfinished),
        }
    }
    let g = read.generation;
    if !may_send() {
        return Ok(Removed::Unfinished);
    }
    if raise_floor(store, &keys.floor, g, &may_send, &attempt)
        .await
        .is_err()
    {
        return Ok(Removed::Unfinished);
    }
    if !may_send() {
        return Ok(Removed::Unfinished);
    }
    let Some(Ok(listed)) = bounded(store.list(&keys.history), attempt()).await else {
        return Ok(Removed::Unfinished);
    };
    let history: Vec<String> = listed
        .into_iter()
        .filter_map(|m| m.key.strip_prefix(&keys.history).map(str::to_owned))
        .collect();
    Ok(finish_after_mark(
        store,
        keys,
        g,
        &history,
        &may_send,
        give_up.as_mut(),
        &attempt,
        #[cfg(madsim)]
        fault,
    )
    .await)
}

/// The deadline of a mark's delete (ms from the moment the timer is
/// made): [`forget_delete_bound_ms`].
pub fn delete_bound_ms(config: &LeaseConfig) -> u64 {
    forget_delete_bound_ms(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::{Segment, segment_key, snapshot_key};

    fn seg(txid: u64, generation: u64, parent: u64) -> String {
        segment_key(&Segment {
            id: SegmentId { generation, txid },
            parent_generation: parent,
        })
    }

    fn fence_candidate(generation: u64, snapshot: SegmentId) -> Option<(SegmentId, SegmentId)> {
        let keys = [seg(9, 4, 3), seg(10, generation, 4), snapshot_key(snapshot)];
        possible_fence(
            &Listing::from_keys(keys.iter().map(String::as_str)),
            keys.len(),
        )
    }

    #[test]
    fn removal_keeps_same_generation() {
        let reset = SegmentId {
            generation: 4,
            txid: 9,
        };
        assert!(fence_candidate(5, reset).is_some());
        assert_eq!(fence_candidate(4, reset), None);
    }

    #[test]
    fn removal_keeps_lower_generation() {
        assert_eq!(
            fence_candidate(
                3,
                SegmentId {
                    generation: 4,
                    txid: 9
                }
            ),
            None
        );
    }

    #[test]
    fn removal_keeps_child_snapshot() {
        assert_eq!(
            fence_candidate(
                5,
                SegmentId {
                    generation: 5,
                    txid: 10
                }
            ),
            None
        );
    }

    #[test]
    fn a_mark_is_never_read_as_a_record() {
        let mark = Mark {
            generation: 42,
            at_ms: 1_700_000_000_000,
        };
        assert_eq!(
            mark.encode(),
            b"wasmkeep-owner-removed 1\n42\n1700000000000\n"
        );
        assert_eq!(Mark::decode(&mark.encode()), Some(mark));
        for junk in [
            "wasmkeep-owner-removed 1\n42\n1700000000000",
            "wasmkeep-owner-removed 1\n42\n1700000000000\n\n",
            "wasmkeep-owner-removed 1\n042\n1700000000000\n",
            "wasmkeep-owner-removed 1\n42\n",
            "wasmkeep-owner-removed 2\n42\n1\n",
            "wasmkeep-owner 1\n- -\n42\n",
            "wasmkeep-owner-removed 1\n-1\n1\n",
        ] {
            assert_eq!(Mark::decode(junk.as_bytes()), None, "{junk:?}");
        }
        // Never a record, nor a record a mark.
        assert_eq!(crate::node_lease::OwnerRecord::decode(&mark.encode()), None);
    }

    #[test]
    fn a_mark_is_stale_past_the_age_of_a_lease_mark() {
        let config = LeaseConfig::default_safe();
        let mark = Mark {
            generation: 1,
            at_ms: 1_000,
        };
        let age = stale_mark_ms(&config);
        assert!(age > forget_delete_bound_ms(&config) + LATE_REQUEST_MS + config.max_skew_ms() - 1);
        assert!(!mark.stale(1_000 + age, &config));
        assert!(mark.stale(1_001 + age, &config));
        assert!(!mark.stale(0, &config));
    }

    #[test]
    fn only_a_hold_that_wrote_over_an_ended_actor_clears_its_entries() {
        use crate::recorded_head::Position;
        let at = |acknowledged: Option<Position>| crate::node_lease::Hold {
            key: "state/acme/shop/owners/c/x".into(),
            generation: 5,
            version: Version("v5".into()),
            previous: None,
            died_at_ms: None,
            head: crate::hold_cell::HoldHead {
                acknowledged,
                ..Default::default()
            },
        };
        let known = |generation| Position::Known {
            generation,
            txid: 9,
            checksum: 0,
        };
        // Woken from a delete's database (its reset at 4) and written: the
        // entries go.
        assert!(release_clears(&at(Some(known(5))), true, false));
        // Only read, as a second erase or an idle pass is: the actor is
        // still ended, its entries stay.
        assert!(!release_clears(&at(Some(known(4))), true, false));
        assert!(!release_clears(&at(Some(Position::Empty)), true, false));
        assert!(!release_clears(&at(None), true, false));
        // Written, but not woken from an ended actor: no entry to clear,
        // and no request spent looking.
        assert!(!release_clears(&at(Some(known(5))), false, false));
        // Written, then deleted again under the same hold: its release
        // writes an entry instead.
        assert!(!release_clears(&at(Some(known(5))), true, true));
        // Deleted under the hold but not ended-shaped at its release (the
        // snapshot after the reset failed, a tail kept): the node forgot
        // that the hold woke an ended actor when the reset shipped, so
        // nothing is cleared, and the old entry still marks the actor.
        assert!(!release_clears(&at(Some(known(5))), false, false));
    }

    #[test]
    fn an_ended_entry_is_a_hint_and_junk_is_skipped() {
        let root = StateRoot::new("p", "acme", "shop");
        let key = ended_key(&root, "chat", "%52oom", 7);
        assert_eq!(
            key,
            "state/acme/shop/ended/chat/%52oom/00000000000000000007"
        );
        let rest = key.strip_prefix(&ended_class(&root, "chat")).unwrap();
        assert_eq!(parse_entry(rest), Some(("%52oom", 7)));
        for junk in [
            "a/7",
            "a/b/00000000000000000007",
            "/00000000000000000007",
            "a",
        ] {
            assert_eq!(parse_entry(junk), None, "{junk:?}");
        }
        assert_eq!(
            parse_entry(&format!("x/{:020}", u64::MAX)),
            Some(("x", u64::MAX))
        );
    }

    /// A bucket that never answers a request whose key contains `stall`
    /// (`what`: `get`, `replace`, `list` or `delete`), and passes every
    /// other one to memory.
    struct Stalled {
        inner: crate::object_store::ObjectStoreBucket,
        what: &'static str,
        stall: &'static str,
        /// Answered this late instead of never.
        slow: Option<std::time::Duration>,
    }

    impl Stalled {
        async fn gate(&self, what: &str, key: &str) {
            if what == self.what && key.contains(self.stall) {
                match self.slow {
                    Some(late) => tokio::time::sleep(late).await,
                    None => std::future::pending::<()>().await,
                }
            }
        }
    }

    impl crate::lease::Bucket for Stalled {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            self.gate("get", key).await;
            self.inner.get(key).await
        }
        async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
            self.inner.create(key, body).await
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            self.gate("replace", key).await;
            self.inner.replace(key, body, expected).await
        }
    }

    impl Store for Stalled {
        async fn list(&self, prefix: &str) -> Result<Vec<crate::store::ObjectMeta>, BucketError> {
            self.gate("list", prefix).await;
            Store::list(&self.inner, prefix).await
        }
        async fn list_page(
            &self,
            prefix: &str,
            after: Option<&str>,
            max: usize,
        ) -> Result<crate::store::Page, BucketError> {
            self.gate("list", prefix).await;
            self.inner.list_page(prefix, after, max).await
        }
        async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
            self.inner.list_dirs(prefix).await
        }
        async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
            self.inner.copy(from, to).await
        }
        async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
            Store::put(&self.inner, key, body).await
        }
        async fn delete(&self, key: &str) -> Result<(), BucketError> {
            self.gate("delete", key).await;
            Store::delete(&self.inner, key).await
        }
        async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
            self.gate("delete", key).await;
            self.inner.delete_once(key).await
        }
    }

    /// A bucket behind a gateway that loses the answer of the first DELETE of the
    /// record, which took effect. An acquirer creates the record at once; the bucket's
    /// client, where it repeats requests, then sends the DELETE again.
    struct AnswerLost {
        inner: crate::object_store::ObjectStoreBucket,
        /// The record of the acquirer that came in between.
        next: Vec<u8>,
    }
    impl AnswerLost {
        /// The first DELETE, and what the acquirer does then.
        async fn first(&self, key: &str) -> Result<(), BucketError> {
            use crate::lease::Bucket as _;
            Store::delete(&self.inner, key).await?;
            self.inner.create(key, self.next.clone()).await.map(drop)
        }
    }
    impl crate::lease::Bucket for AnswerLost {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            self.inner.get(key).await
        }
        async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
            self.inner.create(key, body).await
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            self.inner.replace(key, body, expected).await
        }
    }
    impl Store for AnswerLost {
        async fn list(&self, prefix: &str) -> Result<Vec<crate::store::ObjectMeta>, BucketError> {
            Store::list(&self.inner, prefix).await
        }
        async fn list_page(
            &self,
            prefix: &str,
            after: Option<&str>,
            max: usize,
        ) -> Result<crate::store::Page, BucketError> {
            self.inner.list_page(prefix, after, max).await
        }
        async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
            self.inner.list_dirs(prefix).await
        }
        async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
            self.inner.copy(from, to).await
        }
        async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
            Store::put(&self.inner, key, body).await
        }
        async fn delete(&self, key: &str) -> Result<(), BucketError> {
            if key.contains("/owners/") {
                self.first(key).await?;
            }
            Store::delete(&self.inner, key).await
        }
        async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
            assert!(key.contains("/owners/"), "{key} is never written again");
            self.first(key).await?;
            Err(BucketError::Unavailable("502".into()))
        }
    }

    /// The mark's DELETE took effect, its answer was lost, and an acquirer created the
    /// record: no repeat of the DELETE may take that one away, neither of a removal nor
    /// of a finish.
    #[tokio::test]
    async fn the_record_of_the_next_owner_outlives_a_lost_answer() {
        use crate::lease::Bucket as _;
        let next = crate::node_lease::OwnerRecord {
            holder: None,
            generation: 6,
            recorded: None,
        }
        .encode();
        for finished in [false, true] {
            let b = stalled("", "nothing");
            let config = LeaseConfig::default_safe();
            let (attempt, far) = (|| tokio::time::sleep(FAR), tokio::time::sleep(FAR));
            let done = if finished {
                let (keys, mark, version) = stale_mark(&b).await;
                let now = Clocked(1_001 + stale_mark_ms(&config));
                let lost = AnswerLost {
                    inner: b.inner.clone(),
                    next: next.clone(),
                };
                finish(
                    &lost,
                    &now,
                    &config,
                    &keys,
                    mark,
                    &version,
                    || true,
                    far,
                    attempt,
                )
                .await
            } else {
                let (keys, version) = ended(&b).await;
                let lost = AnswerLost {
                    inner: b.inner.clone(),
                    next: next.clone(),
                };
                let clock = Clocked(1_000);
                remove(
                    &lost,
                    &clock,
                    &keys,
                    5,
                    &version,
                    &[],
                    0,
                    || true,
                    far,
                    attempt,
                )
                .await
            };
            let record = b.inner.get("state/acme/shop/owners/c/x").await.unwrap();
            let record = record.map(|(body, _)| body);
            assert_eq!(record, Some(next.clone()), "finished: {finished}");
            assert_eq!(done.unwrap(), Removed::Unfinished, "finished: {finished}");
        }
    }

    struct Clocked(u64);
    impl Clock for Clocked {
        fn now_ms(&self) -> u64 {
            self.0
        }

        fn steady_ms(&self) -> u64 {
            self.now_ms()
        }
    }

    /// An actor's record at generation 5 naming nobody, its delete's two
    /// objects at 5, an entry, and the app's floor at 0; the record's
    /// version.
    async fn ended(b: &Stalled) -> (Keys, Version) {
        use crate::lease::Bucket as _;
        let root = StateRoot::new("", "acme", "shop");
        let keys = Keys {
            record: root.key(Family::Owners, "c/x").into(),
            floor: generation_floor::key(&root),
            history: format!("{}/", root.key(Family::History, "c/x")),
            ended: ended_actor(&root, "c", "x"),
        };
        let floor = GenerationFloor {
            generation: 0,
            markers: crate::generation_floor::Markers::None,
        };
        Store::put(&b.inner, &keys.floor, floor.encode())
            .await
            .unwrap();
        let record = crate::node_lease::OwnerRecord {
            holder: None,
            generation: 5,
            recorded: None,
        };
        let version = b.inner.create(&keys.record, record.encode()).await.unwrap();
        let at = SegmentId {
            generation: 5,
            txid: 3,
        };
        for key in [seg(3, 5, 4), snapshot_key(at)] {
            Store::put(&b.inner, &format!("{}{key}", keys.history), Vec::new())
                .await
                .unwrap();
        }
        Store::put(&b.inner, &ended_key(&root, "c", "x", 5), Vec::new())
            .await
            .unwrap();
        (keys, version)
    }

    fn stalled(what: &'static str, stall: &'static str) -> Stalled {
        Stalled {
            inner: crate::object_store::ObjectStoreBucket::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                "",
            ),
            what,
            stall,
            slow: None,
        }
    }

    /// A stale mark at generation 5 over [`ended`]'s actor, and its version.
    async fn stale_mark(b: &Stalled) -> (Keys, Mark, Version) {
        use crate::lease::Bucket as _;
        let (keys, _) = ended(b).await;
        let mark = Mark {
            generation: 5,
            at_ms: 1_000,
        };
        let (_, version) = b.inner.get(&keys.record).await.unwrap().unwrap();
        let version = b
            .inner
            .replace(&keys.record, mark.encode(), &version)
            .await
            .unwrap();
        (keys, mark, version)
    }

    /// The bound of one request, and a deadline far after it: what ends a
    /// stalled request is the bound, never the mark's deadline.
    const ATTEMPT: std::time::Duration = std::time::Duration::from_millis(50);
    const FAR: std::time::Duration = std::time::Duration::from_secs(600);

    /// #612: a removal whose bucket stops answering one request ends within
    /// the bound of that request, whichever it is: the floor's read or
    /// write, the mark's write, a delete of the history, the mark's delete
    /// or the entries' listing.
    #[tokio::test]
    async fn a_removal_never_waits_on_the_bucket_past_a_request_bound() {
        for (what, stall, want) in [
            ("get", "generation-floor", Err(())),
            ("replace", "generation-floor", Err(())),
            ("replace", "/owners/", Err(())),
            ("delete", "/actors/", Ok(Removed::Unfinished)),
            ("delete", "/owners/", Ok(Removed::Unfinished)),
            ("list", "/ended/", Ok(Removed::Done)),
        ] {
            let b = stalled(what, stall);
            let (keys, version) = ended(&b).await;
            let history = vec![
                seg(3, 5, 4),
                snapshot_key(SegmentId {
                    generation: 5,
                    txid: 3,
                }),
            ];
            let done = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                remove(
                    &b,
                    &Clocked(1_000),
                    &keys,
                    5,
                    &version,
                    &history,
                    0,
                    || true,
                    tokio::time::sleep(FAR),
                    || tokio::time::sleep(ATTEMPT),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("{what} of {stall}: still waiting"));
            assert_eq!(done.map_err(|_| ()), want, "{what} of {stall}");
        }
    }

    /// #612: the finish of a stale mark, which an acquisition runs under
    /// the actor's lock, ends within the bound of a request the bucket does
    /// not answer: the floor, the history's listing (each request's
    /// bound), and the claim (the mark's deadline, #702).
    #[tokio::test]
    async fn a_finish_never_waits_on_the_bucket_past_a_request_bound() {
        let config = LeaseConfig::default_safe();
        for (what, stall) in [
            ("replace", "/owners/"),
            ("get", "generation-floor"),
            ("list", "/actors/"),
        ] {
            let b = stalled(what, stall);
            let (keys, mark, version) = stale_mark(&b).await;
            let now = 1_001 + stale_mark_ms(&config);
            let done = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                finish(
                    &b,
                    &Clocked(now),
                    &config,
                    &keys,
                    mark,
                    &version,
                    || true,
                    tokio::time::sleep(std::time::Duration::from_secs(1)),
                    || tokio::time::sleep(ATTEMPT),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("{what} of {stall}: still waiting"));
            assert_eq!(done, Ok(Removed::Unfinished), "{what} of {stall}");
        }
    }

    /// #702, item 5: a claim the bucket answers later than one request's
    /// bound, but before the mark's deadline, is waited for. Cut at the
    /// request's bound it could still land and date the mark again, so a
    /// slow bucket would keep the actor unacquirable meeting after meeting.
    #[tokio::test]
    async fn a_slow_claim_is_waited_for_until_the_marks_deadline() {
        use crate::lease::Bucket as _;
        let config = LeaseConfig::default_safe();
        let mut b = stalled("replace", "/owners/");
        b.slow = Some(ATTEMPT * 6);
        let (keys, mark, version) = stale_mark(&b).await;
        let now = 1_001 + stale_mark_ms(&config);
        let done = finish(
            &b,
            &Clocked(now),
            &config,
            &keys,
            mark,
            &version,
            || true,
            tokio::time::sleep(std::time::Duration::from_secs(5)),
            || tokio::time::sleep(ATTEMPT),
        )
        .await;
        assert_eq!(done, Ok(Removed::Done));
        assert_eq!(b.inner.get(&keys.record).await.unwrap(), None);
    }

    #[test]
    fn an_entry_body_names_the_actor_and_nothing_else_does() {
        let long = format!("long {}", "x".repeat(250));
        assert_eq!(entry_name(&entry_body(&long)), Some(long.as_str()));
        assert_eq!(entry_name(&entry_body("a\nb")), Some("a\nb"));
        for junk in [
            &b""[..],
            b"wasmkeep-ended 1",
            b"wasmkeep-ended 1\n",
            b"wasmkeep-ended 2\nx",
            b"x",
            b"wasmkeep-ended 1\n\xff",
        ] {
            assert_eq!(entry_name(junk), None, "{junk:?}");
        }
    }

    #[test]
    fn no_delete_names_a_key_above_the_removal() {
        let keys = vec![
            seg(1, 2, 0),
            snapshot_key(SegmentId {
                generation: 3,
                txid: 4,
            }),
            seg(4, 3, 2),
            seg(5, 9, 3),
            snapshot_key(SegmentId {
                generation: 9,
                txid: 5,
            }),
            seg(6, 3, 9),
            "wal/junk".to_owned(),
            "other/thing".to_owned(),
        ];
        let (deleted, kept) = removable(&keys, 3);
        assert_eq!(
            deleted,
            vec![
                seg(1, 2, 0),
                snapshot_key(SegmentId {
                    generation: 3,
                    txid: 4
                }),
                seg(4, 3, 2),
            ]
        );
        assert_eq!(
            kept,
            vec![
                seg(5, 9, 3),
                snapshot_key(SegmentId {
                    generation: 9,
                    txid: 5
                }),
                seg(6, 3, 9),
                "wal/junk".to_owned(),
                "other/thing".to_owned(),
            ]
        );
        // A delete's two objects: the snapshot first, then the reset.
        let reset = vec![
            seg(8, 5, 5),
            snapshot_key(SegmentId {
                generation: 5,
                txid: 8,
            }),
        ];
        assert_eq!(
            removable(&reset, 5).0,
            vec![reset[1].clone(), reset[0].clone()]
        );
        assert_eq!(removable(&reset, 4).0, Vec::<String>::new());
    }

    /// Amendment 26: a removal whose round already raised the floor to its
    /// generation sends no request for the floor (a bucket that never
    /// answers one does not hold it up); one whose round raised it below
    /// its generation raises it itself, as before.
    #[tokio::test]
    async fn a_floor_its_round_raised_is_not_read_again() {
        let history = vec![
            seg(3, 5, 4),
            snapshot_key(SegmentId {
                generation: 5,
                txid: 3,
            }),
        ];
        for (covered, want) in [(5, Ok(Removed::Done)), (9, Ok(Removed::Done)), (4, Err(()))] {
            let b = stalled("get", "generation-floor");
            let (keys, version) = ended(&b).await;
            let done = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                remove(
                    &b,
                    &Clocked(1_000),
                    &keys,
                    5,
                    &version,
                    &history,
                    covered,
                    || true,
                    tokio::time::sleep(FAR),
                    || tokio::time::sleep(ATTEMPT),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("covered at {covered}: still waiting"));
            assert_eq!(done.map_err(|_| ()), want, "covered at {covered}");
        }
    }

    /// Amendment 26: a round never makes the first raise of an app's
    /// floor, which turns off the adoption of local databases; it raises
    /// one already above 0.
    #[tokio::test]
    async fn a_round_raises_only_a_floor_already_above_zero() {
        let b = stalled("none", "none");
        let (keys, _) = ended(&b).await;
        async fn at(b: &Stalled, key: &str) -> u64 {
            generation_floor::read(&b.inner, key)
                .await
                .unwrap()
                .0
                .generation
        }
        let attempt = || tokio::time::sleep(ATTEMPT);
        assert_eq!(
            raise_floor_above_zero(&b, &keys.floor, 6, &|| true, &attempt).await,
            Ok(false)
        );
        assert_eq!(at(&b, &keys.floor).await, 0);
        raise_floor(&b, &keys.floor, 3, &|| true, &attempt)
            .await
            .unwrap();
        assert_eq!(
            raise_floor_above_zero(&b, &keys.floor, 6, &|| true, &attempt).await,
            Ok(true)
        );
        assert_eq!(at(&b, &keys.floor).await, 6);
    }

    #[test]
    fn jobs_grow_with_what_is_due_into_the_room_to_spare() {
        // Little due: today's four.
        assert_eq!(jobs_for(0, 1_000), JOBS_MIN);
        assert_eq!(jobs_for(3, 1_000), JOBS_MIN);
        // As many as are due, up to half the restore reads at once.
        assert_eq!(jobs_for(10, 1_000), 10);
        assert_eq!(jobs_for(ROUND, 1_000), JOBS_MAX);
        // Above four only into the room to spare.
        assert_eq!(jobs_for(ROUND, 6), 6);
        assert_eq!(jobs_for(ROUND, 0), JOBS_MIN);
    }

    #[test]
    fn classes_are_taken_in_turn() {
        use std::collections::VecDeque;
        let mut queues: Vec<VecDeque<&str>> = vec![
            VecDeque::from(["a1", "a2", "a3", "a4"]),
            VecDeque::new(),
            VecDeque::from(["c1"]),
        ];
        assert_eq!(
            in_turn(&mut queues, 4),
            vec![(0, "a1"), (2, "c1"), (0, "a2"), (0, "a3")]
        );
        assert_eq!(in_turn(&mut queues, 4), vec![(0, "a4")]);
        assert!(in_turn(&mut queues, 4).is_empty());
    }

    #[test]
    fn a_round_raises_the_floor_to_the_highest_generation_it_can_hold() {
        assert_eq!(round_floor([4, 9, 7]), Some(10));
        assert_eq!(round_floor([]), None);
        assert_eq!(round_floor([u64::MAX]), None);
        // An actor whose record is at the last generation cannot be held:
        // it fails alone, the others' round goes on.
        assert_eq!(round_floor([3, u64::MAX]), Some(4));
    }

    #[test]
    fn a_pass_cut_short_while_removing_is_followed_at_once() {
        // Cut short (its cap, its time, a page limit) after removals: a
        // backlog is left.
        assert!(!waits_after(3, true, false));
        // Cut short with nothing removed (nothing due, every job failed),
        // or it reached the end.
        assert!(waits_after(0, true, false));
        assert!(waits_after(12, false, false));
        // Every class wrapped since the last wait: a whole cycle of the
        // index ran, a trickle of due actors in long classes included.
        assert!(waits_after(3, true, true));
    }
}
