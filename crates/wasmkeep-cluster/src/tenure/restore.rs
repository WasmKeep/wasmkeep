//! What a hold does before it opens its actor: which history the bucket has, whether that is
//! the one it must have, and only then the hold is told where it stands.
//!
//! Of this the simulations never run what an app whose state is encrypted adds
//! ([`Restoring::looks_first`], [`Without`]), a tail that was resolved
//! ([`Restoring::resolve_tail`]) and the reach that the history must then have, a database on
//! the node where the bucket has none ([`Restoring::adopt_empty`]), and one with another
//! checksum than the recorded head's ([`RestoreNote::LocalDiffers`]). These have the server's
//! tests alone.

use std::time::Duration;

#[cfg(madsim)]
use super::Stall;
use super::{LeaseView, Timer};
use crate::ancestry;
use crate::lease::Clock;
use crate::local_heads::{self, Proof, Requirement, collected_by_its_holder, linked_back, prove};
use crate::recorded_head::Position;
use crate::replication::{EMPTY, Listing, Plan, PlanError, SegmentId, plan_restore};
use crate::witness;

/// How long discovery of a recorded head may take, all listings and
/// back-offs included (ADR 0035, section 3).
pub const DISCOVERY: Duration = Duration::from_secs(15);

/// The pauses between the at most ten listings of that discovery (ms).
const RELIST_MS: [u64; 9] = [100, 200, 400, 800, 1_600, 1_600, 1_600, 1_600, 1_600];

/// The objects of a chain in order, each with the database checksum after it once known.
pub type Chain = Vec<(SegmentId, Option<u64>)>;

/// What a restore needs of its node. None of it decides that what it found is the actor's
/// history, and only [`Self::resolve_tail`] asks whether the hold may still act.
///
/// Any of its futures may be dropped where it waits. [`Self::install`] and
/// [`Self::adopt_empty`] may go on after that with what they began: the actor's file is then
/// as it was, gone or set aside with nothing in its place, or the new one, whole and proven.
pub trait Restoring {
    /// The actor, once restored. Dropped if it is not.
    type Actor;
    /// A history applied, and not in its place yet. Dropped, nothing is left of it.
    type Built;
    /// Any other trouble.
    type Error;

    /// Whether the app's nodes go by the ownership record alone; `now`: asked again if what
    /// is known is not certain.
    fn by_record(
        &mut self,
        now: bool,
    ) -> impl Future<Output = Result<bool, NotRestored<Self::Error>>>;

    /// Resolves the tail of the hold, if any (ADR 0046, rule 2): how far the history must
    /// then be listed. [`NotRestored::Late`] if the hold ended meanwhile.
    fn resolve_tail(
        &mut self,
        recorded: Option<Requirement>,
    ) -> impl Future<Output = Result<Option<witness::Position>, NotRestored<Self::Error>>>;

    fn list(&mut self) -> impl Future<Output = Result<Listing, NotRestored<Self::Error>>>;

    /// Of what was listed last, only what is in `kept` is of the history.
    fn leave_out(&mut self, kept: &Listing);

    /// Whether some of what is listed may be of a form that the app takes no more.
    fn looks_first(&self) -> bool;

    /// Looks at each object that was listed last, and takes those out of `listing`.
    fn again_without(
        &mut self,
        listing: &mut Listing,
    ) -> impl Future<Output = Result<Without, NotRestored<Self::Error>>>;

    /// The actor at the end of `plan`, as far as known without its database.
    fn planned(&mut self, plan: &Plan) -> Self::Actor;

    /// The history is empty: what is on this node of the actor becomes it, or is set aside.
    fn adopt_empty(
        &mut self,
        actor: &mut Self::Actor,
    ) -> impl Future<Output = Result<(), NotRestored<Self::Error>>>;

    /// The checksum of the database on this node, if it is at the end of `plan`: it is the
    /// actor's then, unless another is built.
    fn local_sum(
        &mut self,
        actor: &mut Self::Actor,
        plan: &Plan,
    ) -> impl Future<Output = Option<u64>>;

    /// Applies `plan` beside what is there, and says the checksum after each object.
    fn replay(
        &mut self,
        actor: &mut Self::Actor,
        plan: &Plan,
        listing: &Listing,
    ) -> impl Future<Output = Result<(Self::Built, Chain), NotRestored<Self::Error>>>;

    /// Puts that in its place. Its checksum.
    fn install(
        &mut self,
        actor: &mut Self::Actor,
        plan: &Plan,
        built: Self::Built,
        chain: Chain,
    ) -> impl Future<Output = Result<u64, NotRestored<Self::Error>>>;

    /// A pause of about this length.
    fn jittered(&mut self, pause: Duration) -> Duration;

    /// The history was found and is proven. The hold is not told yet, and may have ended.
    fn found(&mut self, actor: &Self::Actor, discovery: &Discovery<'_>);

    /// It was not found, or could not be read; to be said as this node says it.
    fn not_found(
        &mut self,
        why: NotRestored<Self::Error>,
        discovery: &Discovery<'_>,
    ) -> NotRestored<Self::Error>;

    /// What happened on the way, for the log.
    fn note(&mut self, note: RestoreNote);
}

/// Why an actor is not restored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotRestored<E> {
    /// The hold may not act any more.
    Late,
    /// What it must reach is not listed yet, or not in time: later.
    NotVisible(String),
    /// A link of its chain is not listed. Within a discovery only: one that all listings
    /// show missing is [`Self::Incomplete`].
    MissingLink(String),
    /// An object of the plan is one that the app takes no more. Within a discovery only,
    /// where the plan is then made without it.
    TakenNoMore(String),
    /// It cannot be restored without losing what was acknowledged.
    Incomplete(String),
    Other(E),
}

/// What a restore tells of itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreNote {
    /// The listing shows a chain with a link missing.
    MissingLink,
    /// The history is listed again after this pause.
    Again(Duration),
    /// The plan begins above the recorded head, and is built on it.
    BuiltOnIt,
    /// The database on this node is at the end of the plan, and is taken.
    LocalIsCurrent,
    /// It is there with another checksum than the recorded one, and is not taken.
    LocalDiffers,
}

/// How the history was looked for, once that is over.
#[derive(Debug)]
pub struct Discovery<'a> {
    /// What the hold's record requires.
    pub floor: Option<&'a Requirement>,
    /// Listings since what is left out changed.
    pub attempts: usize,
    /// What the plan was made without, if some of it was looked at.
    pub without: Option<&'a Without>,
}

/// An actor that its hold may open.
#[derive(Debug)]
pub struct Restored<A> {
    pub actor: A,
    /// Nothing may be told of it before its record is anchored (ADR 0068, section 2).
    pub must_anchor: bool,
    /// The hold carried a tail, which was resolved: its record drops it.
    pub tail_resolved: bool,
    /// Objects of the listing that are not of the history that the record names.
    pub left_out: usize,
}

/// The listings of one discovery so far.
#[derive(Debug)]
pub struct Listings {
    /// How many had another one after them.
    pub attempt: usize,
    /// Whether every one showed a link missing: only all ten that the bound allows, each
    /// so, make it a corruption.
    pub all_missing: bool,
}

impl Listings {
    /// None: at the begin, and once what the plan is made from changed. What those before
    /// showed was of another plan. The deadline stays.
    pub const NONE: Self = Self {
        attempt: 0,
        all_missing: true,
    };

    pub fn saw(&mut self, missing: bool) {
        self.all_missing &= missing;
    }

    /// The pause before the next one (ms); `None`: that was the tenth.
    pub fn pause(&self) -> Option<u64> {
        RELIST_MS.get(self.attempt).copied()
    }
}

/// What a discovery that used all ten listings reports: a link every one
/// of them showed missing is a corruption (500); otherwise a retryable
/// refusal (503) (ADR 0035, S6).
fn gave_up<E>(why: String, missing_link: bool) -> NotRestored<E> {
    if missing_link {
        NotRestored::Incomplete(format!(
            "{why}, still after the discovery bound: the history is incomplete"
        ))
    } else {
        NotRestored::NotVisible(why)
    }
}

/// A restore whose plan met an object that the app takes no more (ADR 0051, section 7):
/// in the clear once the app takes only encrypted ones, or under a data key below the
/// oldest accepted. `--finish` found none, so it came later: from a machine whose clock
/// stood still, or from somebody who may write to the bucket. It is not opened and never
/// deleted here. The restore plans without it if nothing acknowledged can be in it:
///
/// - what is left is one whole chain, and proves the recorded head, as any plan must;
/// - and what is left out is not past its end, unless the last holder recorded where its
///   acknowledged writes ended. After a crash the recorded head is the one of before, and
///   the last object there may hold a write that a client was told is kept.
#[derive(Debug, Default)]
pub struct Without {
    /// All of them that the last listing showed, relative to the actor's folder.
    pub keys: Vec<String>,
}

impl Without {
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn of(key: String) -> Self {
        Self { keys: vec![key] }
    }

    /// Why an acknowledged write may be in what `plan` leaves out; `None`: it cannot, once
    /// the plan has proven `floor`.
    pub fn may_be_needed(&self, plan: &Plan, floor: Option<&Requirement>) -> Option<&'static str> {
        let head = plan.head();
        if head == EMPTY {
            return Some("nothing else of its history is there");
        }
        let needed = local_heads::may_be_needed(&self.positions(), head, floor);
        needed.then_some(
            "it is the last of its history, and the node that held the actor last did not record \
             where its acknowledged writes end. If what it holds may be lost, move it away once \
             it is copied: the actor then opens with the rest",
        )
    }

    fn positions(&self) -> Vec<SegmentId> {
        let left = Listing::from_keys(self.keys.iter().map(String::as_str));
        let segments = left.segments.iter().map(|s| s.id);
        segments.chain(left.snapshots.iter().copied()).collect()
    }

    /// Whether the segment at `floor` itself is left out. Not of a snapshot there: the
    /// segment may only not be listed yet.
    fn has(&self, floor: Option<&Requirement>) -> bool {
        let left = Listing::from_keys(self.keys.iter().map(String::as_str));
        floor.is_some_and(|floor| {
            left.segments.iter().any(|s| {
                matches!(floor.head, Position::Known { generation, txid, .. }
                    if (generation, txid) == (s.id.generation, s.id.txid))
            })
        })
    }
}

/// What a simulation breaks in a restore (simulation builds only).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RestoreFault {
    /// The real code.
    #[default]
    None,
    /// A database on this node at the end of the plan is taken before anything is proven.
    LocalFirst,
    /// A snapshot that the plan begins with is taken for built on the recorded head.
    SnapshotProves,
    /// The recorded head is not asked for.
    SkipsFloor,
    /// A history is listed again whether the hold still lives or not.
    PausesUnasked,
    /// The time for the discovery begins anew with each listing.
    BudgetAnew,
    /// A head that is not listed yet is a history that is damaged.
    NotVisibleIsDamage,
    /// The actor is opened whether the hold takes what was found or not.
    OpensUnverified,
    /// What the ownership record says is not of the history is taken for it.
    LeavesNothingOut,
}

/// What a listing says of an actor's history before anything of it is read ([`judge`]).
#[derive(Debug)]
pub struct Judged<'a> {
    pub plan: Plan,
    /// The objects of the plan, none of them read.
    pub chain: Chain,
    /// What the replay must still prove; `None` once the listing did: nothing below the
    /// plan's base is replayed, so the later checks have no floor left to see.
    pub floor: Option<&'a Requirement>,
    /// What the listing alone comes to: [`Proof::Proven`] or [`Proof::NeedsReplay`].
    by_listing: Proof,
}

/// What is known of the restore that a listing is judged for, beside the floor.
#[derive(Debug, Clone, Copy, Default)]
pub struct Asked<'a> {
    /// How far the tail that was resolved reaches.
    pub reach: Option<witness::Position>,
    /// What was taken out of the listing.
    pub without: Option<&'a Without>,
    /// [`Restoring::looks_first`].
    pub looks_first: bool,
    #[cfg(madsim)]
    pub fault: RestoreFault,
}

/// What `listing` proves of `floor` by itself, before any local file is used or changed (ADR
/// 0035, section 3).
///
/// # Errors
/// It has no whole chain, or that one does not reach what it must: [`NotRestored::MissingLink`]
/// or [`NotRestored::NotVisible`] if a later listing may show it.
pub fn judge<'a, E>(
    listing: &Listing,
    floor: Option<&'a Requirement>,
    asked: Asked<'_>,
) -> Result<Judged<'a>, NotRestored<E>> {
    let plan = plan_restore(listing).map_err(|e| match e {
        // ADR 0035, section 3: with a recorded floor to reach, a missing
        // link is a listing behind its writes, listed again; without
        // one, as before.
        PlanError::Missing { .. }
            if floor.is_some_and(|f| matches!(f.head, Position::Known { .. })) =>
        {
            NotRestored::MissingLink(e.to_string())
        }
        // Once more without what the app takes no more ([`Without`]).
        PlanError::Missing { .. } if asked.without.is_none() && asked.looks_first => {
            NotRestored::MissingLink(e.to_string())
        }
        e => NotRestored::Incomplete(e.to_string()),
    })?;
    if let Some(without) = asked.without
        && let Some(why) = without.may_be_needed(&plan, floor)
    {
        return Err(NotRestored::Incomplete(why.into()));
    }
    // ADR 0046: a listing behind what the tail's resolution saw (its
    // uploads, or the head that covered it) is listed again.
    if let Some(top) = asked.reach {
        let head = plan.head();
        let at = witness::Position {
            generation: head.generation,
            txid: head.txid,
        };
        if !crate::takeover::reaches(at, top) {
            return Err(NotRestored::NotVisible(format!(
                "the listing's chain ends at {head:?}, behind the witness's tail uploaded up \
                 to {top:?}"
            )));
        }
    }
    let chain: Chain = plan
        .snapshot
        .into_iter()
        .chain(plan.segments.iter().copied())
        .map(|id| (id, None))
        .collect();
    #[cfg(madsim)]
    let floor = floor.filter(|_| asked.fault != RestoreFault::SkipsFloor);
    let mut structural = prove(floor, &chain);
    // Review M1: a snapshot above an exact floor hides it from the
    // plan; the listing proves descent if it shows the floor and the
    // links from the plan's base down to it. Or the holder that set the floor
    // collected it, and left a snapshot of its own past it. Nothing below the
    // base is replayed, so the later checks have no floor left to see.
    let mut floor = floor;
    let built_on_it = |base| {
        #[cfg(madsim)]
        if asked.fault == RestoreFault::SnapshotProves {
            return true;
        }
        linked_back(floor, base, listing) || collected_by_its_holder(floor, base, listing)
    };
    if structural == Proof::Missing
        && let Some(base) = plan.snapshot
        && built_on_it(base)
    {
        structural = Proof::Proven;
        floor = None;
    }
    if structural == Proof::Missing {
        // No later listing changes that.
        if asked.without.is_some_and(|without| without.has(floor)) {
            return Err(NotRestored::Incomplete(
                "the history does not reach the recorded end of the acknowledged writes".into(),
            ));
        }
        return Err(NotRestored::NotVisible(format!(
            "the listing's chain ends at {:?} and shows neither {:?} nor what was built on it",
            plan.head(),
            floor.map(|f| f.head)
        )));
    }
    Ok(Judged {
        plan,
        chain,
        floor,
        by_listing: structural,
    })
}

impl Judged<'_> {
    /// Whether a database at the end of the plan with checksum `sum` is the actor's: it
    /// proves an exact floor only there (an earlier exact floor needs the replay). A
    /// [`Proof::Conflict`]: a file changed outside replication proves nothing of the bucket
    /// (ADR 0035, S4).
    pub fn local(&self, sum: u64) -> Proof {
        match self.by_listing {
            Proof::NeedsReplay => prove(self.floor, &[(self.plan.head(), Some(sum))]),
            _ => Proof::Proven,
        }
    }

    /// Whether what was replayed, `chain`, reaches the floor. One that does not is discarded.
    ///
    /// # Errors
    /// It does not.
    pub fn replayed<E>(&self, chain: &Chain) -> Result<(), NotRestored<E>> {
        match prove(self.floor, chain) {
            Proof::Proven => Ok(()),
            Proof::Conflict => Err(NotRestored::Incomplete(
                "the history at the recorded head has another checksum".into(),
            )),
            Proof::Missing | Proof::NeedsReplay => Err(NotRestored::NotVisible(
                "the replayed chain does not reach the recorded head".into(),
            )),
        }
    }
}

/// The restore of one hold.
#[derive(Debug)]
pub struct Restores<'a, C, T> {
    lease: &'a LeaseView<C, T>,
    #[cfg(madsim)]
    fault: RestoreFault,
}

/// What a discovery goes on from.
struct Looking<'a> {
    floor: Option<&'a Requirement>,
    /// The same if the app's nodes go by the record.
    recorded: Option<Requirement>,
    reach: Option<witness::Position>,
    /// How many objects the last listing showed that it leaves out.
    left_out: usize,
    /// Once the plan met an object that the app takes no more, or could not be made:
    /// what is left out of it since.
    without: Option<Without>,
    listings: Listings,
}

impl<'a, C: Clock, T: Timer> Restores<'a, C, T> {
    pub fn of(lease: &'a LeaseView<C, T>) -> Self {
        Self {
            lease,
            #[cfg(madsim)]
            fault: RestoreFault::None,
        }
    }

    /// A simulation's broken variant.
    #[cfg(madsim)]
    #[must_use]
    pub fn with_fault(mut self, fault: RestoreFault) -> Self {
        self.fault = fault;
        self
    }

    fn timer(&self) -> &T {
        self.lease.validity.timer()
    }

    /// Restores the actor on this node from what the bucket has, and has the hold take where
    /// it stands. **Nothing may be sent or told of the actor before this returned it.**
    ///
    /// ADR 0035, section 3: the floor the hold inherited (an app that writes the
    /// recorded-head format) must be proven by the selected chain; a listing that does not
    /// show it is listed again, at most ten times within the discovery deadline, then
    /// refused.
    ///
    /// It waits for the answer of [`Restoring::by_record`] and of
    /// [`Restoring::resolve_tail`], for each listing and what follows from it, and between
    /// two listings. Dropped at any of these, the hold is as it was acquired, but that it may
    /// know how its app goes by its records: its release keeps the floor and the tail.
    /// Nothing waits after the history was found: the hold is asked whether it still lives,
    /// and told, in one step with the return.
    ///
    /// # Errors
    /// It is not restored. The hold then knows nothing of what was found, unless it ended
    /// between the two that it is told, the head and that its tail is resolved: it is over
    /// then, and its release keeps the tail.
    pub async fn restore<R: Restoring>(
        &self,
        on: &mut R,
    ) -> Result<Restored<R::Actor>, NotRestored<R::Error>> {
        let lease = self.lease;
        let (floor, _) = lease.floor();
        // Asked once for the hold: its tail's resolution, its restore and whether it must be
        // anchored before it tells anything go by one answer.
        let open = on.by_record(lease.may_be_of_an_open_gate()).await?;
        if open {
            lease.goes_by_record();
        }
        let recorded = floor.filter(|_| open);
        // ADR 0046, rule 2: a tail the record carries is resolved first;
        // the restore must then list what the resolution saw.
        let reach = on.resolve_tail(recorded).await?;
        let mut looking = Looking {
            floor: floor.as_ref(),
            recorded,
            reach,
            left_out: 0,
            without: None,
            listings: Listings::NONE,
        };
        let found = self.discover(on, &mut looking).await;
        #[cfg(madsim)]
        self.timer().stalls(Stall::BeforeVerify).await;
        let discovery = Discovery {
            floor: looking.floor,
            attempts: looking.listings.attempt + 1,
            without: looking.without.as_ref(),
        };
        let (actor, head, at) = match found {
            Ok(found) => found,
            Err(why) => return Err(on.not_found(why, &discovery)),
        };
        on.found(&actor, &discovery);
        // The verified head goes into the hold cell, under its
        // lock and validity check, before activation (ADR 0035,
        // section 2): a hold that lapsed meanwhile is late.
        let taken = lease.verify(at);
        #[cfg(madsim)]
        let taken = taken.or_else(|late| match self.fault {
            RestoreFault::OpensUnverified => Ok(()),
            _ => Err(late),
        });
        taken.map_err(|_| NotRestored::Late)?;
        // ADR 0046, rule 3: its tail resolved and its restore verified,
        // the hold's release drops the tail.
        if reach.is_some() {
            lease.tail_resolved().map_err(|_| NotRestored::Late)?;
        }
        Ok(Restored {
            actor,
            must_anchor: open && lease.must_anchor(head),
            tail_resolved: reach.is_some(),
            left_out: looking.left_out,
        })
    }

    /// Lists until the history is there, or it is over: the actor with its end, and that with
    /// its checksum.
    async fn discover<R: Restoring>(
        &self,
        on: &mut R,
        looking: &mut Looking<'_>,
    ) -> Result<(R::Actor, SegmentId, Position), NotRestored<R::Error>> {
        let deadline = self.timer().now() + DISCOVERY;
        loop {
            let tried = self.once(on, looking).await;
            let missing = matches!(tried, Err(NotRestored::MissingLink(_)));
            if missing {
                on.note(RestoreNote::MissingLink);
            }
            looking.listings.saw(missing);
            #[cfg(madsim)]
            let deadline = match self.fault {
                RestoreFault::BudgetAnew => self.timer().now() + DISCOVERY,
                _ => deadline,
            };
            #[cfg(madsim)]
            let tried = match tried {
                Err(NotRestored::NotVisible(why))
                    if self.fault == RestoreFault::NotVisibleIsDamage =>
                {
                    Err(NotRestored::Incomplete(why))
                }
                tried => tried,
            };
            match tried {
                // One was met; or such a one, which nobody read yet, may be why the plan
                // fails: a segment has no parent, or one of a hold in between hides the head.
                Err(
                    NotRestored::TakenNoMore(_)
                    | NotRestored::NotVisible(_)
                    | NotRestored::MissingLink(_),
                ) if looking.without.is_none() && on.looks_first() => {
                    looking.without = Some(Without::default());
                    looking.listings = Listings::NONE;
                }
                Err(NotRestored::NotVisible(why) | NotRestored::MissingLink(why)) => {
                    // The hold ended: late, whatever the listing showed. A later one may have
                    // collected what is missing.
                    if !self.may_go_on() {
                        return Err(NotRestored::Late);
                    }
                    let Some(ms) = looking.listings.pause() else {
                        return Err(gave_up(why, looking.listings.all_missing));
                    };
                    let pause = on.jittered(Duration::from_millis(ms));
                    // The deadline, spent before the ten listings: nothing
                    // proven either way, retryable.
                    if self.timer().left(deadline) <= pause {
                        return Err(NotRestored::NotVisible(why));
                    }
                    looking.listings.attempt += 1;
                    on.note(RestoreNote::Again(pause));
                    self.timer().sleep(pause).await;
                }
                other => return other,
            }
        }
    }

    /// Whether the hold still lives, for another listing or for what all of them showed.
    fn may_go_on(&self) -> bool {
        #[cfg(madsim)]
        if self.fault == RestoreFault::PausesUnasked {
            return true;
        }
        self.lease.is_valid()
    }

    /// One listing, and what follows from it.
    async fn once<R: Restoring>(
        &self,
        on: &mut R,
        looking: &mut Looking<'_>,
    ) -> Result<(R::Actor, SegmentId, Position), NotRestored<R::Error>> {
        let mut listing = on.list().await?;
        // Before the look of an encrypted app: what is not of the history needs no key.
        let recorded = looking.recorded.as_ref();
        #[cfg(madsim)]
        let recorded = recorded.filter(|_| self.fault != RestoreFault::LeavesNothingOut);
        looking.left_out = ancestry::leave_out(&mut listing, recorded);
        if looking.left_out > 0 {
            on.leave_out(&listing);
        }
        if let Some(without) = &mut looking.without {
            *without = on.again_without(&mut listing).await?;
        }
        #[cfg(madsim)]
        self.timer().stalls(Stall::Listed).await;
        #[cfg(madsim)]
        if self.fault == RestoreFault::LocalFirst
            && let Ok(plan) = plan_restore(&listing)
            && plan.head() != EMPTY
        {
            let mut actor = on.planned(&plan);
            if let Some(sum) = on.local_sum(&mut actor, &plan).await {
                return Ok((actor, plan.head(), at(plan.head(), sum)));
            }
        }
        let asked = Asked {
            reach: looking.reach,
            without: looking.without.as_ref(),
            looks_first: on.looks_first(),
            #[cfg(madsim)]
            fault: self.fault,
        };
        let judged = judge(&listing, looking.floor, asked)?;
        if looking.floor.is_some() && judged.floor.is_none() {
            on.note(RestoreNote::BuiltOnIt);
        }
        let (plan, head) = (&judged.plan, judged.plan.head());
        let mut actor = on.planned(plan);
        if head == EMPTY {
            // Nothing in the bucket yet: the local database (possibly from
            // before the node joined a cluster) becomes the first snapshot.
            on.adopt_empty(&mut actor).await?;
            return Ok((actor, head, Position::Empty));
        }
        if let Some(sum) = on.local_sum(&mut actor, plan).await {
            match judged.local(sum) {
                Proof::Proven => {
                    on.note(RestoreNote::LocalIsCurrent);
                    return Ok((actor, head, at(head, sum)));
                }
                // Set aside, as the replay installs its result; that one judges the history.
                Proof::Conflict => on.note(RestoreNote::LocalDiffers),
                Proof::Missing | Proof::NeedsReplay => {}
            }
        }
        let (built, chain) = on.replay(&mut actor, plan, &listing).await?;
        // Proven before anything is installed.
        judged.replayed(&chain)?;
        let sum = on.install(&mut actor, plan, built, chain).await?;
        Ok((actor, head, at(head, sum)))
    }
}

/// `head` with the database's checksum there.
fn at(head: SegmentId, checksum: u64) -> Position {
    Position::Known {
        generation: head.generation,
        txid: head.txid,
        checksum,
    }
}
