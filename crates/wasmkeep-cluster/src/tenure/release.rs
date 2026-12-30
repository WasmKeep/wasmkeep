//! What gives an actor back: its record written so that it names nobody, once or until that
//! is known, and what each answer to it means.

use std::pin::pin;
use std::time::Duration;

#[cfg(madsim)]
use super::Stall;
use super::timer::within;
use super::{NodeValidity, Timer};
use crate::lease::{Bucket, Clock, Version};
use crate::local_heads::Requirement;
use crate::node_lease::{Hold, Owners, ReleaseAnswer, Released};

/// How long a release is tried before it is left to the background.
const RELEASE_TRIES: Duration = Duration::from_secs(1);

/// What a node knows, and does, of the releases it sends. Nothing of it but [`Self::gate`]
/// waits.
pub trait Releasing {
    /// Whether another writer replaced this node's lease: it releases nothing any more.
    fn identity_taken(&self) -> bool;

    /// How long one try may take.
    fn attempt(&self) -> Duration;

    /// Before a release that must keep a pointer (ADR 0046, rule 7): whether it may be
    /// written, read again if that is not known.
    fn gate(&self, hold: &Hold) -> impl Future<Output = ()>;

    /// The release of `hold` landed. The actor is free.
    fn landed(&self, hold: &Hold, landed: Landed);

    /// Its record is another's by now, and the hold is over.
    fn superseded(&self, hold: &Hold);

    /// Its release is left to the background, which sends it again. `gave_up`: after tries
    /// that all went without an answer.
    fn pending(&self, hold: Hold, gave_up: bool);
}

/// What is known of a release that landed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Landed {
    /// The version that it wrote, or that was read back.
    pub version: Option<Version>,
    /// Its answer was lost, and a try after it found it there. The record read back names
    /// nobody at the hold's generation, but the resolver of an unresolved acquire of this
    /// instance at that generation may have written it, with the head that acquisition
    /// recorded rather than the one this hold froze.
    pub read_back: bool,
    /// This node's lease was not valid when it was sent: another node may take the actor at
    /// once, without the fence.
    pub after_lapse: bool,
}

/// What handing an actor back did (ADR 0014, 0020).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseReturn {
    /// Released: another node may take it at once.
    Released,
    /// Not ours any more (lost, taken over or already released).
    Superseded,
    /// The release did not land: it is pending, retried in the background;
    /// the actor is free once it lands, or when this node stops or is
    /// fenced.
    Pending,
}

/// What reading back a release that came back `Superseded` found
/// ([`Releases::read_back`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadBack {
    /// The record names nobody at the hold's generation: this release,
    /// landed with its answer lost; handled as landed.
    Landed,
    /// Any other record, a removal's mark or none: superseded.
    Superseded,
    /// An unreadable record: nothing done; read again.
    Unread,
}

/// A deliberately broken variant of [`Releases`], for the simulations.
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReleaseFault {
    /// The real code.
    #[default]
    None,
    /// A release is sent though this node's lease was replaced.
    IdentityUnasked,
    /// That is asked before the gate is read, and not after it.
    IdentityAskedEarly,
    /// A superseded release is taken for one that landed, whatever its read found.
    SupersededLanded,
    /// Whether the lease was valid is asked after the answer.
    LapseAskedLate,
    /// A hold that ran nothing says that it took the history, whichever epoch of the lease
    /// its release is sent in.
    StandsUnasked,
}

/// The releases of one node.
#[derive(Debug)]
pub struct Releases<'a, R, B, O, C, T> {
    on: &'a R,
    owners: &'a Owners<B, O>,
    validity: &'a NodeValidity<C, T>,
    #[cfg(madsim)]
    fault: ReleaseFault,
}

impl<'a, R, B, O, C, T> Releases<'a, R, B, O, C, T>
where
    R: Releasing,
    B: Bucket,
    O: Clock,
    C: Clock,
    T: Timer,
{
    pub fn new(on: &'a R, owners: &'a Owners<B, O>, validity: &'a NodeValidity<C, T>) -> Self {
        Self {
            on,
            owners,
            validity,
            #[cfg(madsim)]
            fault: ReleaseFault::None,
        }
    }

    /// A simulation's broken variant.
    #[cfg(madsim)]
    #[must_use]
    pub fn with_fault(mut self, fault: ReleaseFault) -> Self {
        self.fault = fault;
        self
    }

    /// One try at the release of `hold`. What a hold that ran nothing may say of the history
    /// is asked last, right before the write: this node's lease must be the one it was
    /// acquired in, without a lapse since (ADR 0068, section 4).
    ///
    /// It waits for the write, and for what is read if that conflicts. Dropped there, the
    /// write may land.
    pub async fn one_try(&self, hold: &Hold) -> ReleaseAnswer {
        let stands = || self.stands(hold);
        self.owners.release_answer_if(hold, stands).await
    }

    /// Whether a release of `hold` sent now keeps a tail (ADR 0046, rules 3 and 5): only then
    /// is the gate read for it. By what [`Self::one_try`] writes: a tail that was resolved
    /// stays too, if the release does not say how far its writes reach
    /// ([`HoldHead::released_tail`](crate::hold_cell::HoldHead::released_tail)).
    ///
    /// The lease may end between this and the write. The release then stays pending, and the
    /// next pass asks again.
    pub fn keeps_tail(&self, hold: &Hold) -> bool {
        let says = Requirement::released(hold, self.stands(hold));
        let kept = hold.head.released_tail(says.as_ref(), hold.generation);
        matches!(kept, Ok(Some(_)))
    }

    /// Whether this node's lease is the one that `hold` was acquired in, as far as its
    /// release goes by that.
    fn stands(&self, hold: &Hold) -> bool {
        #[cfg(madsim)]
        if self.fault == ReleaseFault::StandsUnasked {
            return true;
        }
        let since = hold.head.by_record.since;
        since.is_none_or(|epoch| self.validity.valid_in(epoch))
    }

    /// One release, bounded by [`Releasing::attempt`]. One sent while
    /// this node's lease is not valid, with a hold in hand, is counted if
    /// it lands (ADR 0020, section 1, amendment of 2026-11-14): sent
    /// before the lease task saw a lapse (it ends every hold into the
    /// pending releases, which wait for a valid lease, only at the end of
    /// its next attempt), between its publishing the lapse and its ending
    /// the holds (the lapse hook closing sockets runs in between), or for
    /// a hold registered after that (an acquisition asked before the
    /// lapse, its write landing after).
    ///
    /// Not sent once this node's lease was replaced by another writer: a
    /// lost lease releases nothing (section 1), and the fence, or the next
    /// process of this id, frees the record. Its reason is published before
    /// anything ends by it, so whatever follows from the loss finds it here.
    /// The release stays pending, for good: this process stops.
    ///
    /// It waits for the gate, then for the try. Dropped there, nobody is told of the hold,
    /// and the write may land.
    pub async fn once(&self, hold: &Hold) -> Released {
        #[cfg(madsim)]
        let taken_early = self.identity_taken();
        self.on.gate(hold).await;
        #[cfg(madsim)]
        self.validity.timer().stalls(Stall::BeforeRelease).await;
        let taken = self.identity_taken();
        #[cfg(madsim)]
        let taken = match self.fault {
            ReleaseFault::IdentityAskedEarly => taken_early,
            _ => taken,
        };
        if taken {
            return Released::Pending;
        }
        let (answer, after_lapse) = self.sent(hold, self.on.attempt()).await;
        let sent = answer.released;
        if sent == Released::Released {
            let version = answer.written;
            self.on.landed(
                hold,
                Landed {
                    version,
                    read_back: false,
                    after_lapse,
                },
            );
        }
        // Read back by the conflict's own read (#724): this release,
        // landed with its answer lost (#718), or another hold's record
        // now, and this one's long name goes (#702); an unreadable record,
        // pending, read again in the background.
        if sent == Released::Superseded {
            return match self.read_back(hold, answer.read_back, after_lapse) {
                ReadBack::Landed => Released::Released,
                ReadBack::Superseded => Released::Superseded,
                ReadBack::Unread => Released::Pending,
            };
        }
        sent
    }

    /// Sends a release once; if it did not land, it waits in the pending set. For a caller
    /// that knows that no second write of the hold's record is on its way.
    ///
    /// It waits as [`Self::once`]. Dropped there, the hold is forgotten: its record names
    /// this node until its lease ends.
    pub async fn once_or_keep(&self, hold: Hold) -> LeaseReturn {
        match self.once(&hold).await {
            Released::Released => LeaseReturn::Released,
            Released::Superseded => LeaseReturn::Superseded,
            Released::Pending | Released::Unchanged => {
                self.on.pending(hold, false);
                LeaseReturn::Pending
            }
        }
    }

    /// Releases a hold, leaving it pending if its tries fail: [`RELEASE_TRIES`] of them, the
    /// last one ending about then, after the gate.
    ///
    /// It waits for the gate, for each try, and between two. Dropped there, as
    /// [`Self::once_or_keep`].
    pub async fn tried(&self, hold: Hold) -> LeaseReturn {
        let timer = self.validity.timer();
        self.on.gate(&hold).await;
        let deadline = timer.now() + RELEASE_TRIES;
        loop {
            #[cfg(madsim)]
            timer.stalls(Stall::BeforeRelease).await;
            if self.identity_taken() {
                self.on.pending(hold, false);
                return LeaseReturn::Pending;
            }
            // The last try ends by the deadline too.
            let left = timer.left(deadline);
            let bound = self.on.attempt().min(left.max(Duration::from_millis(50)));
            let (answer, after_lapse) = self.sent(&hold, bound).await;
            match answer.released {
                Released::Released => {
                    let version = answer.written;
                    self.on.landed(
                        &hold,
                        Landed {
                            version,
                            read_back: false,
                            after_lapse,
                        },
                    );
                    return LeaseReturn::Released;
                }
                // A try cut off at its bound may have landed, its answer
                // lost, and this one conflicted with it (#718), judged on
                // the conflict's own read (#724). An unreadable record:
                // left to the background, which reads again.
                Released::Superseded => {
                    match self.read_back(&hold, answer.read_back, after_lapse) {
                        ReadBack::Landed => return LeaseReturn::Released,
                        ReadBack::Superseded => return LeaseReturn::Superseded,
                        ReadBack::Unread => {
                            self.on.pending(hold, false);
                            return LeaseReturn::Pending;
                        }
                    }
                }
                Released::Pending | Released::Unchanged if timer.now() >= deadline => {
                    self.on.pending(hold, true);
                    return LeaseReturn::Pending;
                }
                Released::Pending | Released::Unchanged => {
                    timer.sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }

    fn identity_taken(&self) -> bool {
        #[cfg(madsim)]
        if self.fault == ReleaseFault::IdentityUnasked {
            return false;
        }
        self.on.identity_taken()
    }

    /// One try within `bound`, and whether this node's lease was not valid when it was sent.
    async fn sent(&self, hold: &Hold, bound: Duration) -> (ReleaseAnswer, bool) {
        let timer = self.validity.timer();
        let invalid = !self.validity.valid();
        let until = timer.now() + bound;
        let answer = within(timer, until, pin!(self.one_try(hold)))
            .await
            .unwrap_or(ReleaseAnswer::PENDING);
        #[cfg(madsim)]
        timer.stalls(Stall::ReleaseAnswered).await;
        #[cfg(madsim)]
        let invalid = match self.fault {
            ReleaseFault::LapseAskedLate => !self.validity.valid(),
            _ => invalid,
        };
        (answer, invalid)
    }

    /// A release of `hold` came back `Superseded`: the record no longer
    /// is the version the hold knew. It is judged on the read the release
    /// made after its conflict (`read`, #724: no second read is sent).
    /// Naming nobody at the hold's generation, it is this release, landed
    /// with its answer lost: a try cut off at its bound that landed, then
    /// a try sent again that conflicted with it (ADR 0054, amendment 24;
    /// #718). Within one incarnation of the app only this instance writes
    /// that state ([`Owners::released_at`]):
    /// another node's acquisition writes a higher generation, and a
    /// removal its mark. (An app deleted and recreated while the release
    /// is pending, which may be long on a slow bucket, starts again at low
    /// generations: what this handling queues is then a hint, an entry the
    /// removal judges again under its own hold, and a pass that checks the
    /// app's incarnation before it deletes anything.) It is then handled
    /// as a release that landed, on the version read. Any other
    /// record, a mark or none is superseded. An
    /// unreadable record (or no read) does nothing: the caller keeps the
    /// release pending, read again.
    pub fn read_back(
        &self,
        hold: &Hold,
        read: Option<crate::node_lease::ReadBack>,
        after_lapse: bool,
    ) -> ReadBack {
        use crate::node_lease::ReadBack as Read;
        #[cfg(madsim)]
        let read = match (self.fault, &hold.version) {
            (ReleaseFault::SupersededLanded, known) => Some(Read::ReleasedAt(known.clone())),
            _ => read,
        };
        match read {
            Some(Read::ReleasedAt(version)) => {
                self.on.landed(
                    hold,
                    Landed {
                        version: Some(version),
                        read_back: true,
                        after_lapse,
                    },
                );
                ReadBack::Landed
            }
            Some(Read::Other) => {
                self.on.superseded(hold);
                ReadBack::Superseded
            }
            Some(Read::Unreadable) | None => ReadBack::Unread,
        }
    }
}
