use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::{NodeValidity, Timer};
use crate::hold_cell::{self, Late};
use crate::lease::Clock;
use crate::local_heads::Requirement;
use crate::node_lease::Hold;
use crate::recorded_head::Position;

/// One hold's state: the record hold while this node keeps it.
pub type Cell = Arc<Mutex<Option<Hold>>>;

/// Whether a hold is still valid, without owning it.
pub struct LeaseView<C, T> {
    /// The hold, for as long as this node keeps it.
    pub cell: Cell,
    /// The epoch of this node's lease that it was acquired in.
    pub epoch: u64,
    pub validity: Arc<NodeValidity<C, T>>,
}

impl<C, T> Clone for LeaseView<C, T> {
    fn clone(&self) -> Self {
        Self {
            cell: Arc::clone(&self.cell),
            epoch: self.epoch,
            validity: Arc::clone(&self.validity),
        }
    }
}

impl<C, T> std::fmt::Debug for LeaseView<C, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseView")
            .field("cell", &self.cell)
            .field("epoch", &self.epoch)
            .field("validity", &self.validity)
            .finish()
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl<C: Clock + Default, T: Timer + Default> LeaseView<C, T> {
    /// A view that is always valid (tests of code that takes one).
    pub fn always_valid(generation: u64) -> Self {
        let validity = NodeValidity::new();
        let _ = validity.publish(Some(validity.now().plus(u64::MAX)));
        Self {
            cell: Arc::new(Mutex::new(Some(Hold {
                key: "owners/test".into(),
                generation,
                version: crate::lease::Version(String::new()),
                previous: None,
                died_at_ms: None,
                // Verified at the explicit pre-history position.
                head: crate::hold_cell::HoldHead {
                    acknowledged: Some(crate::recorded_head::Position::Empty),
                    ..Default::default()
                },
            }))),
            epoch: 0,
            validity: Arc::new(validity),
        }
    }

    /// A view valid until the returned validity is invalidated (tests of
    /// what a lapse during an operation does).
    pub fn lapsable(generation: u64) -> (Self, Arc<NodeValidity<C, T>>) {
        let view = Self::always_valid(generation);
        let validity = Arc::clone(&view.validity);
        (view, validity)
    }
}

impl<C: Clock, T: Timer> LeaseView<C, T> {
    /// The acknowledgement critical section (ADR 0035, section 2): under
    /// the hold cell's lock, the hold must still be here and valid in its
    /// epoch; then `advance`, if given, becomes its acknowledged head.
    /// `None` only checks (a periodic snapshot, the snapshot after a
    /// reset). Refused: [`Late`].
    pub fn acknowledge(&self, advance: Option<Position>) -> Result<(), Late> {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::acknowledge(&self.cell, || validity.valid_in(epoch), advance)
    }

    /// The witness answered for segment `txid` of `backlog` (ADR 0046),
    /// asked under the backlog's naming number `naming`: decided with the
    /// hold's validity read under its cell's lock, after the round trip
    /// ([`Queue::answered_under`](crate::backlog::Queue::answered_under)).
    /// An answer asked before the level ended and came back is not this
    /// level's. The caller holds the backlog's lock, taken before the
    /// cell's.
    pub fn answered_under<B>(
        &self,
        backlog: &mut crate::backlog::Queue<B>,
        naming: u64,
        txid: u64,
        reply: crate::witness::WitnessReply,
        elapsed: Duration,
        now_ms: u64,
    ) -> crate::witness::Decision {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.answered_under(
            naming,
            &self.cell,
            || validity.valid_in(epoch),
            txid,
            reply,
            elapsed,
            now_ms,
        )
    }

    /// The level of `backlog` comes back on the store the hold's record
    /// names, which was just told the bucket holds the tenure up to `told`
    /// ([`Queue::resume`](crate::backlog::Queue::resume)).
    pub fn resume<B>(
        &self,
        backlog: &mut crate::backlog::Queue<B>,
        told: Option<u64>,
    ) -> Result<u64, crate::backlog::NotNow> {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.resume(&self.cell, || validity.valid_in(epoch), told)
    }

    /// The level of `backlog` starts on the store a rewritten record names
    /// ([`Queue::renamed`](crate::backlog::Queue::renamed)).
    pub fn renamed<B>(
        &self,
        backlog: &mut crate::backlog::Queue<B>,
    ) -> Result<u64, crate::backlog::NotNow> {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.renamed(&self.cell, || validity.valid_in(epoch))
    }

    /// Segment `txid` of `backlog` judged again after the backlog changed
    /// ([`Queue::recheck`](crate::backlog::Queue::recheck)).
    pub fn recheck<B>(
        &self,
        backlog: &mut crate::backlog::Queue<B>,
        txid: u64,
        now_ms: u64,
    ) -> crate::witness::Decision {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.recheck(&self.cell, || validity.valid_in(epoch), txid, now_ms)
    }

    /// The bucket holds segment `txid` of `backlog`, its oldest
    /// ([`Queue::landed`](crate::backlog::Queue::landed)).
    pub fn landed<B>(
        &self,
        backlog: &mut crate::backlog::Queue<B>,
        txid: u64,
    ) -> Option<Result<crate::backlog::Landed<B>, Late>> {
        let (validity, epoch) = (&self.validity, self.epoch);
        backlog.landed(&self.cell, || validity.valid_in(epoch), txid)
    }

    /// Marks a hold that names a witness drained (ADR 0046, rule 5): one
    /// whose tenure acknowledges at the bucket only, never on the witness.
    pub fn drained_strict(&self) {
        let _ = hold_cell::drained(&self.cell);
    }

    /// Marks the hold drained if `backlog` is empty (ADR 0046, rule 5).
    pub fn drained_if_empty<B>(&self, backlog: &mut crate::backlog::Queue<B>) {
        backlog.drained_if_empty(&self.cell);
    }

    /// The hold's record is of the recorded-head format (tests of a
    /// second write, which needs it).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_recorded(&self) {
        if let Some(hold) = self.cell.lock().unwrap_or_else(|p| p.into_inner()).as_mut() {
            hold.head.recorded = true;
        }
    }

    /// Names `witness` as this hold's (ADR 0046, section 3.2), in the hold
    /// only: a stand-in for the acquisition that writes it into the record,
    /// so that tests can run a tenure with a witness before a node picks
    /// one. Refused (false) for a hold that carries a tail (rule 4) or
    /// that ended.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn name_witness(&self, witness: crate::recorded_head::Witness) -> bool {
        let mut cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        match cell.as_mut() {
            Some(hold) if hold.head.peers.tail.is_none() => {
                hold.head.peers.witness = Some(witness);
                // As an acquisition naming it: nothing is on it yet.
                hold.head.peers.drained = true;
                true
            }
            _ => false,
        }
    }

    /// The hold resolved its tail (ADR 0046, rule 2): under its cell's lock
    /// and validity check. Late once the hold ended or lapsed.
    pub fn tail_resolved(&self) -> Result<(), Late> {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::resolved(&self.cell, || validity.valid_in(epoch))
    }

    /// The witness and the tail the hold carries (ADR 0046), while it
    /// lives.
    pub fn peers(&self) -> Option<hold_cell::Peers> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|h| h.head.peers)
    }

    /// After a successful restore: the verified head, set under the cell's
    /// lock and validity check before activation.
    pub fn verify(&self, position: Position) -> Result<(), Late> {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::verify(&self.cell, || validity.valid_in(epoch), position)
    }

    /// The hold's acknowledged head while it lives (`None`: ended, or not
    /// verified yet).
    pub fn acknowledged_head(&self) -> Option<Position> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|h| h.head.acknowledged)
    }

    /// What the hold's restore must reach before activation (ADR 0035,
    /// section 3): its inherited requirement, in an app that writes the
    /// recorded-head format (`None` otherwise), and its record's key.
    pub fn floor(&self) -> (Option<Requirement>, Option<String>) {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        let Some(hold) = cell.as_ref() else {
            return (None, None);
        };
        (
            hold.head.inherited.filter(|_| hold.head.recorded),
            Some(hold.key.clone()),
        )
    }

    /// Whether the hold may tell a history that ends at `end` only once it is anchored (ADR
    /// 0068, section 2), in an app whose nodes go by the record. False for a hold that
    /// ended: whatever follows finds that.
    pub fn must_anchor(&self, end: crate::replication::SegmentId) -> bool {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref()
            .is_some_and(|hold| hold.head.recorded && !hold.is_settled(end))
    }

    /// The app goes by its records, as this hold finds before it restores or lists
    /// ([`hold_cell::goes_by_record`]).
    pub fn goes_by_record(&self) {
        hold_cell::goes_by_record(&self.cell, self.epoch);
    }

    /// Whether the record that it acquired may be of an open gate
    /// ([`HoldHead::may_be_of_an_open_gate`](hold_cell::HoldHead::may_be_of_an_open_gate)).
    pub fn may_be_of_an_open_gate(&self) -> bool {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref()
            .is_some_and(|hold| hold.head.may_be_of_an_open_gate())
    }

    /// Whether it found that the app does.
    pub fn by_record(&self) -> bool {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref()
            .is_some_and(|hold| hold.head.by_record.since.is_some())
    }

    /// Has its release say that what it restored is the actor's history, and whether it will
    /// ([`hold_cell::prove`]).
    pub fn prove(&self) -> bool {
        let (validity, epoch) = (&self.validity, self.epoch);
        hold_cell::prove(&self.cell, || validity.valid_in(epoch))
    }

    /// The hold goes on to run the actor ([`hold_cell::activated`]).
    pub fn activated(&self) {
        hold_cell::activated(&self.cell);
    }

    /// An object of the hold's own goes to the history ([`hold_cell::sending`]).
    pub fn sending(&self) {
        hold_cell::sending(&self.cell);
    }

    /// What became of one is known ([`hold_cell::answered`]).
    pub fn answered(&self) {
        hold_cell::answered(&self.cell);
    }

    /// What an idle pass's own listing says of the stamp it found
    /// ([`hold_cell::passes_on`]).
    pub fn passes_on(&self, listing: &crate::replication::Listing) {
        hold_cell::passes_on(&self.cell, listing);
    }

    /// Whether the hold's record is known to carry its own stamp; `None` once it ended.
    pub fn anchored(&self) -> Option<bool> {
        let cell = self.cell.lock().unwrap_or_else(|p| p.into_inner());
        cell.as_ref().map(|hold| hold.head.anchored)
    }

    /// The requirement the hold inherited at acquisition (tests).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn inherited(&self) -> Option<crate::local_heads::Requirement> {
        self.cell
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|h| h.head.inherited)
    }

    /// [`NodeValidity::while_valid`]. Not whether the hold is still here:
    /// what its holder decided may still be sent once it let the actor go.
    pub async fn while_valid<R>(&self, request: impl Future<Output = R>) -> Option<R> {
        self.validity.while_valid(self.epoch, request).await
    }

    /// The epoch of this node's lease that the hold was acquired in.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether this node may still act as the owner: the hold exists here
    /// and this node's lease is valid, without a lapse since the hold was
    /// acquired.
    pub fn is_valid(&self) -> bool {
        self.validity.valid_in(self.epoch)
            && self
                .cell
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some()
    }
}
