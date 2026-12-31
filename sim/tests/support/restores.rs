//! The shared restore (`wasmkeep_cluster::tenure::Restores`) of an actor whose objects are
//! names with a checksum, on a node that has no file of it: for simulations of what a listing
//! must show, and when.
//!
//! And the gate of ADR 0068 as one node knows it ([`NodeGate`]): each node reads it at its own
//! time and goes by that answer for a while, so two nodes can differ, and one can be behind.

#![allow(dead_code)] // shared by three integration binaries, with different tests

use std::cell::Cell;
use std::convert::Infallible;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use wasmkeep_cluster::lease::Clock;
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::replication::{Listing, Plan, SegmentId};
use wasmkeep_cluster::tenure::{
    Chain, Discovery, LeaseView, NodeValidity, NotRestored, RestoreNote, Restoring, Without,
};
use wasmkeep_sim::driver::SimTimer;
use wasmkeep_sim::rng::Rng;

/// The bucket, as `lists` answers, and `sum` says of each object.
pub(crate) struct Names<L, S> {
    pub(crate) lists: L,
    pub(crate) sum: S,
    pub(crate) rng: Rng,
    /// How often it was listed.
    pub(crate) listings: usize,
    /// The gate of ADR 0068 as this node knows it; `None`: shut, and nobody reads it.
    pub(crate) gate: Option<NodeGate>,
}

/// How long a node uses what it read of the gate, as the server does
/// (`cluster/history_gate.rs`): an "open" for one heartbeat horizon at most, which is as long
/// with the defaults.
pub(crate) const GATE_TTL_MS: u64 = 10_000;

/// Whether the gate of ADR 0068 is open for the app: shut until the upgrade is finalized and
/// every live node has said that it goes by the records, open from then on.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    open: Cell<bool>,
}

impl Gate {
    pub(crate) fn open(&self) {
        self.open.set(true);
    }
}

/// What is broken in a node's use of the gate, to see that a simulation finds it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum GateFault {
    #[default]
    None,
    /// A "shut" that was read before the question is used for a record that may have been
    /// written with the gate open.
    KeepsShut,
}

/// The gate as one node last read it. The rule is the server's: an answer is used for
/// [`GATE_TTL_MS`] from the moment before its read was sent; a hold whose record may be of
/// an open gate does not use a "shut" from before its question.
#[derive(Debug)]
pub(crate) struct NodeGate {
    gate: Rc<Gate>,
    /// The time of this node, in milliseconds.
    now_ms: fn() -> u64,
    /// How long a read of the gate takes.
    read_ms: u64,
    /// The last answer, and when its read was sent.
    read: Option<(u64, bool)>,
    fault: GateFault,
    /// How often a hold went by a "shut" that was no longer so.
    pub(crate) behind: usize,
    /// How often a hold read again because its record could be of an open gate.
    pub(crate) asked_again: usize,
}

impl NodeGate {
    pub(crate) fn new(gate: &Rc<Gate>, now_ms: fn() -> u64, read_ms: u64) -> Self {
        Self {
            gate: Rc::clone(gate),
            now_ms,
            read_ms,
            read: None,
            fault: GateFault::None,
            behind: 0,
            asked_again: 0,
        }
    }

    pub(crate) fn with_fault(mut self, fault: GateFault) -> Self {
        self.fault = fault;
        self
    }

    /// Reads the gate: the answer says what was so when the read was sent, and comes later.
    pub(crate) async fn read(&mut self) {
        let (sent, open) = ((self.now_ms)(), self.gate.open.get());
        madsim::time::sleep(Duration::from_millis(self.read_ms)).await;
        self.read = Some((sent, open));
    }

    /// What a hold that asks now goes by. `now`: its record may be of an open gate.
    async fn asked(&mut self, now: bool) -> bool {
        let fresh = self
            .read
            .filter(|(at, _)| (self.now_ms)().saturating_sub(*at) < GATE_TTL_MS);
        match fresh {
            Some((_, true)) => true,
            Some((_, false)) if !now || self.fault == GateFault::KeepsShut => {
                self.behind += usize::from(self.gate.open.get());
                false
            }
            stale => {
                self.asked_again += usize::from(stale.is_some());
                self.read().await;
                self.read.is_some_and(|(_, open)| open)
            }
        }
    }
}

/// `hold` on a node whose lease does not end.
pub(crate) fn held<C: Clock>(hold: Hold, clock: C) -> LeaseView<C, SimTimer> {
    let validity = NodeValidity::with(clock, SimTimer);
    let _ = validity.publish(Some(validity.now().plus(u64::MAX)));
    LeaseView {
        cell: Arc::new(Mutex::new(Some(hold))),
        epoch: 0,
        validity: Arc::new(validity),
    }
}

type Fail = NotRestored<Infallible>;

impl<L: AsyncFnMut() -> Vec<String>, S: Fn(SegmentId) -> u64> Restoring for Names<L, S> {
    type Actor = ();
    type Built = u64;
    type Error = Infallible;

    async fn by_record(&mut self, now: bool) -> Result<bool, Fail> {
        match &mut self.gate {
            Some(gate) => Ok(gate.asked(now).await),
            None => Ok(false),
        }
    }

    async fn resolve_tail(
        &mut self,
        _recorded: Option<Requirement>,
    ) -> Result<Option<wasmkeep_cluster::witness::Position>, Fail> {
        Ok(None)
    }

    async fn list(&mut self) -> Result<Listing, Fail> {
        self.listings += 1;
        let keys = (self.lists)().await;
        Ok(Listing::from_keys(keys.iter().map(String::as_str)))
    }

    fn leave_out(&mut self, _kept: &Listing) {}

    fn looks_first(&self) -> bool {
        false
    }

    async fn again_without(&mut self, _listing: &mut Listing) -> Result<Without, Fail> {
        Ok(Without::default())
    }

    fn planned(&mut self, _plan: &Plan) {}

    async fn adopt_empty(&mut self, _actor: &mut ()) -> Result<(), Fail> {
        Ok(())
    }

    async fn local_sum(&mut self, _actor: &mut (), _plan: &Plan) -> Option<u64> {
        None
    }

    async fn replay(
        &mut self,
        _actor: &mut (),
        plan: &Plan,
        _listing: &Listing,
    ) -> Result<(u64, Chain), Fail> {
        let objects = plan.snapshot.iter().chain(&plan.segments);
        let chain: Chain = objects.map(|id| (*id, Some((self.sum)(*id)))).collect();
        Ok(((self.sum)(plan.head()), chain))
    }

    async fn install(
        &mut self,
        _actor: &mut (),
        _plan: &Plan,
        built: u64,
        _chain: Chain,
    ) -> Result<u64, Fail> {
        Ok(built)
    }

    fn jittered(&mut self, pause: Duration) -> Duration {
        let ms = u64::try_from(pause.as_millis()).unwrap();
        Duration::from_millis(ms + self.rng.below(ms / 5 + 1))
    }

    fn found(&mut self, _actor: &(), _discovery: &Discovery<'_>) {}

    fn not_found(&mut self, why: Fail, _discovery: &Discovery<'_>) -> Fail {
        why
    }

    fn note(&mut self, _note: RestoreNote) {}
}
