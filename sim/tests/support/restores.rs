//! The shared restore (`wasmkeep_cluster::tenure::Restores`) of an actor whose objects are
//! names with a checksum, on a node that has no file of it: for simulations of what a listing
//! must show, and when.

use std::convert::Infallible;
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

    async fn by_record(&mut self, _now: bool) -> Result<bool, Fail> {
        Ok(false)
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
