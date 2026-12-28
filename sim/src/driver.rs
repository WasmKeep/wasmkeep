//! What the simulations share about a node's view of time and ownership:
//! what a node believes in *global* (real) time, so beliefs of nodes with
//! different clocks can be compared, and its skewed clock. (The driver of
//! the retired per-actor lease and `madsim_lease` were removed in 0.15.)

use wasmkeep_cluster::lease::Clock;

/// What a node believed: "I own the actor from `from_ms` to `until_ms`",
/// both in global time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    /// The node.
    pub node: u32,
    /// Its process (a restart, or a twin started with the same node id, is
    /// another); 0 where a simulation does not tell them apart.
    pub instance: u64,
    /// Lease generation it believes it holds.
    pub generation: u64,
    /// When it learned it owned the actor (global time).
    pub from_ms: u64,
    /// When it stops acting as owner (global time).
    pub until_ms: u64,
}

/// Simulation services a node needs besides its lease.
#[allow(async_fn_in_trait)]
pub trait Env {
    /// Global (real) time in ms, for reporting only; the protocol uses the
    /// node's own, possibly skewed, clock.
    fn global_ms(&self) -> u64;
    /// Sleeps for `ms` of simulated time.
    async fn sleep_ms(&self, ms: u64);
}

/// A node's clock: global time shifted by a fixed skew.
#[derive(Debug, Clone, Copy)]
pub struct SkewedClock<G> {
    /// Source of global time.
    pub global: G,
    /// Offset of this node's clock from global time, in ms.
    pub skew_ms: i64,
}

impl<G: Fn() -> u64> Clock for SkewedClock<G> {
    fn now_ms(&self) -> u64 {
        // Simulations start far enough from zero that skew never underflows.
        self.global().saturating_add_signed(self.skew_ms)
    }

    fn steady_ms(&self) -> u64 {
        // Global time as it is given: nobody sets this node's clock.
        self.global()
    }
}

impl<G: Fn() -> u64> SkewedClock<G> {
    fn global(&self) -> u64 {
        (self.global)()
    }
}
