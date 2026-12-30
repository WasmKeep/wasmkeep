//! What the simulations share about a node's view of time and ownership:
//! what a node believes in *global* (real) time, so beliefs of nodes with
//! different clocks can be compared, and its skewed clock. (The driver of
//! the retired per-actor lease and `madsim_lease` were removed in 0.15.)

use std::time::Duration;

use wasmkeep_cluster::lease::Clock;
#[cfg(madsim)]
use wasmkeep_cluster::tenure::Stall;
use wasmkeep_cluster::tenure::Timer;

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

/// What the steady clock of the machine that asks is ahead of global time, in ms. Each
/// machine's began when it was switched on, so none can be read against another's: one that
/// is shows as a wait of days, or as none. The same after a restart of its process.
pub fn machine_start_ms() -> u64 {
    // Up to about 198 days, in no order of the machines.
    #[cfg(madsim)]
    let machine: u64 = madsim::plugin::node().to_string().parse().unwrap_or(0);
    #[cfg(not(madsim))]
    let machine: u64 = 0;
    machine.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 30
}

/// The timer of the simulated runtime, whose time is the same on every machine.
#[derive(Debug, Clone, Copy, Default)]
pub struct SimTimer;

impl Timer for SimTimer {
    #[cfg(madsim)]
    type Moment = madsim::time::Instant;
    #[cfg(madsim)]
    type Sleep = madsim::time::Sleep;
    /// Outside of a simulation nothing waits.
    #[cfg(not(madsim))]
    type Moment = std::time::Instant;
    #[cfg(not(madsim))]
    type Sleep = std::future::Pending<()>;

    fn now(&self) -> Self::Moment {
        Self::Moment::now()
    }

    fn left(&self, then: Self::Moment) -> Duration {
        then.saturating_duration_since(self.now())
    }

    #[cfg(madsim)]
    fn sleep_until(&self, then: Self::Moment) -> Self::Sleep {
        madsim::time::sleep_until(then)
    }

    #[cfg(not(madsim))]
    fn sleep_until(&self, _then: Self::Moment) -> Self::Sleep {
        std::future::pending()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        const FAR: Duration = Duration::from_secs(1 << 30);
        self.sleep_until(self.now() + duration.min(FAR))
    }

    #[cfg(madsim)]
    async fn stalls(&self, at: Stall) {
        let for_ms = STALLS.with(|s| s.borrow_mut().as_mut().map_or(0, |stalls| stalls(at)));
        if for_ms > 0 {
            madsim::time::sleep(Duration::from_millis(for_ms)).await;
        }
    }
}

#[cfg(madsim)]
type Stalls = Box<dyn FnMut(Stall) -> u64>;

#[cfg(madsim)]
thread_local! {
    static STALLS: std::cell::RefCell<Option<Stalls>> = const { std::cell::RefCell::new(None) };
}

/// Pauses the shared code where it says that it may be paused, by the milliseconds that
/// `stalls` gives for each place, until the guard is dropped: one simulation's own.
#[cfg(madsim)]
pub fn stall_by(stalls: impl FnMut(Stall) -> u64 + 'static) -> StallGuard {
    STALLS.with(|s| *s.borrow_mut() = Some(Box::new(stalls)));
    StallGuard(())
}

#[cfg(madsim)]
#[must_use]
#[derive(Debug)]
pub struct StallGuard(());

#[cfg(madsim)]
impl Drop for StallGuard {
    fn drop(&mut self) {
        STALLS.with(|s| s.borrow_mut().take());
    }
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
        self.global().saturating_add(machine_start_ms())
    }
}

impl<G: Fn() -> u64> SkewedClock<G> {
    fn global(&self) -> u64 {
        (self.global)()
    }
}
