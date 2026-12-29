//! Operator limits for one tenant and app on one node (ADR 0064).
use std::sync::{Arc, Mutex};
use std::time::Duration;
// The simulator controls the standard clock. Server tests pause Tokio's.
#[cfg(madsim)]
use std::time::Instant;
#[cfg(not(madsim))]
use tokio::time::Instant;

const TOKEN: u128 = 1_000_000_000;

#[derive(Debug)]
struct Bucket {
    per_second: usize,
    burst: usize,
    credit: Mutex<Credit>,
}

#[derive(Debug)]
struct Credit {
    at: Instant,
    available: u128,
}

impl Bucket {
    fn take(&self) -> bool {
        let mut credit = self.credit.lock().unwrap_or_else(|p| p.into_inner());
        // Read the clock under the lock so concurrent updates stay in order.
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(credit.at).as_nanos();
        credit.at = now;
        let earned = elapsed.saturating_mul(self.per_second as u128);
        credit.available = credit
            .available
            .saturating_add(earned)
            .min(self.burst as u128 * TOKEN);
        if credit.available < TOKEN {
            return false;
        }
        credit.available -= TOKEN;
        true
    }
}

/// Keep one copy per app in the supervisor. Clones share request credit.
#[derive(Debug, Clone, Default)]
pub struct AppLimits {
    /// Guest CPU time for each actor event. Defaults to the runtime budget.
    pub actor_cpu: Option<Duration>,
    /// Total CPU of guest SQLite statements in one event.
    pub sql_cpu: Option<Duration>,
    #[cfg(not(madsim))]
    pub(crate) sql_queue: Option<Arc<crate::sql_queue::SqlQueue>>,
    requests: Option<Arc<Bucket>>,
}

impl AppLimits {
    /// Make a FIFO queue shared by all clones of this app's limits.
    #[cfg(not(madsim))]
    pub fn set_max_sql_in_flight(&mut self, slots: usize) -> Result<(), &'static str> {
        if slots == 0 || slots > tokio::sync::Semaphore::MAX_PERMITS {
            return Err("max-sql-in-flight must be positive and fit the semaphore");
        }
        self.sql_queue = Some(Arc::new(crate::sql_queue::SqlQueue::new(slots)));
        Ok(())
    }

    /// Number of guest SQLite calls admitted at once, if capped.
    #[cfg(not(madsim))]
    pub fn max_sql_in_flight(&self) -> Option<usize> {
        self.sql_queue.as_ref().map(|q| q.limit)
    }

    /// Start a full bucket, shared by all clients and paths.
    pub fn set_request_rate(
        &mut self,
        per_second: usize,
        burst: usize,
    ) -> Result<(), &'static str> {
        if per_second == 0 || burst == 0 {
            return Err("requests-per-second and request-burst must be positive");
        }
        self.requests = Some(Arc::new(Bucket {
            per_second,
            burst,
            credit: Mutex::new(Credit {
                at: Instant::now(),
                available: burst as u128 * TOKEN,
            }),
        }));
        Ok(())
    }

    pub(crate) fn request_caps(&self) -> Option<(usize, usize)> {
        self.requests.as_ref().map(|b| (b.per_second, b.burst))
    }

    pub(crate) fn take(&self) -> bool {
        self.requests.as_ref().is_none_or(|b| b.take())
    }

    /// Whether any of the node file keys is set.
    pub fn configured(&self) -> bool {
        #[cfg(not(madsim))]
        if self.sql_queue.is_some() {
            return true;
        }
        self.sql_cpu.is_some() || self.actor_cpu.is_some() || self.limits_requests()
    }

    /// Whether this app has an operator request limit.
    pub fn limits_requests(&self) -> bool {
        self.requests.is_some()
    }
}

#[cfg(all(test, not(madsim)))]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_restart_shares_credit_and_a_new_process_starts_full() {
        let configured = || {
            let mut limits = AppLimits::default();
            limits.set_request_rate(3, 1).unwrap();
            limits
        };
        let limits = configured();
        assert!(limits.take());
        let restarted = limits.clone();
        tokio::time::advance(Duration::from_nanos(333_333_333)).await;
        assert!(!restarted.take());
        assert!(configured().take());
        tokio::time::advance(Duration::from_nanos(1)).await;
        assert!(restarted.take());
        assert!(!limits.take());
    }
}
