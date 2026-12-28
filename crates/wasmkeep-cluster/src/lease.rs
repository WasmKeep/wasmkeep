//! Actor leases on a bucket with conditional writes: exactly one owner.
//!
//! Retired in the server by [ADR 0020] (one lease per node,
//! `crate::node_lease`). This module remains for the shared traits and types
//! ([`Bucket`], [`Clock`], [`LeaseConfig`], [`Version`]) and the in-memory
//! bucket of the tests. The per-actor lease operations, the decoder of
//! their records (version 1 of the lease) and `madsim_lease`, the simulation
//! of the retired protocol, were removed in 0.15: no version since 0.11
//! writes such a record, and `wasmkeep cluster markers clean` of 0.14 is
//! the last reader that folded one. Its timing ([`LeaseConfig`]) and the
//! safety argument below are what the node lease still rests on.
//!
//! [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
//!
//! The retired lease for an actor was one object, `leases/<tenant>/<class>/<name>`,
//! holding the owner node, a generation and an expiry (owner's clock, ms).
//! Every write is conditional: create-if-absent, or replace-if-version (S3
//! `If-None-Match: *` / `If-Match`). The generation increments on every
//! acquisition and fences everything the owner writes (it is part of the
//! object keys of replicated segments).
//!
//! # Safety argument
//!
//! Clocks may differ by up to `max_skew`. An owner sends its write at its own
//! time `t` and stores `expires_at = t + ttl`; it only *acts* as owner until
//! `t + ttl - safety` (its clock), which in real time is no later than
//! `t_real + ttl - safety`. Another node takes over only once its own clock
//! passes `expires_at + grace`, which in real time is no earlier than
//! `t_real + ttl + grace - 2 * max_skew`. So the two never overlap when
//! `grace + safety >= 2 * max_skew`; [`LeaseConfig::new`] enforces it.
//! A write that was delayed and applied late cannot extend anything: its
//! version check fails if anyone wrote in between.

/// Opaque object version (an S3 ETag), only ever passed back to the bucket
/// in a conditional write. Two tokens for the same object state need not be
/// equal: R2 returns a version id with a write and none with a read, so the
/// token a write returns differs from the one a read of it returns. Never
/// compare them; let the bucket decide.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Version(pub String);

/// Why a bucket call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BucketError {
    /// The precondition failed: the object exists, or has another version.
    #[error("precondition failed")]
    Conflict,
    /// No answer, or an error. A write may or may not have been applied.
    #[error("bucket unavailable: {0}")]
    Unavailable(String),
}

/// Conditional object operations, as S3, R2 and MinIO provide them.
#[allow(async_fn_in_trait)]
pub trait Bucket {
    /// The object and its version, if present.
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError>;
    /// Creates the object only if absent.
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError>;
    /// Replaces the object only if its version is `expected`.
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError>;
}

/// This node's clocks, in milliseconds.
pub trait Clock {
    /// The wall clock: milliseconds since the Unix epoch (or since the start of a
    /// simulation), which objects are dated by. Those of different nodes may differ by up to
    /// [`LeaseConfig::max_skew_ms`]. Somebody may set it.
    fn now_ms(&self) -> u64;

    /// A clock that nobody sets, since any moment, and that goes on while the machine
    /// sleeps. It means nothing to another process.
    fn steady_ms(&self) -> u64;

    /// Both.
    fn now(&self) -> Now {
        Now {
            wall_ms: self.now_ms(),
            steady_ms: self.steady_ms(),
        }
    }
}

/// Where [`steady_ms`] begins, far from 0: a moment before the machine started has a number
/// too.
const STEADY_START: u64 = 1 << 42;

/// A clock that nobody sets, in milliseconds since any moment: [`Clock::steady_ms`] of a
/// real node. On Linux it is `CLOCK_BOOTTIME`, on macOS `CLOCK_MONOTONIC`, which both go on
/// while the machine sleeps (`Instant` does not, on either). Elsewhere it is `Instant`, and
/// a sleep shows by the wall clock alone.
pub fn steady_ms() -> u64 {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        #[cfg(target_os = "linux")]
        let clock = rustix::time::ClockId::Boottime;
        #[cfg(target_os = "macos")]
        let clock = rustix::time::ClockId::Monotonic;
        let now = rustix::time::clock_gettime(clock);
        let secs = u64::try_from(now.tv_sec).unwrap_or(0);
        let ms = u64::try_from(now.tv_nsec / 1_000_000).unwrap_or(0);
        STEADY_START.saturating_add(secs.saturating_mul(1_000).saturating_add(ms))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        let start = START.get_or_init(std::time::Instant::now);
        let ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        STEADY_START.saturating_add(ms)
    }
}

/// One moment by both clocks of a node ([`Clock::now`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Now {
    pub wall_ms: u64,
    pub steady_ms: u64,
}

impl Now {
    /// `ms` by both clocks: for tests, and simulations of clocks that nobody sets.
    pub fn both(ms: u64) -> Self {
        Self {
            wall_ms: ms,
            steady_ms: ms,
        }
    }

    /// `ms` later, by both clocks.
    pub fn plus(self, ms: u64) -> Until {
        Until {
            wall_ms: self.wall_ms.saturating_add(ms),
            steady_ms: self.steady_ms.saturating_add(ms),
        }
    }
}

/// The end of a time that this node may use, by both of its clocks: it is over as soon as
/// one of them says so (ADR 0020, amendment of 2026-12-28, the steady clock).
///
/// The wall clock alone would give a node longer than it has if somebody set it back
/// meanwhile, and another node counts the time from the date in an object, by a clock of
/// its own. The steady one alone could miss a time in which the machine stood still.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Until {
    pub wall_ms: u64,
    pub steady_ms: u64,
}

impl Until {
    /// Whether it is still to come, by both clocks.
    pub fn is_ahead(self, now: Now) -> bool {
        self.left_ms(now) > 0
    }

    /// How long until then, by the clock that is there first.
    pub fn left_ms(self, now: Now) -> u64 {
        let wall = self.wall_ms.saturating_sub(now.wall_ms);
        wall.min(self.steady_ms.saturating_sub(now.steady_ms))
    }
}

/// Lease timing. Build with [`LeaseConfig::new`], which checks safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseConfig {
    ttl_ms: u64,
    grace_ms: u64,
    safety_ms: u64,
    max_skew_ms: u64,
}

/// A lease configuration that cannot guarantee a single owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unsafe lease config: {0}")]
pub struct ConfigError(&'static str);

impl LeaseConfig {
    /// `ttl`: lease length. `grace`: extra wait before taking over an expired
    /// lease. `safety`: how early an owner stops acting before its expiry.
    /// `max_skew`: the largest clock difference between nodes tolerated.
    pub fn new(
        ttl_ms: u64,
        grace_ms: u64,
        safety_ms: u64,
        max_skew_ms: u64,
    ) -> Result<Self, ConfigError> {
        if safety_ms >= ttl_ms {
            return Err(ConfigError("safety must be shorter than the ttl"));
        }
        if grace_ms.saturating_add(safety_ms) < max_skew_ms.saturating_mul(2) {
            return Err(ConfigError("grace + safety must be at least 2 x max_skew"));
        }
        Ok(Self::new_unchecked(
            ttl_ms,
            grace_ms,
            safety_ms,
            max_skew_ms,
        ))
    }

    /// Skips the safety check. Only for simulations proving the check matters.
    #[doc(hidden)]
    pub fn new_unchecked(ttl_ms: u64, grace_ms: u64, safety_ms: u64, max_skew_ms: u64) -> Self {
        Self {
            ttl_ms,
            grace_ms,
            safety_ms,
            max_skew_ms,
        }
    }

    /// Hand-off defaults: ttl 10 s, grace 5 s, safety 2 s, tolerating 1 s skew.
    pub fn default_safe() -> Self {
        Self::new_unchecked(10_000, 5_000, 2_000, 1_000)
    }

    /// Lease length.
    pub fn ttl_ms(&self) -> u64 {
        self.ttl_ms
    }

    /// How long after a lease runs out another node may take it.
    pub fn grace_ms(&self) -> u64 {
        self.grace_ms
    }

    /// Largest tolerated clock difference.
    pub fn max_skew_ms(&self) -> u64 {
        self.max_skew_ms
    }

    /// How long before its expiry an owner stops acting as one.
    pub fn safety_ms(&self) -> u64 {
        self.safety_ms
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    use super::*;

    /// In-memory bucket; versions are a counter.
    #[derive(Default)]
    pub(crate) struct Mem {
        objects: RefCell<HashMap<String, (Vec<u8>, u64)>>,
        next: Cell<u64>,
        /// The next replace is applied but reported as unavailable (a reply
        /// lost after the write).
        pub(crate) lose_next_reply: Cell<bool>,
        /// The next create or replace is applied but reported as a
        /// conflict (a client's retry after its first try landed: S3's
        /// 409, then 412).
        pub(crate) conflict_after_landing: Cell<bool>,
        /// Another writer's object, written at its key (the record, or a
        /// node lease) right before the next create or replace.
        pub(crate) steal_next: RefCell<Option<(String, Vec<u8>)>>,
        /// The next create or replace is not applied and reported as
        /// unavailable (no answer, and it did not land).
        pub(crate) refuse_next_write: Cell<bool>,
        /// The next replace is not applied and reported as a conflict,
        /// though its condition holds.
        pub(crate) refuse_unchanged: Cell<bool>,
        /// After this many more successful reads, one read fails.
        pub(crate) fail_get_after: Cell<Option<u32>>,
        /// The next `n` reads of `key` return `body` (an earlier version
        /// a stale replica or cache still serves), whatever is stored.
        pub(crate) serve_stale: RefCell<Option<(String, Vec<u8>, u32)>>,
    }

    impl Mem {
        fn bump(&self) -> Version {
            self.next.set(self.next.get() + 1);
            Version(self.next.get().to_string())
        }

        /// Another writer: `key` overwritten with `body` (`None`: deleted),
        /// whatever its version.
        pub(crate) fn overwrite(&self, key: &str, body: Option<&[u8]>) {
            match body {
                Some(body) => {
                    let v = self.bump();
                    self.objects
                        .borrow_mut()
                        .insert(key.into(), (body.to_vec(), v.0.parse().unwrap_or(0)));
                }
                None => {
                    self.objects.borrow_mut().remove(key);
                }
            }
        }
    }

    impl Bucket for &Mem {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            match self.fail_get_after.get() {
                Some(0) => {
                    self.fail_get_after.set(None);
                    return Err(BucketError::Unavailable("read failed".into()));
                }
                Some(n) => self.fail_get_after.set(Some(n - 1)),
                None => {}
            }
            {
                let mut stale = self.serve_stale.borrow_mut();
                if let Some((k, body, n)) = stale.as_mut()
                    && k == key
                    && *n > 0
                {
                    *n -= 1;
                    return Ok(Some((body.clone(), Version("0".into()))));
                }
            }
            Ok(self
                .objects
                .borrow()
                .get(key)
                .map(|(b, v)| (b.clone(), Version(v.to_string()))))
        }
        async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
            if let Some((k, other)) = self.steal_next.take() {
                self.overwrite(&k, Some(&other));
            }
            if self.refuse_next_write.replace(false) {
                return Err(BucketError::Unavailable("no answer".into()));
            }
            if self.objects.borrow().contains_key(key) {
                return Err(BucketError::Conflict);
            }
            let v = self.bump();
            self.objects
                .borrow_mut()
                .insert(key.into(), (body, v.0.parse().unwrap_or(0)));
            if self.conflict_after_landing.replace(false) {
                return Err(BucketError::Conflict);
            }
            Ok(v)
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            if let Some((k, other)) = self.steal_next.take() {
                self.overwrite(&k, Some(&other));
            }
            if self.refuse_next_write.replace(false) {
                return Err(BucketError::Unavailable("no answer".into()));
            }
            if self.refuse_unchanged.replace(false) {
                return Err(BucketError::Conflict);
            }
            let current = self.objects.borrow().get(key).map(|(_, v)| v.to_string());
            if current.as_deref() != Some(expected.0.as_str()) {
                return Err(BucketError::Conflict);
            }
            let v = self.bump();
            self.objects
                .borrow_mut()
                .insert(key.into(), (body, v.0.parse().unwrap_or(0)));
            if self.lose_next_reply.replace(false) {
                return Err(BucketError::Unavailable("reply lost".into()));
            }
            if self.conflict_after_landing.replace(false) {
                return Err(BucketError::Conflict);
            }
            Ok(v)
        }
    }

    pub(crate) struct At<'a>(pub(crate) &'a Cell<u64>);
    impl Clock for At<'_> {
        fn now_ms(&self) -> u64 {
            self.0.get()
        }

        fn steady_ms(&self) -> u64 {
            self.now_ms()
        }
    }

    /// The in-memory bucket never suspends, so one poll completes.
    pub(crate) fn run<F: Future>(f: F) -> F::Output {
        let mut f = std::pin::pin!(f);
        match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(v) => v,
            Poll::Pending => unreachable!("in-memory futures never suspend"),
        }
    }

    #[test]
    fn config_rejects_skew_it_cannot_cover() {
        assert!(LeaseConfig::new(1_000, 500, 200, 350).is_ok());
        assert!(LeaseConfig::new(1_000, 500, 200, 351).is_err());
        assert!(LeaseConfig::new(1_000, 500, 1_000, 0).is_err());
        let d = LeaseConfig::default_safe();
        assert_eq!(
            LeaseConfig::new(d.ttl_ms, d.grace_ms, d.safety_ms, d.max_skew_ms),
            Ok(d)
        );
    }
}
