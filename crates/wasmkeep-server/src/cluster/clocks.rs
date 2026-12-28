//! Whether this node's clock fits those of the others, and what follows if not (ADR 0020,
//! amendment of 2026-12-28, clocks that are compared; `wasmkeep_cluster::clock_check`).
//!
//! The dates of the bucket's answers say how far this node's clock is from the bucket's.
//! Each heartbeat carries that, and each time heartbeats were read this node compares: off
//! is how far it is from the middle of all, so the bucket's clock drops out.
//!
//! From the skew on that is a warning. Beyond half of safety plus grace the node takes no
//! actor, fences nobody, does not start, and acts for less than its lease says if it is
//! behind. It goes on with what it holds, and with everything once its clock is right.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use wasmkeep_cluster::clock_check::{self, Compared, Word};
use wasmkeep_cluster::holds::Validity;
use wasmkeep_cluster::node_lease::NodeState;

use super::*;

/// How often a clock that is off is said in the log (ms).
const SAID_EVERY_MS: u64 = 60_000;

/// See the module documentation.
#[derive(Debug)]
pub(crate) struct Clocks {
    config: LeaseConfig,
    /// What saw the bucket's answers; `None`: no dates (a directory, a test).
    bucket: Option<Arc<crate::settle::Settle>>,
    compared: Compared,
    said_ms: AtomicU64,
}

impl Clocks {
    pub(super) fn new(
        config: LeaseConfig,
        bucket: Option<Arc<crate::settle::Settle>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            bucket,
            compared: Compared::new(config),
            said_ms: AtomicU64::new(0),
        })
    }

    /// How far this node's clock is ahead of the bucket's (behind: negative), once known.
    pub(super) fn bucket_offset_ms(&self) -> Option<i64> {
        self.bucket.as_ref()?.clock_offset_ms(now())
    }

    /// How far it is ahead of the middle of all nodes, once another one said its own.
    #[cfg(test)]
    pub(crate) fn off_ms(&self) -> Option<i64> {
        self.compared.off_ms(now())
    }

    /// Whether that is more than one node of two may be off: it takes nothing on.
    pub(crate) fn beyond(&self) -> bool {
        self.compared.beyond(now())
    }

    /// `validity`, over sooner if this node is so far behind that the others would count
    /// from too early a date.
    pub(super) fn shorten(&self, validity: Validity, now: Now) -> Validity {
        self.compared.shorten(validity, now)
    }

    /// Compares with the heartbeats `nodes`, just read; `mine` is this process.
    pub(super) fn compare(&self, nodes: &[NodeInfo], mine: &str) {
        let now = now();
        let mine_ms = self.bucket_offset_ms();
        let others = mine_ms.map(|offset| {
            let live = nodes.iter().filter(|n| n.lease == Some(NodeState::Live));
            let words = live.map(|n| Word {
                process: n.process.as_deref().unwrap_or(&n.id),
                offset_ms: n.clock_ms,
                written_at_ms: n.written_at_ms,
            });
            clock_check::others((mine, now.wall_ms, offset), words, clock_check::KEPT_FOR_MS)
        });
        self.compared
            .compare(mine_ms, &others.unwrap_or_default(), now);
        let off = self.compared.off_ms(now);
        crate::metrics::clock_offsets(mine_ms, off);
        self.say(mine_ms, off);
    }

    fn say(&self, from_bucket: Option<i64>, off: Option<i64>) {
        let (warn, limit) = (
            clock_check::warn_ms(&self.config),
            clock_check::limit_ms(&self.config),
        );
        let far = |ms: Option<i64>, than: u64| ms.is_some_and(|ms| ms.unsigned_abs() > than);
        if !far(off.or(from_bucket), warn) {
            return;
        }
        let steady = now().steady_ms;
        let said = self.said_ms.load(Relaxed);
        if said != 0 && steady.saturating_sub(said) < SAID_EVERY_MS {
            return;
        }
        self.said_ms.store(steady, Relaxed);
        let from_bucket_ms = from_bucket.unwrap_or(0);
        match off {
            Some(off_ms) if off_ms.unsigned_abs() > limit => tracing::error!(
                off_ms,
                from_bucket_ms,
                limit_ms = limit,
                "this node's clock is too far from the other nodes': it takes no actor and \
                 fences no node until it is right, and acts for less long if the bucket goes \
                 away; set the clock, and look at its time service"
            ),
            Some(off_ms) => tracing::warn!(
                off_ms,
                from_bucket_ms,
                limit_ms = limit,
                "this node's clock is further from the other nodes' than the skew allowed"
            ),
            None => tracing::warn!(
                from_bucket_ms,
                "this node's clock and the bucket's differ by more than the skew allowed; no \
                 other node says its own, so nothing tells which is wrong"
            ),
        }
    }
}
