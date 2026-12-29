//! Says how far this node's clock is from the others' (`wasmkeep_cluster::clock_check`): in
//! its heartbeat, in two metrics and, once it is surely off, in the log. **Nothing goes by it:** the
//! lease, the fences, the takeovers and the readiness of the node are as without it.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use wasmkeep_cluster::clock_check::{self, Word};
use wasmkeep_cluster::node_lease::NodeState;

use super::*;

/// How often a clock that is off is said in the log (ms).
const SAID_EVERY_MS: u64 = 600_000;

/// See the module documentation.
#[derive(Debug)]
pub(super) struct Clocks {
    /// The skew the lease allows.
    skew_ms: u64,
    /// What saw the bucket's answers; `None`: no dates (a directory, a test).
    bucket: Option<Arc<crate::settle::Settle>>,
    said_ms: AtomicU64,
}

impl Clocks {
    pub(super) fn new(config: &LeaseConfig, bucket: Option<Arc<crate::settle::Settle>>) -> Self {
        Self {
            skew_ms: config.max_skew_ms(),
            bucket,
            said_ms: AtomicU64::new(0),
        }
    }

    /// How far this node's clock is ahead of the bucket's (behind: negative), once known.
    pub(super) fn bucket_offset_ms(&self) -> Option<i64> {
        self.bucket.as_ref()?.clock_offset_ms(now())
    }

    /// Compares with the heartbeats `nodes`, just read; `mine` is this process. How far this
    /// node's clock is ahead of the middle of all nodes', if another one says its own.
    pub(super) fn compare(&self, nodes: &[NodeInfo], mine: &str) -> Option<i64> {
        let of_bucket = self.bucket_offset_ms();
        let off = of_bucket.and_then(|offset| {
            let live = nodes.iter().filter(|n| n.lease == Some(NodeState::Live));
            let words = live.map(|n| Word {
                process: n.process.as_deref().unwrap_or(&n.id),
                offset_ms: n.clock_ms,
                written_at_ms: n.written_at_ms,
            });
            let others = clock_check::others((mine, now_ms(), offset), words);
            clock_check::off_by(offset, &others, self.skew_ms)
        });
        crate::metrics::clock_offsets(of_bucket, off);
        self.say(of_bucket, off);
        off
    }

    fn say(&self, of_bucket: Option<i64>, off: Option<i64>) {
        let Some(ms) = off.or(of_bucket) else { return };
        if ms.unsigned_abs() <= clock_check::told_from_ms(self.skew_ms) {
            return;
        }
        let steady = now().steady_ms;
        let said = self.said_ms.load(Relaxed);
        if said != 0 && steady.saturating_sub(said) < SAID_EVERY_MS {
            return;
        }
        self.said_ms.store(steady, Relaxed);
        let from_bucket_ms = of_bucket.unwrap_or(0);
        if let Some(from_nodes_ms) = off {
            tracing::warn!(
                from_nodes_ms,
                from_bucket_ms,
                "this node's clock is further from the other nodes' than the lease allows for. \
                 Look at the time service of this machine (`timedatectl`, `chronyc tracking`) \
                 and have it set the clock; `cluster status` shows every node's"
            );
        } else {
            tracing::warn!(
                from_bucket_ms,
                "this node's clock and the bucket's are further apart than the lease allows for, \
                 and no other node says which is wrong. Look at the time service of this machine \
                 (`timedatectl`, `chronyc tracking`)"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a node whose bucket's answers took 904 ms, dated `ahead_ms` ahead of its clock,
    /// finds beside another that says `other_ms`, and whether it warns.
    fn found(ahead_ms: i64, other_ms: i64) -> (i64, bool) {
        let settle = crate::settle::Settle::new();
        settle.dated_slowly(904, ahead_ms);
        let clocks = Clocks::new(&LeaseConfig::default_safe(), Some(settle));
        let at = now_ms().saturating_add_signed(ahead_ms);
        let body = format!(
            "wasmkeep-node 3\nlive beef\n{at}\nb\nhttp://b\n0.28.0\n\n\n\nserving\n\ntake clock={other_ms}\n"
        );
        let other = NodeInfo::decode(body.as_bytes()).expect("a heartbeat");
        let off = clocks.compare(&[other], "a").expect("both say one");
        (off, clocks.said_ms.load(Relaxed) != 0)
    }

    /// Both clocks are right. The bucket dated this node's requests as they came, at the end
    /// of a second, and answered late; the other node was measured wrong the other way.
    #[test]
    fn what_the_measure_itself_is_wrong_by_gives_no_warning() {
        let (off, warned) = found(-999, -51);
        assert!((1_000..1_100).contains(&off), "{off}");
        assert!(!warned, "warned at {off} ms, and no clock is off");
    }

    /// With the same answers, a clock that is really three seconds behind.
    #[test]
    fn a_clock_that_is_really_off_gives_one_however_it_is_measured() {
        let (off, warned) = found(3_000 - 999, -51);
        assert!((-3_000..-1_500).contains(&off), "{off}");
        assert!(warned, "no warning at {off} ms");
    }
}
