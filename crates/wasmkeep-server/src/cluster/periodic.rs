//! Scheduled reads of the same object or prefix by one process.
//!
//! Each app keeps its own task. Agree on the same tick before sleeping,
//! and start a little ahead of its deadline. The first awake does the
//! work. Only a success can answer another app, only on that very tick.
//! At the deadline a sibling still without an answer reads for itself.
//! Neither a hung request nor losing the first task can stop its peers.

use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use wasmkeep_cluster::lease::BucketError;
use wasmkeep_cluster::lease_removal::NodeListing;

use super::Cluster;

type Publications = Arc<[(Weak<Cluster>, u64)]>;
type Drains = Result<Vec<(String, u64)>, BucketError>;

#[derive(Default)]
pub(super) struct Polls {
    pub view: Schedule,
    pub removal: Schedule,
    pub discovery: Shared<Option<Publications>>,
    pub leases: Shared<NodeListing>,
    pub marker: Shared<Result<Option<Vec<u8>>, BucketError>>,
    pub drains: Shared<Drains>,
}

#[derive(Default)]
pub(super) struct Schedule(OnceLock<Instant>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Tick {
    pub start: Instant,
    due: Instant,
    pub number: u128,
}

impl Schedule {
    /// Keep the phase when apps join or leave. Different periods keep
    /// their own cadence. Skip missed ticks rather than replaying them.
    pub(super) fn next(&self, period: Duration) -> Tick {
        let origin = self.0.get_or_init(Instant::now);
        let now = Instant::now();
        let lead = (period / 4).min(Duration::from_secs(1));
        let elapsed = now.duration_since(*origin) + lead;
        let nanos = period.as_nanos().max(1);
        let number = elapsed.as_nanos() / nanos + 1;
        let rest = elapsed.as_nanos() % nanos;
        let rest = Duration::new((rest / 1_000_000_000) as u64, (rest % 1_000_000_000) as u32);
        let start = now + (period - rest);
        Tick {
            start,
            due: start + lead,
            number,
        }
    }
}

type Slot<T> = (Tick, watch::Receiver<Option<T>>);

/// One slot per reader on the transport. The sender belongs
/// only to the task actually doing the read. Dropping it wakes waiters.
pub(super) struct Shared<T>(Mutex<Option<Slot<T>>>);

impl<T> Default for Shared<T> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<T: Clone> Shared<T> {
    /// False in the second position means an independent attempt. In
    /// particular a private marker GET must have its own drain LIST.
    pub(super) async fn read(
        &self,
        tick: Tick,
        read: impl Future<Output = T>,
        success: impl Fn(&T) -> bool,
    ) -> (T, bool) {
        if Instant::now() >= tick.due {
            return (read.await, false);
        }
        let turn = {
            let mut slot = self.0.lock().unwrap_or_else(|p| p.into_inner());
            match slot.as_ref() {
                Some((at, answer)) if *at == tick => Some(Err(answer.clone())),
                // A different cadence still in progress. Never replace
                // its marker and then reuse its earlier drain listing.
                Some((at, _)) if at.due > Instant::now() => None,
                _ => {
                    let (send, answer) = watch::channel(None);
                    *slot = Some((tick, answer));
                    Some(Ok(send))
                }
            }
        };
        match turn {
            None => (read.await, false),
            Some(Ok(send)) => {
                let answer = read.await;
                let ok = success(&answer) && Instant::now() < tick.due;
                if ok {
                    send.send_replace(Some(answer.clone()));
                }
                (answer, ok)
            }
            Some(Err(mut answer)) => {
                let got = tokio::time::timeout_at(tick.due, answer.wait_for(Option::is_some))
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .and_then(|v| v.clone());
                match got {
                    Some(v) if Instant::now() < tick.due => (v, true),
                    _ => (read.await, false),
                }
            }
        }
    }
}
