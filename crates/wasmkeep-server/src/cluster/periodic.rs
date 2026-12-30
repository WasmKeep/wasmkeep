//! Scheduled reads of the same object or prefix by one process.
//!
//! Each app keeps its own task. Agree on the same tick before sleeping,
//! and start a little ahead of its deadline. The first awake does the
//! work. Only a success can answer another app, only on that very tick.
//! At the deadline waiters share one more attempt for one more lead.
//! Neither a hung request nor losing the first task can stop its peers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use wasmkeep_cluster::lease::BucketError;
use wasmkeep_cluster::lease_removal::NodeListing;

use super::Cluster;

type Publications = Arc<[(Weak<Cluster>, u64)]>;
pub(super) type Drains = Shared<Result<Vec<(String, u64)>, BucketError>>;
type Marker = (Result<Option<Vec<u8>>, BucketError>, Arc<Drains>);

#[derive(Default)]
pub(super) struct Polls {
    pub view: Schedule,
    pub removal: Schedule,
    pub discovery: Shared<Option<Publications>>,
    pub leases: Shared<NodeListing>,
    pub marker: Shared<Marker>,
}

#[derive(Default)]
pub(super) struct Schedule(OnceLock<Instant>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Tick {
    pub start: Instant,
    due: Instant,
    pub number: u128,
}

impl Tick {
    fn end(self) -> Instant {
        self.due + (self.due - self.start)
    }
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

struct Slot<T> {
    tick: Tick,
    until: Instant,
    answer: watch::Receiver<Option<T>>,
}

/// One slot per reader on the transport. The sender belongs
/// only to the task actually doing the read. Dropping it wakes waiters.
pub(super) struct Shared<T> {
    slot: Mutex<Option<Slot<T>>>,
    fallback: AtomicU64,
}

impl<T> Default for Shared<T> {
    fn default() -> Self {
        Self {
            slot: Mutex::new(None),
            fallback: AtomicU64::new(0),
        }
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
        // The second read begins at due, or once the first has failed. It is
        // as fresh as the private reads the waiters would have started
        // then. Share it until one more lead after due.
        for until in [tick.due, tick.end()] {
            let turn = {
                let mut slot = self.slot.lock().unwrap_or_else(|p| p.into_inner());
                let now = Instant::now();
                if now >= until {
                    continue;
                }
                match slot.as_ref() {
                    // Before due this may be the second read already.
                    Some(s) if s.tick == tick && s.until >= until => Some(Err(s.answer.clone())),
                    // Another cadence must leave room for this tick's retry.
                    Some(s) if s.tick != tick && s.tick.end() > now => None,
                    _ => {
                        let (send, answer) = watch::channel(None);
                        *slot = Some(Slot {
                            tick,
                            until,
                            answer,
                        });
                        Some(Ok(send))
                    }
                }
            };
            match turn {
                None => return (read.await, false),
                Some(Ok(send)) => {
                    let answer = read.await;
                    let ok = success(&answer) && Instant::now() < until;
                    if ok {
                        send.send_replace(Some(answer.clone()));
                    }
                    return (answer, ok);
                }
                Some(Err(mut answer)) => {
                    let got = tokio::time::timeout_at(until, answer.wait_for(Option::is_some))
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .and_then(|v| v.clone());
                    if let Some(v) = got
                        && Instant::now() < until
                    {
                        return (v, true);
                    }
                }
            }
        }
        // Spread private retries over 32 ms even on a clock with coarse ticks.
        let delay = self.fallback.fetch_add(1, Ordering::Relaxed) % 32;
        if delay != 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        (read.await, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use tokio::time::{sleep, sleep_until};

    #[tokio::test(start_paused = true)]
    async fn one_more_read_when_the_first_is_slow() {
        let shared = Shared::default();
        let tick = Schedule::default().next(Duration::from_secs(4));
        sleep_until(tick.start).await;
        let reads = RefCell::new(Vec::new());
        let apps = (0..10).map(|_| {
            let read = async {
                reads.borrow_mut().push(Instant::now());
                let n = reads.borrow().len();
                sleep(Duration::from_millis(if n == 1 { 1500 } else { 100 })).await;
                n
            };
            shared.read(tick, read, |_| true)
        });
        let answers = futures_util::future::join_all(apps).await;
        assert_eq!(reads.borrow().len(), 2);
        assert_eq!(reads.borrow()[1], tick.due);
        assert_eq!(answers[0], (1, false));
        assert!(answers[1..].iter().all(|a| *a == (2, true)));
    }

    #[tokio::test(start_paused = true)]
    async fn two_hung_reads_leave_bounded_staggered_private_reads() {
        let shared = Shared::default();
        let tick = Schedule::default().next(Duration::from_secs(4));
        sleep_until(tick.start).await;
        let reads = RefCell::new(Vec::new());
        let apps = (0..10).map(|_| {
            let read = async {
                reads.borrow_mut().push(Instant::now());
                if reads.borrow().len() <= 2 {
                    std::future::pending::<()>().await;
                }
            };
            tokio::time::timeout(
                Duration::from_millis(2100),
                shared.read(tick, read, |_| true),
            )
        });
        let answers = futures_util::future::join_all(apps).await;
        assert_eq!(answers.iter().filter(|r| r.is_err()).count(), 2);
        assert_eq!(
            answers
                .iter()
                .filter(|r| matches!(r, Ok(((), false))))
                .count(),
            8
        );
        let reads = reads.borrow();
        assert_eq!(reads.len(), 10);
        assert_eq!(reads[1], tick.due);
        assert_eq!(reads[2], tick.due + Duration::from_secs(1));
        assert!(reads[9] > reads[2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_at_once_is_not_answered_by_a_burst() {
        // The second read succeeds, or fails as the first did.
        for (heals, total) in [(true, 2), (false, 10)] {
            let shared = Shared::default();
            let tick = Schedule::default().next(Duration::from_secs(4));
            sleep_until(tick.start).await;
            let reads = RefCell::new(Vec::new());
            let apps = (0..10).map(|_| {
                let read = async {
                    reads.borrow_mut().push(Instant::now());
                    let n = reads.borrow().len();
                    sleep(Duration::from_millis(10)).await;
                    heals && n > 1
                };
                shared.read(tick, read, |ok| *ok)
            });
            let answers = futures_util::future::join_all(apps).await;
            assert_eq!(
                answers.iter().filter(|a| a.0).count(),
                if heals { 9 } else { 0 }
            );
            let reads = reads.borrow();
            assert_eq!(reads.len(), total);
            assert_eq!(reads[1], tick.start + Duration::from_millis(10));
            for at in reads.iter() {
                assert!(reads.iter().filter(|r| *r == at).count() <= 1, "a burst");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failure_or_cancellation_wakes_waiters_in_either_window() {
        for second in [false, true] {
            for cancel in [false, true] {
                let shared = Shared::default();
                let tick = Schedule::default().next(Duration::from_secs(4));
                sleep_until(if second { tick.due } else { tick.start }).await;
                let start = Instant::now();
                let issuer = shared.read(
                    tick,
                    async {
                        sleep(Duration::from_millis(100)).await;
                        false
                    },
                    |ok| *ok,
                );
                let limit = Duration::from_millis(if cancel { 50 } else { 100 });
                let (result, waiter) = tokio::join!(
                    tokio::time::timeout(limit, issuer),
                    shared.read(tick, async { true }, |ok| *ok),
                );
                assert_eq!(result.is_err(), cancel);
                // In the first window the waiter issues the second read.
                assert_eq!(waiter, (true, !second));
                assert_eq!(start.elapsed(), limit);
            }
        }
    }
}
