//! What moved to `wasmkeep_cluster::tenure` against a copy of what it was, both on one script
//! under a held clock: the same requests at the same times, and the same end.
#![allow(clippy::unwrap_used)] // test code

use std::sync::atomic::{AtomicU64, Ordering};

use wasmkeep_cluster::holds::Validity;
use wasmkeep_cluster::lease::Until;
use wasmkeep_cluster::tenure;

use super::*;

/// Both clocks of a node, by the runtime's held clock.
#[derive(Debug, Clone, Copy)]
pub(super) struct Held(pub(super) tokio::time::Instant);

impl Clock for Held {
    fn now_ms(&self) -> u64 {
        1_000_000 + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms() + 500_000
    }
}

/// `NodeValidity` as it was, with the clock as a field.
struct Old(tokio::sync::watch::Sender<Validity>, Held);

impl Old {
    fn get(&self) -> Validity {
        *self.0.borrow()
    }

    fn valid_in(&self, epoch: u64) -> bool {
        self.get().valid_in(epoch, self.1.now())
    }

    async fn while_valid<T>(&self, epoch: u64, request: impl Future<Output = T>) -> Option<T> {
        let mut changes = self.0.subscribe();
        let mut request = std::pin::pin!(request);
        loop {
            // Marked seen before the check, as in `LeaseHold::expiry`.
            let left = changes.borrow_and_update().left_ms(self.1.now());
            if !self.valid_in(epoch) {
                return None;
            }
            // Asked again each time the request goes on: a process that was
            // frozen may find its answer, and the lease long gone, at once.
            let going = std::future::poll_fn(|cx| {
                if self.valid_in(epoch) {
                    request.as_mut().poll(cx).map(Some)
                } else {
                    std::task::Poll::Ready(None)
                }
            });
            tokio::select! {
                done = going => return done,
                () = tokio::time::sleep(Duration::from_millis(left)) => {}
                changed = changes.changed() => {
                    if changed.is_err() {
                        return None;
                    }
                }
            }
        }
    }
}

trait Lease {
    fn change(&self, to: Change, clock: Held);
    async fn guards(&self, request: impl Future<Output = u64>) -> Option<u64>;
}

impl Lease for Old {
    fn change(&self, to: Change, clock: Held) {
        self.0.send_modify(|v| to.make(v, clock));
    }

    async fn guards(&self, request: impl Future<Output = u64>) -> Option<u64> {
        self.while_valid(0, request).await
    }
}

impl Lease for tenure::NodeValidity<Held, RuntimeTimer> {
    fn change(&self, to: Change, clock: Held) {
        match to {
            Change::Until(ms) => {
                let _ = self.publish(Some(clock.now().plus(ms)));
            }
            Change::Nothing => {
                let _ = self.publish(self.get().until);
            }
            Change::Over => self.invalidate(),
        }
    }

    async fn guards(&self, request: impl Future<Output = u64>) -> Option<u64> {
        self.while_valid(0, request).await
    }
}

#[derive(Debug, Clone, Copy)]
enum Change {
    Until(u64),
    Nothing,
    Over,
}

impl Change {
    fn make(self, v: &mut Validity, clock: Held) {
        let until: Option<Until> = match self {
            Self::Until(ms) => Some(clock.now().plus(ms)),
            Self::Nothing => v.until,
            Self::Over => return v.invalidate(),
        };
        let _ = v.publish(until, clock.now());
    }
}

/// What happened, each at its time.
type Trace = Vec<(&'static str, u64)>;

/// A request that answers after `takes`, in steps of 7 ms, or is dropped before.
struct Request<'a>(&'a Mutex<Trace>, Held);

impl Request<'_> {
    fn note(&self, what: &'static str) {
        self.0.lock().unwrap().push((what, self.1.now_ms()));
    }

    async fn run(self, takes: u64) -> u64 {
        self.note("sent");
        for _ in 0..takes / 7 {
            tokio::time::sleep(Duration::from_millis(7)).await;
        }
        tokio::time::sleep(Duration::from_millis(takes % 7)).await;
        self.note("answered");
        takes
    }
}

impl Drop for Request<'_> {
    fn drop(&mut self) {
        self.note("gone");
    }
}

async fn run(
    lease: &impl Lease,
    clock: Held,
    first: u64,
    takes: u64,
    changes: &[(u64, Change)],
) -> Trace {
    let trace = Mutex::new(Vec::new());
    lease.change(Change::Until(first), clock);
    let changing = async {
        for (after, to) in changes {
            tokio::time::sleep(Duration::from_millis(*after)).await;
            lease.change(*to, clock);
        }
        std::future::pending::<()>().await;
    };
    let guarded = lease.guards(Request(&trace, clock).run(takes));
    let end = tokio::select! {
        biased;
        end = guarded => end,
        () = changing => None,
    };
    let what = if end.is_some() { "done" } else { "given up" };
    let mut trace = trace.into_inner().unwrap();
    trace.push((what, clock.now_ms()));
    trace
}

/// Numbers from a seed.
pub(super) struct Numbers(pub(super) AtomicU64);

impl Numbers {
    pub(super) fn below(&self, n: u64) -> u64 {
        let mut x = self.0.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.store(x, Ordering::Relaxed);
        x % n
    }
}

/// A runtime whose clock stands still but for its timers.
pub(super) fn held<T>(run: impl AsyncFnOnce(Held) -> T) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async { run(Held(tokio::time::Instant::now())).await })
}

/// A request under a lease that is renewed, ends or is lost: sent, answered and given up at
/// the same moments as before.
#[test]
fn a_guarded_request_goes_as_it_did() {
    let mut ends = [0, 0];
    for seed in 1..=2_000 {
        let n = Numbers(AtomicU64::new(seed * 0x9e37_79b9));
        let (first, takes) = (n.below(60), n.below(200));
        let changes: Vec<(u64, Change)> = (0..n.below(6))
            .map(|_| {
                let to = match n.below(8) {
                    0 => Change::Over,
                    1 => Change::Nothing,
                    _ => Change::Until(n.below(90)),
                };
                (n.below(50), to)
            })
            .collect();
        let old = held(async |clock| {
            let lease = Old(tokio::sync::watch::Sender::new(Validity::default()), clock);
            run(&lease, clock, first, takes, &changes).await
        });
        let new = held(async |clock| {
            let lease = tenure::NodeValidity::with(clock, RuntimeTimer);
            run(&lease, clock, first, takes, &changes).await
        });
        assert_eq!(old, new, "seed {seed}: {first} {takes} {changes:?}");
        ends[usize::from(new.last().unwrap().0 == "done")] += 1;
    }
    assert!(ends.iter().all(|n| *n > 300), "{ends:?}");
}

/// A task that used up its turn sees all the same that a time is over: what it was given in
/// the same turn is not taken for an answer in time.
#[tokio::test(start_paused = true)]
async fn a_time_that_is_over_is_seen_at_the_end_of_a_turn() {
    use wasmkeep_cluster::tenure::Timer as _;
    let mut until = std::pin::pin!(RuntimeTimer.sleep_until(tokio::time::Instant::now()));
    let mut after = std::pin::pin!(RuntimeTimer.sleep(Duration::from_secs(1)));
    tokio::time::advance(Duration::from_secs(2)).await;
    std::future::poll_fn(|cx| {
        while std::pin::pin!(tokio::task::consume_budget())
            .poll(cx)
            .is_ready()
        {}
        assert!(until.as_mut().poll(cx).is_ready());
        assert!(after.as_mut().poll(cx).is_ready());
        std::task::Poll::Ready(())
    })
    .await;
}
