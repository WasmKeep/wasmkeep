//! The reads of ownership records that route a request, a call, an upgrade or
//! an alarm: one under way for each actor, shared by whoever waits for it,
//! and a bound on how many wait for a slow one.

use std::sync::{Mutex, MutexGuard, PoisonError};

use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, Shared, WeakShared};
use tokio::sync::Semaphore;

use super::*;

/// Most waits past [`ADMISSION_WAIT`] at once on a node ([`SLOW_WAITS`]).
const MAX_SLOW_WAITS: usize = 512;

/// The places of those that wait past [`ADMISSION_WAIT`], for every app of
/// the process. Nothing else bounds them: the read comes before the ingress
/// limits and before any mailbox, and what waits for it holds its connection,
/// its head and, for a call from another node, its body. Over it, a wait ends
/// at [`ADMISSION_WAIT`], as every wait did before.
static SLOW_WAITS: Semaphore = Semaphore::const_new(MAX_SLOW_WAITS);

/// A read's answer; `None`: it failed, or had none in its own time.
type Read<T> = BoxFuture<'static, Option<T>>;

/// The read under way for each actor, with a number of its own.
type UnderWay<T> = HashMap<ActorAddress, (u64, WeakShared<Read<T>>)>;

/// The reads under way, and the places of those that wait long for one.
pub(super) struct RouteReads<T: Clone> {
    under_way: Mutex<UnderWay<T>>,
    started: std::sync::atomic::AtomicU64,
    slow_waits: &'static Semaphore,
}

impl<T: Clone> Default for RouteReads<T> {
    fn default() -> Self {
        Self::within(&SLOW_WAITS)
    }
}

impl<T: Clone> RouteReads<T> {
    fn within(slow_waits: &'static Semaphore) -> Self {
        Self {
            under_way: Mutex::default(),
            started: std::sync::atomic::AtomicU64::new(0),
            slow_waits,
        }
    }

    fn under_way(&self) -> MutexGuard<'_, UnderWay<T>> {
        self.under_way
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The answer of the read of `address` under way, or of the one `start`
    /// makes. `fresh`: never one that began before this, for a caller that
    /// was just shown an earlier answer to be old; those after it join it.
    ///
    /// The read goes on while anyone waits for it, and is dropped with the
    /// last one.
    pub(super) async fn read(
        &self,
        address: &ActorAddress,
        fresh: bool,
        start: impl FnOnce() -> Read<T>,
    ) -> Option<T> {
        let mut waiter = self.join(address, fresh, start);
        let read = waiter.read.as_mut()?;
        let answer = match tokio::time::timeout(ADMISSION_WAIT, &mut *read).await {
            Ok(answer) => answer,
            Err(_) => {
                let _place = self.slow_waits.try_acquire().ok()?;
                read.await
            }
        };
        waiter.answered = true;
        answer
    }

    fn join(
        &self,
        address: &ActorAddress,
        fresh: bool,
        start: impl FnOnce() -> Read<T>,
    ) -> Waiter<'_, T> {
        let mut under_way = self.under_way();
        let joined = under_way
            .get(address)
            .filter(|_| !fresh)
            .and_then(|(number, weak)| Some((*number, weak.upgrade()?)))
            // One answered already is not under way: its answer is as old as
            // its slowest waiter.
            .filter(|(_, read)| read.peek().is_none());
        let (number, read) = joined.unwrap_or_else(|| {
            let number = self
                .started
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let read = start().shared();
            if let Some(weak) = read.downgrade() {
                under_way.insert(address.clone(), (number, weak));
            }
            (number, read)
        });
        Waiter {
            reads: self,
            address: address.clone(),
            number,
            read: Some(read),
            answered: false,
        }
    }
}

/// One that waits for a read. The first to have its answer, or else the last
/// to leave, takes it off the table.
struct Waiter<'a, T: Clone> {
    reads: &'a RouteReads<T>,
    address: ActorAddress,
    number: u64,
    read: Option<Shared<Read<T>>>,
    answered: bool,
}

impl<T: Clone> Drop for Waiter<'_, T> {
    fn drop(&mut self) {
        let mut under_way = self.reads.under_way();
        // Under the lock, so that of two that leave at once one is the last.
        self.read = None;
        let done = under_way.get(&self.address).is_some_and(|(number, weak)| {
            *number == self.number && (self.answered || weak.upgrade().is_none())
        });
        if done {
            under_way.remove(&self.address);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn actor(n: usize) -> ActorAddress {
        ActorAddress::new("default", "t", format!("x{n}")).unwrap()
    }

    /// The reads a bucket was sent, those it has not answered, and what it
    /// answers after `takes`.
    #[derive(Clone, Default)]
    struct Bucket {
        sent: Arc<AtomicUsize>,
        open: Arc<AtomicUsize>,
    }

    struct Open(Arc<AtomicUsize>);
    impl Drop for Open {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl Bucket {
        fn read(&self, takes: Duration) -> Read<usize> {
            let n = self.sent.fetch_add(1, Ordering::SeqCst) + 1;
            self.open.fetch_add(1, Ordering::SeqCst);
            let open = Open(Arc::clone(&self.open));
            Box::pin(async move {
                tokio::time::sleep(takes).await;
                drop(open);
                Some(n)
            })
        }
    }

    fn places(n: usize) -> &'static Semaphore {
        Box::leak(Box::new(Semaphore::new(n)))
    }

    /// Callers of one actor share its read; one that is told to read afresh
    /// does not take the answer of a read begun before; and nothing answered
    /// is joined later.
    #[tokio::test(start_paused = true)]
    async fn callers_of_one_actor_share_the_read_under_way() {
        let reads = RouteReads::within(places(100));
        let bucket = Bucket::default();
        let slow = Duration::from_secs(1);
        let x = actor(1);
        let ask = |fresh| reads.read(&x, fresh, || bucket.read(slow));
        let later = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            tokio::join!(ask(false), ask(true), ask(false))
        };
        let (first, second, (joined, afresh, after)) = tokio::join!(ask(false), ask(false), later);
        assert_eq!((first, second, joined), (Some(1), Some(1), Some(1)));
        assert_eq!((afresh, after), (Some(2), Some(2)));
        assert_eq!(ask(false).await, Some(3), "an answered read was joined");
        assert!(reads.under_way().is_empty());
    }

    /// A read lasts as long as one of its callers.
    #[tokio::test(start_paused = true)]
    async fn a_read_ends_with_the_last_that_waits_for_it() {
        let reads = RouteReads::within(places(100));
        let bucket = Bucket::default();
        let slow = Duration::from_secs(1);
        let x = actor(1);
        let ask = || reads.read(&x, false, || bucket.read(slow));
        {
            let mut first = Box::pin(ask());
            let mut second = Box::pin(ask());
            let wait = Duration::from_millis(100);
            assert!(tokio::time::timeout(wait, &mut first).await.is_err());
            assert!(tokio::time::timeout(wait, &mut second).await.is_err());
            drop(first);
            assert_eq!(bucket.open.load(Ordering::SeqCst), 1, "one still waits");
        }
        assert_eq!(bucket.open.load(Ordering::SeqCst), 0);
        assert!(reads.under_way().is_empty());
        assert_eq!(bucket.sent.load(Ordering::SeqCst), 1);
    }

    /// A stalled bucket and a thousand names: past a quarter of a second, no
    /// more wait than there are places, and no more reads stay open. The
    /// others end there, as every wait did before.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_bucket_holds_no_more_than_the_places_there_are() {
        let reads = Arc::new(RouteReads::within(places(MAX_SLOW_WAITS)));
        let bucket = Bucket::default();
        let tasks: Vec<_> = (0..1_000)
            .map(|n| {
                let (reads, bucket) = (Arc::clone(&reads), bucket.clone());
                tokio::spawn(async move {
                    let stalled = || bucket.read(Duration::from_secs(60));
                    let answer = reads.read(&actor(n), false, stalled).await;
                    (answer, tokio::time::Instant::now())
                })
            })
            .collect();
        let started = tokio::time::Instant::now();
        tokio::time::sleep(ADMISSION_WAIT + Duration::from_millis(50)).await;
        assert_eq!(bucket.open.load(Ordering::SeqCst), MAX_SLOW_WAITS);
        assert_eq!(reads.under_way().len(), MAX_SLOW_WAITS);
        let (mut early, mut answered) = (0, 0);
        for task in tasks {
            let (answer, at) = task.await.unwrap();
            match answer {
                None => {
                    assert!(at - started < ADMISSION_WAIT + Duration::from_millis(50));
                    early += 1;
                }
                Some(_) => answered += 1,
            }
        }
        assert_eq!((early, answered), (1_000 - MAX_SLOW_WAITS, MAX_SLOW_WAITS));
        assert!(reads.under_way().is_empty());
        assert_eq!(reads.slow_waits.available_permits(), MAX_SLOW_WAITS);
    }
}
