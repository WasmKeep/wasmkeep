//! How many requests, calls, upgrades and alarms may wait for a slow read of
//! an ownership record. That read routes them before the ingress limits and
//! before any mailbox, so nothing else counts them, and each holds its
//! connection, its head and, for a call from another node, its body. The
//! places bound how many wait, not the memory they hold.

use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::{Semaphore, SemaphorePermit};

use super::*;

/// Most waits past [`ADMISSION_WAIT`] at once in the process, for all its
/// apps: whoever comes first has them, no app a share of its own.
const MAX_SLOW_ROUTES: usize = 512;

/// Most of them for one actor, so that the callers of one do not take the
/// places of all the others'.
const MAX_SLOW_ROUTES_PER_ACTOR: usize = 64;

static SLOW_ROUTES: Semaphore = Semaphore::const_new(MAX_SLOW_ROUTES);

/// The waits past [`ADMISSION_WAIT`] of one app.
pub(super) struct SlowRoutes {
    actors: Mutex<HashMap<ActorAddress, usize>>,
    process: &'static Semaphore,
}

impl Default for SlowRoutes {
    fn default() -> Self {
        Self::within(&SLOW_ROUTES)
    }
}

impl SlowRoutes {
    fn within(process: &'static Semaphore) -> Self {
        Self {
            actors: Mutex::default(),
            process,
        }
    }

    /// The answer of `read`, which routes something for `address`; `None` if
    /// it is itself `None`, or takes more than [`ADMISSION_WAIT`] while no
    /// place is left to wait for it longer. The read is then dropped, as
    /// every one was at that moment before there were places.
    pub(super) async fn wait<T>(
        &self,
        address: &ActorAddress,
        read: impl Future<Output = Option<T>>,
    ) -> Option<T> {
        let mut read = std::pin::pin!(read);
        if let Ok(answer) = tokio::time::timeout(ADMISSION_WAIT, &mut read).await {
            return answer;
        }
        let Some(_place) = self.place(address) else {
            crate::metrics::inc(&crate::metrics::METRICS.slow_routes_cut);
            return None;
        };
        read.await
    }

    fn actors(&self) -> MutexGuard<'_, HashMap<ActorAddress, usize>> {
        self.actors.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn place(&self, address: &ActorAddress) -> Option<Place<'_>> {
        let mut actors = self.actors();
        let waiting = actors.get(address).copied().unwrap_or(0);
        if waiting >= MAX_SLOW_ROUTES_PER_ACTOR {
            return None;
        }
        let permit = self.process.try_acquire().ok()?;
        actors.insert(address.clone(), waiting + 1);
        Some(Place {
            routes: self,
            address: address.clone(),
            _permit: permit,
        })
    }
}

/// One place, given back when dropped.
struct Place<'a> {
    routes: &'a SlowRoutes,
    address: ActorAddress,
    _permit: SemaphorePermit<'static>,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut actors = self.routes.actors();
        match actors.get_mut(&self.address) {
            Some(waiting) if *waiting > 1 => *waiting -= 1,
            _ => {
                actors.remove(&self.address);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Within a slow read's first quarter of a second, and just after it.
    const BEFORE: Duration = Duration::from_millis(200);
    const AFTER: Duration = Duration::from_millis(100);

    fn actor(n: usize) -> ActorAddress {
        ActorAddress::new("default", "t", format!("x{n}")).unwrap()
    }

    fn places(n: usize) -> &'static Semaphore {
        Box::leak(Box::new(Semaphore::new(n)))
    }

    /// A read of a stalled bucket, counted in `open` until it ends.
    async fn stalled(open: Arc<AtomicUsize>) -> Option<()> {
        struct Open(Arc<AtomicUsize>);
        impl Drop for Open {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        open.fetch_add(1, Ordering::SeqCst);
        let _open = Open(open);
        tokio::time::sleep(Duration::from_secs(3)).await;
        Some(())
    }

    /// `waits` for each of `names`, all at once, of two apps' in turn: how
    /// many got the answer, with the most reads left open past 250 ms.
    async fn at_once(process: &'static Semaphore, names: usize, waits: usize) -> (usize, usize) {
        let apps = [(); 2].map(|()| Arc::new(SlowRoutes::within(process)));
        let open = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..names * waits)
            .map(|i| {
                let (routes, open) = (Arc::clone(&apps[i % names % 2]), Arc::clone(&open));
                tokio::spawn(async move { routes.wait(&actor(i % names), stalled(open)).await })
            })
            .collect();
        tokio::time::sleep(BEFORE).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            names * waits,
            "none is cut yet"
        );
        tokio::time::sleep(AFTER).await;
        let left = open.load(Ordering::SeqCst);
        let mut answered = 0;
        for task in tasks {
            answered += usize::from(task.await.unwrap().is_some());
        }
        for app in apps {
            assert!(app.actors().is_empty());
        }
        (answered, left)
    }

    /// A stalled bucket and a thousand names, of two apps: past a quarter of
    /// a second no more reads stay open than there are places, and each is
    /// given back.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_bucket_holds_no_more_than_the_places_there_are() {
        let process = places(MAX_SLOW_ROUTES);
        let cut = || {
            crate::metrics::METRICS
                .slow_routes_cut
                .load(Ordering::Relaxed)
        };
        let before = cut();
        assert_eq!(
            at_once(process, 1_000, 1).await,
            (MAX_SLOW_ROUTES, MAX_SLOW_ROUTES)
        );
        assert_eq!(process.available_permits(), MAX_SLOW_ROUTES);
        assert!(cut() - before >= 1_000 - MAX_SLOW_ROUTES as u64);
    }

    /// The callers of one actor leave the others their places.
    #[tokio::test(start_paused = true)]
    async fn one_actor_takes_a_part_of_the_places_only() {
        let process = places(MAX_SLOW_ROUTES);
        let routes = SlowRoutes::within(process);
        let one = at_once(process, 1, 600);
        let other = async {
            tokio::time::sleep(BEFORE).await;
            routes.wait(&actor(7), stalled(Arc::default())).await
        };
        let ((answered, left), other) = tokio::join!(one, other);
        assert_eq!(
            (answered, left),
            (MAX_SLOW_ROUTES_PER_ACTOR, MAX_SLOW_ROUTES_PER_ACTOR)
        );
        assert_eq!(other, Some(()), "another actor's wait was cut");
    }

    /// A caller that leaves gives its place back at once.
    #[tokio::test(start_paused = true)]
    async fn a_caller_that_leaves_gives_its_place_back() {
        let routes = SlowRoutes::within(places(1));
        let ask = |n| {
            let address = actor(n);
            let routes = &routes;
            async move { routes.wait(&address, stalled(Arc::default())).await }
        };
        assert!(
            tokio::time::timeout(BEFORE + AFTER, ask(1)).await.is_err(),
            "it waits in the only place"
        );
        assert!(routes.actors().is_empty());
        assert_eq!(ask(2).await, Some(()));
    }
}
