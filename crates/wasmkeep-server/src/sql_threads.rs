//! How many of the node's threads actors' SQL may hold at once.
//!
//! SQL runs on the blocking pool, where the host also opens, captures,
//! restores and removes databases. Without a limit, one app's statements
//! can hold every thread of it, and everything else on the node waits for
//! one of them to end. A call past the app's share waits here, not on a
//! thread, first come, first served; the host's own work never does.
//!
//! This bounds threads. The processor is shared by
//! [`wasmkeep_storage::LongTurns`]: a statement that waits for a turn there
//! holds its thread meanwhile. So calls that are likely to be long have half
//! of the share at most ([`wasmkeep_storage::ActorDb::likely_long`]), and
//! the others do not wait behind them.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

/// Threads for actors' SQL, of the 512 of Tokio's blocking pool (its
/// default, which the serving runtime keeps): the others are the host's.
const NODE: usize = 384;
/// The least one app gets, however many the node serves. Past
/// `NODE / LEAST` apps, busy ones may have to wait for each other.
const LEAST: usize = 16;

/// One pool, one budget: whatever app a call is for.
static THREADS: Semaphore = Semaphore::const_new(NODE);

/// What each of `apps` apps gets.
fn share(apps: usize) -> usize {
    (NODE / apps.max(1)).max(LEAST)
}

/// One app's share of the node's SQL threads. Clones share it. One pointer:
/// it is in every actor's state.
#[derive(Debug, Clone)]
pub(crate) struct SqlThreads(Arc<Share>);

#[derive(Debug)]
struct Share {
    all: Arc<Semaphore>,
    /// Those that calls which are likely long may hold.
    long: Arc<Semaphore>,
    node: &'static Semaphore,
}

impl Default for SqlThreads {
    /// Of a node that serves one app.
    fn default() -> Self {
        Self::one_of(1)
    }
}

/// The right to one thread, given back when dropped.
#[derive(Debug)]
pub(crate) struct SqlThread {
    _long: Option<OwnedSemaphorePermit>,
    _app: Option<OwnedSemaphorePermit>,
    _node: Option<SemaphorePermit<'static>>,
}

impl SqlThreads {
    /// The share of one of the `apps` apps that a process serves: divided
    /// evenly, so that no app waits for another's statements.
    pub(crate) fn one_of(apps: usize) -> Self {
        Self::of(share(apps))
    }

    /// `threads` of them, two at least.
    pub(crate) fn of(threads: usize) -> Self {
        Self::on(&THREADS, threads)
    }

    fn on(node: &'static Semaphore, threads: usize) -> Self {
        let threads = threads.max(2);
        Self(Arc::new(Share {
            all: Arc::new(Semaphore::new(threads)),
            long: Arc::new(Semaphore::new(threads / 2)),
            node,
        }))
    }

    /// Waits for a thread: behind the app's own calls, then, on a node with
    /// very many apps, behind at most a share of each other's.
    ///
    /// Always in this order, and a turn only once there is a thread: a call
    /// that has one of them never waits for a call that waits for it.
    pub(crate) async fn thread(&self, likely_long: bool) -> SqlThread {
        // An error is for a closed semaphore, and none is ever closed.
        let long = if likely_long {
            Arc::clone(&self.0.long).acquire_owned().await.ok()
        } else {
            None
        };
        let app = Arc::clone(&self.0.all).acquire_owned().await.ok();
        SqlThread {
            _long: long,
            _app: app,
            _node: self.0.node.acquire().await.ok(),
        }
    }

    /// Whether every thread of the share is held, for a test.
    #[cfg(test)]
    pub(crate) fn none_left(&self) -> bool {
        self.0.all.available_permits() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    /// The apps of a node of their own, which other tests do not use.
    fn on_a_node() -> impl Fn(usize) -> SqlThreads {
        let node: &'static Semaphore = Box::leak(Box::new(Semaphore::new(NODE)));
        move |apps| SqlThreads::on(node, share(apps))
    }

    #[test]
    fn every_app_draws_on_the_same_threads() {
        let (one, two) = (SqlThreads::one_of(2), SqlThreads::default());
        assert!(std::ptr::eq(one.0.node, &THREADS));
        assert!(std::ptr::eq(two.0.node, &THREADS));
    }

    fn all_of(app: &SqlThreads, likely_long: bool) -> Vec<SqlThread> {
        // Tokio has a task yield after so many permits, though more are free.
        let thread = || tokio::task::unconstrained(app.thread(likely_long)).now_or_never();
        std::iter::from_fn(thread).collect()
    }

    /// However many apps are busy, up to a node's worth, another has its
    /// share; and some of the pool is left for the host.
    #[test]
    fn a_busy_app_leaves_the_others_their_share() {
        const { assert!(NODE <= 512 - 128) };
        for apps in [1, 2, 3, 10, NODE / LEAST] {
            let one_of = on_a_node();
            let held: Vec<_> = (1..apps)
                .flat_map(|_| all_of(&one_of(apps), false))
                .collect();
            let mine = all_of(&one_of(apps), false);
            assert_eq!(mine.len(), NODE / apps, "{apps} apps");
            assert!(held.len() + mine.len() <= NODE);
        }
    }

    /// With more apps than the node has shares for, they have the node's
    /// threads between them and not one more. An app that is cut as it waits
    /// for one gives its own share's back.
    #[tokio::test]
    async fn more_apps_than_shares_wait_for_each_other() {
        let apps = NODE / LEAST + 6;
        let one_of = on_a_node();
        let mut held: Vec<_> = (0..apps)
            .flat_map(|_| all_of(&one_of(apps), false))
            .collect();
        assert_eq!(held.len(), NODE);
        let late = one_of(apps);
        let mut waits = Box::pin(late.thread(false));
        assert!((&mut waits).now_or_never().is_none(), "at the node's");
        assert_eq!(late.0.all.available_permits(), LEAST - 1);
        drop(waits);
        assert_eq!(late.0.all.available_permits(), LEAST);
        let waits = late.thread(false);
        held.pop();
        let limit = std::time::Duration::from_secs(5);
        tokio::time::timeout(limit, waits).await.unwrap();
    }

    /// Calls that are likely long leave half of the share, and give back
    /// what they took of it, cut or ended.
    #[test]
    fn long_calls_leave_threads_for_short_ones() {
        let app = SqlThreads::of(8);
        let long = all_of(&app, true);
        assert_eq!(long.len(), 4);
        let short = all_of(&app, false);
        assert_eq!(short.len(), 4);
        assert!(app.none_left());
        drop(long);
        assert_eq!(all_of(&app, true).len(), 4);
        // Cut at the share, with the right to be long: given back too.
        drop(short);
        let all = all_of(&app, false);
        assert_eq!(all.len(), 8);
        assert!(app.thread(true).now_or_never().is_none());
        drop(all);
        assert_eq!(all_of(&app, true).len(), 4);
        assert_eq!(all_of(&app, false).len(), 8);
    }
}
