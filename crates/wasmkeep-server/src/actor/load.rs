//! This node's load, published with its heartbeat (payload line 10 of the
//! node lease, `load actors=<n> sockets=<n> events_per_min=<n|->
//! front_per_min=<n|-> actor_room=<n> socket_room=<n>`) for `wasmkeep
//! cluster status` and for placement at wake-up (ADR 0041): other nodes
//! read the rooms to choose where to send a wake-up, never to decide who
//! holds an actor. This node's own decisions read [`rooms`] from memory.

use std::collections::VecDeque;

use wasmkeep_cluster::membership::Load;

use super::*;

/// The shortest span events per minute are measured over.
pub(super) const RATE_WINDOW: Duration = Duration::from_secs(60);

/// How far apart the events totals the rate is measured from are kept.
pub(super) const RATE_SAMPLE_EVERY: Duration = Duration::from_secs(15);

/// Events per minute from a running total, measured from the newest kept
/// total at least [`RATE_WINDOW`] old: unknown until one is.
#[derive(Debug, Default)]
pub(super) struct EventRate {
    /// `(ms, total)`, oldest first, [`RATE_SAMPLE_EVERY`] apart or more.
    kept: VecDeque<(u64, u64)>,
}

impl EventRate {
    /// Notes `total` at `at_ms` (a monotonic clock) and returns events per
    /// minute since the base, or `None` while no kept total is old enough.
    pub(super) fn sample(&mut self, at_ms: u64, total: u64) -> Option<u64> {
        let window = millis(RATE_WINDOW);
        let every = millis(RATE_SAMPLE_EVERY);
        if self
            .kept
            .back()
            .is_none_or(|(last, _)| at_ms.saturating_sub(*last) >= every)
        {
            self.kept.push_back((at_ms, total));
        }
        // Drop every total older than the newest one old enough.
        while self
            .kept
            .get(1)
            .is_some_and(|(t, _)| at_ms.saturating_sub(*t) >= window)
        {
            self.kept.pop_front();
        }
        let (base_at, base_total) = *self.kept.front()?;
        let elapsed = at_ms.saturating_sub(base_at);
        if elapsed < window {
            return None;
        }
        let events = u128::from(total.saturating_sub(base_total));
        u64::try_from(events * 60_000 / u128::from(elapsed)).ok()
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// This node's load, read as each node lease write is built (payload
/// line 10): actors and sockets as of that write, so `cluster status` lags
/// what the node runs by at most one heartbeat period, and shows the drain
/// state of the same moment. No write of its own: it rides on the lease
/// writes. Events and front requests are the process's (every node it
/// runs), each measured as [`EventRate`] measures events.
pub(super) fn load_source(
    service: std::sync::Weak<ServiceInner>,
) -> wasmkeep_cluster::membership::LoadSource {
    let start = tokio::time::Instant::now();
    // Its own app's events (ADR 0038, section 9): a process serving
    // several apps publishes each app's rate under its own node id.
    let app = service.upgrade().map(|inner| Arc::clone(&inner.app_labels));
    let rate = std::sync::Mutex::new(EventRate::default());
    let front_rate = std::sync::Mutex::new(EventRate::default());
    Box::new(move || {
        let at = millis(start.elapsed());
        let events_per_min = rate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sample(
                at,
                app.as_deref()
                    .map_or(0, |a| crate::metrics::METRICS.events.total_in(a)),
            );
        let front_per_min = front_rate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sample(
                at,
                app.as_deref()
                    .map_or(0, |a| crate::metrics::METRICS.front_requests.total_in(a)),
            );
        // Gone (the service is stopping): nothing runs here any more, and
        // there is no room.
        let Some(inner) = service.upgrade() else {
            return Load {
                events_per_min,
                front_per_min,
                actor_room: Some(0),
                socket_room: Some(0),
                ..Load::default()
            };
        };
        let load = rooms(&inner);
        if let (Some(app), Some(actor_room), Some(socket_room)) =
            (app.as_deref(), load.actor_room, load.socket_room)
        {
            crate::metrics::placement_fill(
                app,
                wasmkeep_cluster::placement::fill(load.actors, actor_room),
                wasmkeep_cluster::placement::fill(load.sockets, socket_room),
            );
        }
        Load {
            events_per_min,
            front_per_min,
            // None with rebalancing off: nothing would ever bring the
            // count down, and `cluster status` would say `rebalancing`.
            misplaced: inner
                .cluster
                .as_ref()
                .filter(|c| c.rebalance_on())
                .and_then(|_| inner.rebalance.misplaced()),
            // ADR 0057, section 10: only with moves by load on.
            above: inner
                .cluster
                .as_ref()
                .filter(|c| c.load_moves_on())
                .map(|_| inner.rebalance.above()),
            ..load
        }
    })
}

/// This app's residents and sockets on this node now, with their rooms
/// (ADR 0041, section 2): read from memory, for the heartbeat and for
/// this node's own placement decisions. Rates are left unknown.
pub(super) fn rooms(inner: &ServiceInner) -> Load {
    let n = |v: usize| u64::try_from(v).unwrap_or(u64::MAX);
    let share = inner.mailboxes.resident_share();
    Load {
        // Counted as the room is (review item 8): residents with what is
        // still closing, so actors plus room is the app's capacity here.
        actors: n(share.residents),
        sockets: n(inner.sockets.len()),
        events_per_min: None,
        front_per_min: None,
        actor_room: Some(wasmkeep_cluster::placement::actor_room(
            n(share.residents),
            n(share.cap),
            n(share.floor),
            n(share.limit),
            n(share.process),
        )),
        socket_room: Some(inner.sockets.session_room()),
        misplaced: None,
        above: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000;

    #[test]
    fn the_rate_is_unknown_until_a_minute_of_totals_exists() {
        let mut r = EventRate::default();
        // A sample every heartbeat (3 s), 10 events a second.
        for t in (0..60).step_by(3) {
            assert_eq!(r.sample(t * S, t * 10), None, "at {t} s");
        }
        assert_eq!(r.sample(60 * S, 600), Some(600));
        assert_eq!(r.sample(63 * S, 630), Some(600));
        // The base moves on: never more than a window plus a sample apart.
        for t in (66..600).step_by(3) {
            assert_eq!(r.sample(t * S, t * 10), Some(600), "at {t} s");
            assert!(r.kept.len() <= 6, "{:?}", r.kept);
            let base = r.kept.front().unwrap().0;
            assert!((60 * S..75 * S).contains(&(t * S - base)), "at {t} s");
        }
    }

    #[test]
    fn an_idle_node_says_zero_and_a_burst_shows_over_the_window() {
        let mut r = EventRate::default();
        for t in (0..=60).step_by(15) {
            r.sample(t * S, 42);
        }
        assert_eq!(r.sample(61 * S, 42), Some(0));
        // 120 events in a burst: 120 over the 61 s since the base.
        assert_eq!(r.sample(61 * S, 162), Some(118));
        // Measured over at least a minute: a minute on, gone again.
        for t in (75..=135).step_by(15) {
            r.sample(t * S, 162);
        }
        assert_eq!(r.sample(136 * S, 162), Some(0));
    }

    #[test]
    fn a_stalled_sampler_averages_over_the_gap() {
        let mut r = EventRate::default();
        assert_eq!(r.sample(0, 0), None);
        // Nothing sampled for ten minutes, 6000 events meanwhile.
        assert_eq!(r.sample(600 * S, 6_000), Some(600));
        // A counter that went back (never, but not a panic) reads as none.
        assert_eq!(r.sample(601 * S, 0), Some(0));
    }
}
