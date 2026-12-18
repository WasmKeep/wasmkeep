//! A binding's circuit breaker: after [`TRIP_AFTER`] failures in a row to
//! reach its server, a binding answers `unavailable("breaker open")` at once,
//! without dialling or sending, for a pause; then one call goes through
//! (half-open), and its answer closes the breaker or opens it again for
//! twice the pause, from [`FIRST_PAUSE`] up to [`MAX_PAUSE`].
//!
//! What counts as a failure is narrow: a connect that failed (no host
//! answered, or none in its own connect timeout), a call sent whose
//! server sent back nothing for at least [`SILENCE`] before the call's
//! own timeout ended it (not the event's deadline, nor a transaction's).
//! A sentinel binding's sentinels naming no primary does not count: that
//! answer also stands for sentinels the node refused. A
//! server that answered anything (an error, a refused login, a refused
//! TLS handshake), a refusal by the node (the connection allowlist, a
//! statement refused, a cap, the pool or the node busy) and a call cut
//! after a byte left (`unknown-outcome`) count neither way, except that
//! any answer from the server closes the breaker and clears the count.
//!
//! The half-open probe is not held back by the pool's connect backoff
//! (100 ms doubling to 10 s after failed connects, #637) once per opening
//! of the breaker: the breaker lets one call through at a time already,
//! and its pause is the wait, so a server back up is tried when the pause
//! says. A probe whose connect fails without a verdict (a login, TLS or
//! the allowlist refused it) leaves the next probes to the backoff, so a
//! refused login is never retried at the app's call rate.
//!
//! The breaker belongs to its pool, and a pool to one URL and one manifest
//! line: a URL changed (a rotation), or the binding's line, builds a new
//! pool with a closed breaker.
//!
//! The breaker's answers are the binding's own: an actor that answers its
//! caller `503` for one carries `x-wasmkeep-node`, so the node it runs on
//! is never suspected for it (`peer_failed` in the actor's routing).

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// Failures in a row that open the breaker.
pub(crate) const TRIP_AFTER: u32 = 5;
/// The first pause once open; doubled at each failed probe.
pub(crate) const FIRST_PAUSE: Duration = Duration::from_secs(1);
/// The longest pause: a backend back up is tried within this. Short, so
/// that calls are not held back long after an outage ends (#667: at 30 s
/// a server down for 20 s was reached only 11 s after its return); one
/// probe every 5 s to a server still down costs it one connect.
pub(crate) const MAX_PAUSE: Duration = Duration::from_secs(5);
/// A call whose server sent nothing back for this long after it was sent,
/// then timed out, counts as a failure; one with a shorter timeout never
/// does, so a guest's own short timeouts cannot open the breaker.
pub(crate) const SILENCE: Duration = Duration::from_secs(1);

/// Where a breaker stands: the value of `wasmkeep_connect_breaker_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Calls go through.
    Closed,
    /// Calls answer `unavailable` at once.
    Open,
    /// The pause passed: one call goes through, the others answer
    /// `unavailable` until it ends.
    HalfOpen,
}

impl Phase {
    /// The gauge's value: 0 closed, 1 open, 2 half-open.
    pub(crate) fn value(self) -> i64 {
        match self {
            Self::Closed => 0,
            Self::Open => 1,
            Self::HalfOpen => 2,
        }
    }
}

/// What [`Breaker::admit`] lets a call do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admit {
    /// Go on.
    Call,
    /// Go on as the half-open probe numbered so: [`Breaker::release`]
    /// with it when the call ends without a verdict.
    Probe(u64),
    /// Answer `unavailable` at once.
    Refused,
}

/// What a verdict changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Change {
    /// It opened (again), for this pause.
    Tripped(Duration),
    /// It closed.
    Closed,
}

struct State {
    phase: Phase,
    /// Failures in a row while closed.
    failures: u32,
    /// Open until then.
    until: Instant,
    /// The last pause (zero before the first trip, and after a close).
    pause: Duration,
    /// A probe is out (half-open).
    probing: bool,
    /// The probe's number: a probe's release after the breaker moved on
    /// changes nothing.
    epoch: u64,
    /// Its pool was retired: nothing more is shown.
    retired: bool,
    /// Times it opened: a probe's connect skips the pool's backoff once
    /// per opening (#637).
    trips: u64,
}

/// One pool's breaker. `show` is told each new phase, under the
/// breaker's lock, so a retired pool never overwrites its successor's.
pub(crate) struct Breaker {
    state: Mutex<State>,
    show: Box<dyn Fn(Phase) + Send + Sync>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Breaker {
    pub(crate) fn new(show: Box<dyn Fn(Phase) + Send + Sync>) -> Self {
        Self {
            state: Mutex::new(State {
                phase: Phase::Closed,
                failures: 0,
                until: Instant::now(),
                pause: Duration::ZERO,
                probing: false,
                epoch: 0,
                retired: false,
                trips: 0,
            }),
            show,
        }
    }

    fn set(&self, state: &mut State, phase: Phase) {
        state.phase = phase;
        if !state.retired {
            (self.show)(phase);
        }
    }

    /// Shows the phase as it is (a new pool, once its predecessor retired).
    pub(crate) fn show(&self) {
        let state = lock(&self.state);
        if !state.retired {
            (self.show)(state.phase);
        }
    }

    /// The pool was retired: shown closed, then never again.
    pub(crate) fn retire(&self) {
        let mut state = lock(&self.state);
        if !state.retired {
            (self.show)(Phase::Closed);
        }
        state.retired = true;
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> Phase {
        lock(&self.state).phase
    }

    /// Whether a call starting `now` goes through.
    pub(crate) fn admit(&self, now: Instant) -> Admit {
        let mut state = lock(&self.state);
        match state.phase {
            Phase::Closed => Admit::Call,
            Phase::Open if now < state.until => Admit::Refused,
            Phase::HalfOpen if state.probing => Admit::Refused,
            Phase::Open | Phase::HalfOpen => {
                state.probing = true;
                state.epoch += 1;
                if state.phase == Phase::Open {
                    self.set(&mut state, Phase::HalfOpen);
                }
                Admit::Probe(state.epoch)
            }
        }
    }

    /// Times it opened so far.
    pub(crate) fn trips(&self) -> u64 {
        lock(&self.state).trips
    }

    /// The probe numbered `epoch` ended without a verdict (refused by the
    /// pool, cut by its deadline, dropped): the next call probes.
    pub(crate) fn release(&self, epoch: u64) {
        let mut state = lock(&self.state);
        if state.phase == Phase::HalfOpen && state.epoch == epoch {
            state.probing = false;
        }
    }

    /// The server did not answer, at `now`.
    pub(crate) fn failure(&self, now: Instant) -> Option<Change> {
        let mut state = lock(&self.state);
        match state.phase {
            Phase::Closed => {
                state.failures += 1;
                if state.failures < TRIP_AFTER {
                    return None;
                }
            }
            // A failure of a call or a connect started before the trip.
            Phase::Open => return None,
            Phase::HalfOpen => {}
        }
        let pause = if state.pause.is_zero() {
            FIRST_PAUSE
        } else {
            (state.pause * 2).min(MAX_PAUSE)
        };
        state.pause = pause;
        state.until = now + pause;
        state.failures = 0;
        state.probing = false;
        state.trips += 1;
        self.set(&mut state, Phase::Open);
        Some(Change::Tripped(pause))
    }

    /// The server answered: closed, the count and the pause cleared.
    pub(crate) fn success(&self) -> Option<Change> {
        let mut state = lock(&self.state);
        state.failures = 0;
        if state.phase == Phase::Closed {
            return None;
        }
        state.pause = Duration::ZERO;
        state.probing = false;
        self.set(&mut state, Phase::Closed);
        Some(Change::Closed)
    }
}

/// A connection's socket, counting the bytes its server sent: what tells
/// a call that timed out with nothing back from one whose answer was
/// still coming.
pub(crate) struct Heard<S> {
    inner: S,
    read: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl<S> Heard<S> {
    pub(crate) fn new(inner: S) -> (Self, std::sync::Arc<std::sync::atomic::AtomicU64>) {
        let read = std::sync::Arc::default();
        (
            Self {
                inner,
                read: std::sync::Arc::clone(&read),
            },
            read,
        )
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Heard<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        let n = buf.filled().len().saturating_sub(before);
        if n > 0 {
            self.read.fetch_add(
                u64::try_from(n).unwrap_or(u64::MAX),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        polled
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Heard<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn breaker() -> (Breaker, Arc<Mutex<Vec<Phase>>>) {
        let shown = Arc::new(Mutex::new(Vec::new()));
        let s = Arc::clone(&shown);
        (Breaker::new(Box::new(move |p| lock(&s).push(p))), shown)
    }

    fn trip(b: &Breaker, now: Instant) -> Option<Change> {
        let mut last = None;
        for _ in 0..TRIP_AFTER {
            last = b.failure(now);
        }
        last
    }

    #[test]
    fn it_opens_after_failures_in_a_row_and_a_success_clears_the_count() {
        let (b, shown) = breaker();
        let now = Instant::now();
        for _ in 0..TRIP_AFTER - 1 {
            assert_eq!(b.failure(now), None);
        }
        // One answer in between: the count starts again.
        assert_eq!(b.success(), None);
        for _ in 0..TRIP_AFTER - 1 {
            assert_eq!(b.failure(now), None);
        }
        assert_eq!(b.admit(now), Admit::Call);
        assert_eq!(b.failure(now), Some(Change::Tripped(FIRST_PAUSE)));
        assert_eq!(b.phase(), Phase::Open);
        assert_eq!(b.admit(now), Admit::Refused);
        assert_eq!(b.admit(now + FIRST_PAUSE / 2), Admit::Refused);
        assert_eq!(*lock(&shown), vec![Phase::Open]);
    }

    #[test]
    fn one_probe_after_the_pause_and_its_failure_doubles_the_pause_up_to_the_cap() {
        let (b, _) = breaker();
        let mut now = Instant::now();
        assert_eq!(trip(&b, now), Some(Change::Tripped(FIRST_PAUSE)));
        let mut pause = FIRST_PAUSE;
        let mut pauses = Vec::new();
        for _ in 0..8 {
            now += pause;
            let Admit::Probe(_) = b.admit(now) else {
                panic!("a probe after the pause")
            };
            assert_eq!(b.phase(), Phase::HalfOpen);
            // One probe at a time.
            assert_eq!(b.admit(now), Admit::Refused);
            let Some(Change::Tripped(next)) = b.failure(now) else {
                panic!("a failed probe opens it again")
            };
            pauses.push(next.as_secs());
            pause = next;
        }
        assert_eq!(pauses, vec![2, 4, 5, 5, 5, 5, 5, 5]);
    }

    /// #667: steady calls (one every 50 ms) through an outage of `down`,
    /// each one the breaker lets through failing; then the server is back.
    /// How long the first call that reaches it waits after its return.
    fn wait_after(down: Duration) -> Duration {
        let (b, _) = breaker();
        let start = Instant::now();
        let back = start + down;
        let step = Duration::from_millis(50);
        let mut now = start;
        loop {
            match b.admit(now) {
                Admit::Refused => {}
                Admit::Call | Admit::Probe(_) if now >= back => {
                    b.success();
                    return now - back;
                }
                Admit::Call | Admit::Probe(_) => {
                    b.failure(now);
                }
            }
            now += step;
        }
    }

    /// #667: whatever the outage lasted, a server back up is reached
    /// within [`MAX_PAUSE`] of its return, and that is at most 5 s: the
    /// pause never grows to hold calls back for long after the outage.
    #[test]
    fn a_server_back_up_is_reached_within_the_longest_pause() {
        // The outage of the report: about 20 s down.
        let reported = wait_after(Duration::from_secs(20));
        assert!(reported <= Duration::from_secs(5), "{reported:?}");
        let mut worst = Duration::ZERO;
        for tenths in 1..=1_200 {
            worst = worst.max(wait_after(Duration::from_millis(100 * tenths)));
        }
        assert!(worst <= Duration::from_secs(5), "{worst:?}");
        assert!(worst <= MAX_PAUSE, "{worst:?}");
    }

    #[test]
    fn a_probe_that_answers_closes_it_and_the_next_trip_starts_at_the_first_pause() {
        let (b, shown) = breaker();
        let now = Instant::now();
        trip(&b, now);
        let Admit::Probe(_) = b.admit(now + FIRST_PAUSE) else {
            panic!("a probe")
        };
        b.failure(now + FIRST_PAUSE);
        let later = now + FIRST_PAUSE * 3;
        assert!(matches!(b.admit(later), Admit::Probe(_)));
        assert_eq!(b.success(), Some(Change::Closed));
        assert_eq!(b.phase(), Phase::Closed);
        assert_eq!(b.admit(later), Admit::Call);
        assert_eq!(trip(&b, later), Some(Change::Tripped(FIRST_PAUSE)));
        assert_eq!(
            *lock(&shown),
            vec![
                Phase::Open,
                Phase::HalfOpen,
                Phase::Open,
                Phase::HalfOpen,
                Phase::Closed,
                Phase::Open
            ]
        );
    }

    #[test]
    fn a_probe_without_a_verdict_lets_the_next_call_probe() {
        let (b, _) = breaker();
        let now = Instant::now() + FIRST_PAUSE;
        trip(&b, now - FIRST_PAUSE);
        let Admit::Probe(first) = b.admit(now) else {
            panic!("a probe")
        };
        assert_eq!(b.admit(now), Admit::Refused);
        b.release(first);
        let Admit::Probe(second) = b.admit(now) else {
            panic!("the next call probes")
        };
        // The first probe's late release changes nothing.
        b.release(first);
        assert_eq!(b.admit(now), Admit::Refused);
        b.release(second);
        assert!(matches!(b.admit(now), Admit::Probe(_)));
    }

    #[test]
    fn failures_from_before_the_trip_do_not_lengthen_the_pause() {
        let (b, _) = breaker();
        let now = Instant::now();
        trip(&b, now);
        for _ in 0..10 {
            assert_eq!(b.failure(now), None);
        }
        assert!(matches!(b.admit(now + FIRST_PAUSE), Admit::Probe(_)));
    }

    #[test]
    fn any_answer_closes_it_even_while_open() {
        let (b, _) = breaker();
        let now = Instant::now();
        trip(&b, now);
        assert_eq!(b.success(), Some(Change::Closed));
        assert_eq!(b.admit(now), Admit::Call);
    }

    #[test]
    fn a_retired_breaker_shows_closed_once_and_then_nothing() {
        let (b, shown) = breaker();
        let now = Instant::now();
        trip(&b, now);
        b.retire();
        trip(&b, now + MAX_PAUSE);
        b.success();
        b.show();
        assert_eq!(*lock(&shown), vec![Phase::Open, Phase::Closed]);
    }
}
