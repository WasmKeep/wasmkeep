//! Long guest statements of one app take turns on a few threads.
//!
//! SQL runs in the host, each statement on a thread of its own. Hundreds of
//! long ones at once share the processor evenly with everything else on the
//! node, so another app's short event waits behind all of them. Here, an
//! event whose SQL has used [`LONG_AFTER`] of CPU needs a turn for any more
//! of it. An app has a few, which its long events take one after the other,
//! each for [`SLICE`]: the same work on the same processor, on fewer
//! threads.
//!
//! Every other turn goes to the event whose SQL began first. With equal
//! turns alone, more work than the processor can do would bring all of it to
//! its deadline together, and none to its end.
//!
//! The turn is the event's, not the statement's: an event of a thousand
//! short statements does not wait a thousand times. Between two of them,
//! once its slice is over, another takes the turn.
//!
//! What a turn cannot do: a statement is looked at where its limits are
//! (every so many steps, and in the host's string functions), so one that
//! does not get there keeps its turn past its slice, as when it reads a slow
//! disk. The host's own statements never wait.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// The SQL CPU of an event before it needs a turn. Few events use it: a
/// statement by a key takes some 10 µs.
pub(crate) const LONG_AFTER: Duration = Duration::from_millis(5);
/// How long an event keeps its turn while others wait for one.
const SLICE: Duration = Duration::from_millis(20);
/// How often a waiting event looks whether it was cut, and whether a turn is
/// left unused.
const LOOK_EVERY: Duration = Duration::from_millis(50);

/// The turns of one app. Clones share them; two are equal if they do.
#[derive(Debug, Clone)]
pub struct LongTurns(Arc<Mutex<Line>>);

#[derive(Debug)]
struct Line {
    /// How many events may have a turn at once.
    at_once: usize,
    holders: Vec<Holder>,
    /// The one that waited longest is first.
    waiting: VecDeque<Arc<Waiter>>,
    /// Given to the last [`Turn`].
    last_id: u64,
    /// Whether the last turn for which there was a choice went to the event
    /// that began first.
    to_the_first: bool,
}

#[derive(Debug)]
struct Holder {
    id: u64,
    until: Instant,
    /// Between two statements.
    idle: bool,
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    began: u64,
    thread: std::thread::Thread,
    given: AtomicBool,
}

impl Line {
    /// How long an event that waits sleeps, unless it is woken. The one in
    /// front finds a turn left unused as soon as its slice is over: an event
    /// may keep one while it waits for something else than SQL.
    fn until_a_look(&self, id: u64) -> Duration {
        if self.waiting.front().is_none_or(|w| w.id != id) {
            return LOOK_EVERY;
        }
        let now = Instant::now();
        let slices = self.holders.iter().map(|h| h.until);
        let left = slices.filter_map(|until| until.checked_duration_since(now));
        let left = left.filter(|left| !left.is_zero()).min();
        left.map_or(LOOK_EVERY, |left| left.min(LOOK_EVERY))
    }

    /// Gives the turns that are free, or left unused past their slice, to
    /// those who wait.
    fn settle(&mut self, now: Instant) {
        while !self.waiting.is_empty() {
            if self.holders.len() >= self.at_once {
                let unused = |h: &Holder| h.idle && h.until <= now;
                let Some(unused) = self.holders.iter().position(unused) else {
                    return;
                };
                self.holders.swap_remove(unused);
            }
            // A choice only if there are two to choose from.
            let choice = self.waiting.len() > 1;
            self.to_the_first ^= choice;
            let place = if choice && self.to_the_first {
                let waiting = self.waiting.iter().enumerate();
                waiting.min_by_key(|(_, w)| w.began).map_or(0, |(i, _)| i)
            } else {
                0
            };
            let Some(next) = self.waiting.remove(place) else {
                return;
            };
            self.holders.push(Holder {
                id: next.id,
                until: now + SLICE,
                idle: false,
            });
            next.given.store(true, Ordering::Release);
            next.thread.unpark();
        }
    }
}

/// An event's turn, or its place among those who wait for one: dropped, it
/// leaves either, and what it had goes to the next.
#[derive(Debug)]
pub(crate) struct Turn {
    turns: LongTurns,
    id: u64,
    until: Instant,
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut line = self.turns.line();
        line.waiting.retain(|w| w.id != self.id);
        line.holders.retain(|h| h.id != self.id);
        line.settle(Instant::now());
    }
}

impl Default for LongTurns {
    /// Two for each processor: with fewer, the processor idles while a
    /// statement reads the disk; with more, other apps wait longer.
    fn default() -> Self {
        Self::new(std::thread::available_parallelism().map_or(1, usize::from) * 2)
    }
}

impl PartialEq for LongTurns {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for LongTurns {}

impl LongTurns {
    /// `at_once` turns, one at least.
    #[must_use]
    pub fn new(at_once: usize) -> Self {
        Self(Arc::new(Mutex::new(Line {
            at_once: at_once.max(1),
            holders: Vec::new(),
            waiting: VecDeque::new(),
            last_id: 0,
            to_the_first: false,
        })))
    }

    /// Takes a turn as a long event does, for a test in which others find
    /// none: it is in a statement until it is dropped.
    #[cfg(any(test, feature = "fault-injection"))]
    #[must_use]
    pub fn hold(&self) -> impl Drop + Send + use<> {
        let mut held = None;
        self.take(&mut held, 0, || false);
        held.unwrap_or_else(|| unreachable!("nothing stopped it"))
    }

    /// How many events wait, for a test.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn waiting(&self) -> usize {
        self.line().waiting.len()
    }

    fn line(&self) -> MutexGuard<'_, Line> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a running statement goes on without [`Self::take`].
    pub(crate) fn has(held: Option<&Turn>) -> bool {
        held.is_some_and(|turn| Instant::now() < turn.until)
    }

    /// Has an event whose SQL began at `began` go on with a turn: the one it
    /// has, or one it waits for on this thread. False, and none, once `stop`
    /// says so, which is asked again when the turn is there: the event may
    /// have been cut in between.
    pub(crate) fn take(
        &self,
        held: &mut Option<Turn>,
        began: u64,
        stop: impl Fn() -> bool,
    ) -> bool {
        let waiter = {
            let now = Instant::now();
            let mut line = self.line();
            let turn = held.get_or_insert_with(|| {
                line.last_id += 1;
                Turn {
                    turns: self.clone(),
                    id: line.last_id,
                    until: now,
                }
            });
            // Another may have taken it since the last statement.
            if let Some(i) = line.holders.iter().position(|h| h.id == turn.id) {
                let mine = &mut line.holders[i];
                if now < mine.until {
                    mine.idle = false;
                    None
                } else {
                    // To the end of the line, and back at once if no other
                    // waits.
                    line.holders.swap_remove(i);
                    Some(line)
                }
            } else {
                Some(line)
            }
            .map(|mut line| {
                let waiter = Arc::new(Waiter {
                    id: turn.id,
                    began,
                    thread: std::thread::current(),
                    given: AtomicBool::new(false),
                });
                line.waiting.push_back(Arc::clone(&waiter));
                line.settle(now);
                waiter
            })
        };
        if let Some(waiter) = waiter {
            while !waiter.given.load(Ordering::Acquire) {
                if stop() {
                    *held = None;
                    return false;
                }
                // Not in one expression: the line would be locked meanwhile.
                let look = self.line().until_a_look(waiter.id);
                std::thread::park_timeout(look);
                if !waiter.given.load(Ordering::Acquire) {
                    self.line().settle(Instant::now());
                }
            }
            if let Some(turn) = held {
                turn.until = Instant::now() + SLICE;
            }
        }
        if stop() {
            *held = None;
            return false;
        }
        true
    }

    /// A statement of the event ended.
    pub(crate) fn pause(&self, held: Option<&Turn>) {
        let Some(turn) = held else { return };
        let mut line = self.line();
        if let Some(mine) = line.holders.iter_mut().find(|h| h.id == turn.id) {
            mine.idle = true;
            line.settle(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Waits until `n` events wait for a turn.
    fn waiting(turns: &LongTurns, n: usize) {
        let started = Instant::now();
        while turns.waiting() != n {
            assert!(started.elapsed() < Duration::from_secs(10), "not {n}");
            std::thread::yield_now();
        }
    }

    fn turn(turns: &LongTurns) -> Option<Turn> {
        let mut held = None;
        assert!(turns.take(&mut held, 0, || false));
        held
    }

    /// Has the slice of `held` be over, or last another hour.
    fn slice(turns: &LongTurns, held: &mut Option<Turn>, over: bool) {
        let more = Duration::from_secs(if over { 0 } else { 3600 });
        let turn = held.as_mut().unwrap();
        turn.until = Instant::now() + more;
        let mut line = turns.line();
        let mine = line.holders.iter_mut().find(|h| h.id == turn.id);
        mine.unwrap().until = turn.until;
    }

    fn held(turns: &LongTurns) -> usize {
        turns.line().holders.len()
    }

    #[test]
    fn an_app_has_two_turns_for_each_processor() {
        let processors = std::thread::available_parallelism().unwrap().get();
        assert_eq!(LongTurns::default().line().at_once, processors * 2);
    }

    /// Every other turn is for the event that began first, the others for
    /// the one that waited longest.
    #[test]
    fn the_first_begun_and_the_longest_waiting_alternate() {
        let turns = LongTurns::new(1);
        let first = turn(&turns);
        let order = Mutex::new(Vec::new());
        std::thread::scope(|s| {
            for (n, began) in [30, 40, 10, 20].into_iter().enumerate() {
                let (turns, order) = (&turns, &order);
                s.spawn(move || {
                    let mut held = None;
                    assert!(turns.take(&mut held, began, || false));
                    order.lock().unwrap().push(began);
                });
                waiting(turns, n + 1);
            }
            drop(first);
        });
        assert_eq!(*order.lock().unwrap(), [10, 30, 20, 40]);
        assert_eq!(held(&turns), 0);
    }

    /// The next one is woken: it does not wait for its next look.
    #[test]
    fn a_turn_that_is_given_wakes_its_event() {
        let turns = LongTurns::new(1);
        let first = turn(&turns);
        std::thread::scope(|s| {
            for n in 0..60 {
                s.spawn(|| drop(turn(&turns)));
                waiting(&turns, n + 1);
            }
            let started = Instant::now();
            drop(first);
            waiting(&turns, 0);
            // By looks alone: half of one each, a second and a half.
            assert!(started.elapsed() < LOOK_EVERY * 10);
        });
    }

    /// An event keeps its turn while its slice lasts, or no other waits. Past
    /// it, it is one of those who wait, with the age that it had.
    #[test]
    fn a_turn_is_shared_only_past_its_slice() {
        let turns = LongTurns::new(1);
        let mut mine = turn(&turns);
        let id = mine.as_ref().unwrap().id;
        slice(&turns, &mut mine, true);
        assert!(!LongTurns::has(mine.as_ref()));
        assert!(turns.take(&mut mine, 0, || false), "no other waits");
        assert!(LongTurns::has(mine.as_ref()), "a slice more");
        slice(&turns, &mut mine, false);
        let ran = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut held = None;
                assert!(turns.take(&mut held, 1, || false));
                ran.store(true, Ordering::Relaxed);
            });
            waiting(&turns, 1);
            assert!(turns.take(&mut mine, 0, || false));
            assert_eq!(turns.waiting(), 1, "its slice is not over");
            slice(&turns, &mut mine, true);
            assert!(turns.take(&mut mine, 0, || false));
            assert_eq!(turns.waiting(), 1, "it began first");
            slice(&turns, &mut mine, true);
            assert!(turns.take(&mut mine, 0, || false));
            assert!(ran.load(Ordering::Relaxed), "the other waited longest");
        });
        assert_eq!(mine.as_ref().unwrap().id, id);
        assert_eq!(held(&turns), 1);
    }

    /// Between two statements, a turn whose slice is over is another's; the
    /// event then waits for a new one.
    #[test]
    fn a_turn_left_unused_is_taken() {
        let turns = LongTurns::new(1);
        let mut mine = turn(&turns);
        slice(&turns, &mut mine, false);
        turns.pause(mine.as_ref());
        std::thread::scope(|s| {
            let other = s.spawn(|| turn(&turns));
            waiting(&turns, 1);
            slice(&turns, &mut mine, true);
            let other = other.join().unwrap();
            assert_eq!(held(&turns), 1);
            // The old one, used or dropped, takes nothing from the other.
            let looks = std::cell::Cell::new(0);
            assert!(!turns.take(&mut mine, 0, || looks.replace(1) == 1));
            assert_eq!((held(&turns), turns.waiting()), (1, 0));
            drop(other);
        });
        assert_eq!(held(&turns), 0);
        // In a statement, the next one too, it is nobody else's, slice or
        // not.
        let mut mine = turn(&turns);
        slice(&turns, &mut mine, false);
        turns.pause(mine.as_ref());
        assert!(turns.take(&mut mine, 0, || false));
        slice(&turns, &mut mine, true);
        assert!(!turns.take(&mut None, 0, || turns.waiting() == 1));
        assert_eq!(held(&turns), 1);
    }

    /// The one in front looks again as soon as a slice ends; the others, and
    /// all of them if a turn is in use past its slice, only now and then.
    #[test]
    fn the_first_in_line_looks_as_a_slice_ends() {
        let turns = LongTurns::new(1);
        let mut mine = turn(&turns);
        let cut = AtomicBool::new(false);
        std::thread::scope(|s| {
            for n in 0..2 {
                s.spawn(|| turns.take(&mut None, 0, || cut.load(Ordering::Relaxed)));
                waiting(&turns, n + 1);
            }
            let soon = Instant::now() + LOOK_EVERY / 2;
            let ids: Vec<_> = turns.line().waiting.iter().map(|w| w.id).collect();
            turns.line().holders[0].until = soon;
            assert!(turns.line().until_a_look(ids[0]) <= LOOK_EVERY / 2);
            assert_eq!(turns.line().until_a_look(ids[1]), LOOK_EVERY);
            slice(&turns, &mut mine, true);
            assert_eq!(turns.line().until_a_look(ids[0]), LOOK_EVERY);
            cut.store(true, Ordering::Relaxed);
        });
        assert_eq!((held(&turns), turns.waiting()), (1, 0));
    }

    /// Cut though a turn is free, while none is, or as it is given: the
    /// event goes on with none, and the turn is the next one's.
    #[test]
    fn an_event_that_was_cut_gets_no_turn() {
        let turns = LongTurns::new(1);
        assert!(!turns.take(&mut None, 0, || true), "one is free");
        assert_eq!(held(&turns), 0);
        let mine = turn(&turns);
        assert!(!turns.take(&mut None, 0, || true), "none is free");
        assert_eq!((held(&turns), turns.waiting()), (1, 0));
        // Given after its last look as it waited, then cut: it looks again.
        let (mine, looks) = (std::cell::Cell::new(mine), std::cell::Cell::new(0));
        let mut late = None;
        assert!(!turns.take(&mut late, 0, || {
            looks.set(looks.get() + 1);
            drop(mine.take());
            looks.get() > 1
        }));
        assert_eq!(looks.get(), 2);
        assert!(late.is_none());
        assert_eq!(held(&turns), 0);
    }

    /// A panic, with a turn or in the line for one, leaves nothing behind.
    #[test]
    fn a_panic_gives_the_turn_back() {
        let turns = LongTurns::new(1);
        let with_one = std::panic::catch_unwind(|| {
            let _mine = turn(&turns);
            panic!("with a turn");
        });
        assert!(with_one.is_err());
        assert_eq!(held(&turns), 0);
        let mine = turn(&turns);
        let in_line = std::panic::catch_unwind(|| {
            turns.take(&mut None, 0, || panic!("in the line"));
        });
        assert!(in_line.is_err());
        assert_eq!((held(&turns), turns.waiting()), (1, 0));
        drop(mine);
        assert_eq!(held(&turns), 0);
    }
}
