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
//! The turn is the event's, not the statement's: an event normally keeps it
//! from one statement to the next, however late a busy processor runs it
//! again. Another that waits takes it at the end of its slice, or at once when
//! the event waits for something else than SQL: the host sees that
//! ([`crate::EventSql`]), and no time is measured for it. Back from there, the
//! event is last in line, with the age that it had.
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
/// How often the first in line looks for a turn whose slice ended between two
/// statements.
const FIRST_LOOKS: Duration = Duration::from_millis(1);
/// How often a waiting event looks whether it was cut.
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
    /// The first of those who wait, once it was told: it looks out for turns
    /// that are left, every [`FIRST_LOOKS`]. The others only sleep.
    looks_out: u64,
    /// [`SLICE`], or as a test says.
    slice: Duration,
    /// [`LOOK_EVERY`], or never for a test of who is woken.
    look_every: Duration,
}

#[derive(Debug)]
struct Holder {
    id: u64,
    /// The end of its slice.
    until: Instant,
    event: Doing,
}

/// What the event with a turn does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Doing {
    Statement,
    /// The guest is to come with the next one, or to end.
    Between,
    /// It waits for something else than SQL.
    Else,
}

impl Holder {
    /// Whether another may have the turn, though its event did not end.
    fn left(&self, now: Instant) -> bool {
        match self.event {
            Doing::Statement => false,
            Doing::Between => self.until <= now,
            Doing::Else => true,
        }
    }
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    began: u64,
    thread: std::thread::Thread,
    given: AtomicBool,
    /// It looked for the last time and is to sleep until it is woken.
    #[cfg(test)]
    sleeps: AtomicBool,
}

impl Line {
    /// Gives the turns that are free, or that others left, to those who
    /// wait; then the first of these, if it is another than before, is woken
    /// to look out for the next one.
    fn settle(&mut self, now: Instant) {
        while !self.waiting.is_empty() {
            if self.holders.len() >= self.at_once {
                let Some(left) = self.holders.iter().position(|h| h.left(now)) else {
                    break;
                };
                self.holders.swap_remove(left);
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
                break;
            };
            self.holders.push(Holder {
                id: next.id,
                until: now + self.slice,
                event: Doing::Statement,
            });
            next.given.store(true, Ordering::Release);
            next.thread.unpark();
        }
        if let Some(front) = self.waiting.front()
            && front.id != self.looks_out
        {
            self.looks_out = front.id;
            front.thread.unpark();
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
            looks_out: 0,
            slice: SLICE,
            look_every: LOOK_EVERY,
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

    /// How long an event keeps its turn, for a test in which time is not to
    /// end it.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn slices_of(&self, slice: Duration) {
        self.line().slice = slice;
    }

    /// How many events wait, for a test.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn waiting(&self) -> usize {
        self.line().waiting.len()
    }

    /// How many events have a turn, for a test.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn held(&self) -> usize {
        self.line().holders.len()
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
            let mut line = self.line();
            // Not before the line is ours: that may take a while.
            let now = Instant::now();
            // Back too late, it finds its turn another's.
            line.settle(now);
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
                    mine.event = Doing::Statement;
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
                    #[cfg(test)]
                    sleeps: AtomicBool::new(false),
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
                let look = {
                    let line = self.line();
                    let first = line.waiting.front().is_some_and(|w| w.id == waiter.id);
                    if first { FIRST_LOOKS } else { line.look_every }
                };
                #[cfg(test)]
                waiter.sleeps.store(true, Ordering::Relaxed);
                std::thread::park_timeout(look);
                if !waiter.given.load(Ordering::Acquire) {
                    self.line().settle(Instant::now());
                }
            }
            // The slice begins as the statement goes on, for the line too.
            if let Some(turn) = held {
                let mut line = self.line();
                turn.until = Instant::now() + line.slice;
                let mine = line.holders.iter_mut().find(|h| h.id == turn.id);
                if let Some(mine) = mine {
                    mine.until = turn.until;
                }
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
            mine.event = Doing::Between;
        }
    }

    /// The event waits for something else than SQL: its turn is for whoever
    /// is in line, now or before it is back.
    pub(crate) fn leave(&self, held: Option<&Turn>) {
        let Some(turn) = held else { return };
        let mut line = self.line();
        if let Some(mine) = line.holders.iter_mut().find(|h| h.id == turn.id)
            && mine.event == Doing::Between
        {
            mine.event = Doing::Else;
            line.settle(Instant::now());
        }
    }
}

/// Runs `f` on a thread of its own, for so long at most: a regression that
/// has it wait for good fails the test.
#[cfg(test)]
pub(crate) fn bounded(f: impl FnOnce() + Send + 'static) {
    let (done, ended) = std::sync::mpsc::channel();
    let ran = std::thread::spawn(move || {
        f();
        let _ = done.send(());
    });
    let ended = ended.recv_timeout(Duration::from_secs(20));
    if ended == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
        panic!("it waits for good");
    }
    ran.join().unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Turns whose events sleep until they are woken, but for the first in
    /// line: they never look by themselves.
    fn woken_only(at_once: usize) -> LongTurns {
        let turns = LongTurns::new(at_once);
        turns.line().look_every = Duration::from_secs(3600);
        turns
    }

    /// Waits until the last of `n` events that wait is past its last look.
    fn asleep(turns: &LongTurns, n: usize) {
        waiting(turns, n);
        let last = Arc::clone(&turns.line().waiting[n - 1]);
        while !last.sleeps.load(Ordering::Relaxed) {
            std::thread::yield_now();
        }
    }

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
        bounded(|| {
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
        });
    }

    /// An event keeps its turn while its slice lasts, or no other waits. Past
    /// it, it is one of those who wait, with the age that it had.
    #[test]
    fn a_turn_is_shared_only_past_its_slice() {
        bounded(|| {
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
        });
    }

    /// In a statement, a turn is nobody else's. Between two, it is another's
    /// at the end of its slice; at once if the event does something else.
    #[test]
    fn a_turn_is_left_only_between_statements() {
        let now = Instant::now();
        let hour = Duration::from_secs(3600);
        let left = |event, until| {
            let id = 1;
            Holder { id, until, event }.left(now)
        };
        assert!(!left(Doing::Statement, now));
        assert!(!left(Doing::Between, now + hour));
        assert!(left(Doing::Between, now));
        assert!(left(Doing::Else, now + hour));
    }

    /// An event that does something else loses its turn to one that waits,
    /// and then waits for a new one. One that only takes long to come with its
    /// next statement does not.
    #[test]
    fn a_turn_is_left_to_do_something_else() {
        bounded(|| {
            let turns = LongTurns::new(1);
            let mut mine = turn(&turns);
            slice(&turns, &mut mine, false);
            turns.pause(mine.as_ref());
            // Longer than any look.
            let started = Instant::now();
            let late = || started.elapsed() > LOOK_EVERY * 2;
            assert!(!turns.take(&mut None, 0, late), "between two statements");
            // Nobody waits: it has it still when it is back.
            turns.leave(mine.as_ref());
            assert!(turns.take(&mut mine, 0, || turns.waiting() != 0));
            // In a statement, it cannot leave it.
            turns.leave(mine.as_ref());
            let started = Instant::now();
            let late = || started.elapsed() > LOOK_EVERY * 2;
            assert!(!turns.take(&mut None, 0, late), "in a statement");
            turns.pause(mine.as_ref());
            turns.leave(mine.as_ref());
            let other = turn(&turns);
            assert_eq!(held(&turns), 1);
            // The old one, used or dropped, takes nothing from the other.
            let looks = std::cell::Cell::new(0);
            assert!(!turns.take(&mut mine, 0, || looks.replace(1) == 1));
            assert_eq!((held(&turns), turns.waiting()), (1, 0));
            drop(other);
            assert_eq!(held(&turns), 0);
        });
    }

    /// An event of tiny statements and tiny waits is last in line each time
    /// it is back. It may still be the next, as the one that began first is
    /// every other time: of two choices in a row, one goes to the event that
    /// stayed in line longest.
    #[test]
    fn an_event_that_leaves_and_is_back_is_last_in_line() {
        bounded(|| {
            // Its place, if the first choice goes to the oldest, or not.
            for (to_the_first, order) in [(false, [2, 3, 1]), (true, [2, 1, 3])] {
                let turns = LongTurns::new(1);
                turns.line().to_the_first = to_the_first;
                let mut mine = None;
                assert!(turns.take(&mut mine, 1, || false));
                let had = Mutex::new(Vec::new());
                let next = AtomicBool::new(false);
                std::thread::scope(|s| {
                    for (n, began) in [(1, 2), (2, 3)] {
                        let (turns, had, next) = (&turns, &had, &next);
                        s.spawn(move || {
                            let mut held = None;
                            assert!(turns.take(&mut held, began, || false));
                            had.lock().unwrap().push(began);
                            // Until the one that left is back in line.
                            while !next.load(Ordering::Relaxed) {
                                std::thread::yield_now();
                            }
                        });
                        waiting(turns, n);
                    }
                    turns.pause(mine.as_ref());
                    turns.leave(mine.as_ref());
                    // At once, not when the first in line looks next.
                    assert_eq!(turns.waiting(), 1);
                    s.spawn(|| {
                        assert!(turns.take(&mut mine, 1, || false));
                        had.lock().unwrap().push(1);
                        mine = None;
                    });
                    waiting(&turns, 2);
                    next.store(true, Ordering::Relaxed);
                });
                assert_eq!(*had.lock().unwrap(), order, "{to_the_first}");
            }
        });
    }

    /// Whoever comes to be the first of those who wait is told to look out,
    /// whatever became of the one before: it was cut, or had its turn.
    #[test]
    fn the_first_in_line_looks_out() {
        bounded(|| {
            let turns = LongTurns::new(1);
            let mine = turn(&turns);
            let [cut, done] = [AtomicBool::new(false), AtomicBool::new(false)];
            std::thread::scope(|s| {
                let mut ids = Vec::new();
                for n in 0..3 {
                    let (turns, cut, done) = (&turns, &cut, &done);
                    s.spawn(move || {
                        let mut held = None;
                        // All as old: the one that waited longest is next.
                        let stop = || n == 0 && cut.load(Ordering::Relaxed);
                        let went_on = turns.take(&mut held, 1, stop);
                        assert_eq!(went_on, n != 0);
                        while n == 1 && !done.load(Ordering::Relaxed) {
                            std::thread::yield_now();
                        }
                    });
                    waiting(turns, n + 1);
                    ids.push(turns.line().waiting[n].id);
                }
                assert_eq!(turns.line().looks_out, ids[0]);
                cut.store(true, Ordering::Relaxed);
                waiting(&turns, 2);
                assert_eq!(turns.line().looks_out, ids[1], "the first was cut");
                drop(mine);
                waiting(&turns, 1);
                assert_eq!(turns.line().looks_out, ids[2], "the second has its turn");
                done.store(true, Ordering::Relaxed);
            });
            assert_eq!(held(&turns), 0);
        });
    }

    /// An event given a turn is woken, though it was not the first in line.
    #[test]
    fn an_event_given_a_turn_is_woken() {
        bounded(|| {
            let turns = woken_only(1);
            let mine = turn(&turns);
            std::thread::scope(|s| {
                s.spawn(|| assert!(turns.take(&mut None, 2, || false)));
                waiting(&turns, 1);
                // It began first, and so is the first choice.
                let oldest = s.spawn(|| {
                    let mut held = None;
                    assert!(turns.take(&mut held, 1, || false));
                    held
                });
                asleep(&turns, 2);
                drop(mine);
                let held = oldest.join().unwrap();
                assert_eq!(turns.waiting(), 1, "the other had it first");
                drop(held);
            });
        });
    }

    /// A waiting event that comes to be the first is woken: it does not
    /// sleep on past a turn that is left meanwhile.
    #[test]
    fn a_new_first_in_line_is_woken() {
        bounded(|| {
            let turns = woken_only(2);
            let (one, mut two) = (turn(&turns), turn(&turns));
            let done = AtomicBool::new(false);
            std::thread::scope(|s| {
                // Given the first turn, it is in a statement to the end.
                s.spawn(|| {
                    let _held = turn(&turns);
                    while !done.load(Ordering::Relaxed) {
                        std::thread::yield_now();
                    }
                });
                waiting(&turns, 1);
                let second = s.spawn(|| drop(turn(&turns)));
                asleep(&turns, 2);
                drop(one);
                turns.pause(two.as_ref());
                slice(&turns, &mut two, true);
                second.join().unwrap();
                done.store(true, Ordering::Relaxed);
            });
        });
    }

    /// A slice that ends between two statements wakes nobody: the first in
    /// line finds it.
    #[test]
    fn the_end_of_a_slice_between_statements_is_found() {
        bounded(|| {
            let turns = woken_only(1);
            let mut mine = turn(&turns);
            std::thread::scope(|s| {
                s.spawn(|| drop(turn(&turns)));
                asleep(&turns, 1);
                turns.pause(mine.as_ref());
                slice(&turns, &mut mine, true);
            });
        });
    }

    /// An event that is back after its turn lapsed does not take it before
    /// one that waits, though that one did not look yet.
    #[test]
    fn an_event_that_is_back_too_late_waits() {
        bounded(|| {
            for kept in [true, false] {
                let turns = LongTurns::new(1);
                let mut mine = turn(&turns);
                slice(&turns, &mut mine, false);
                let id = mine.as_ref().unwrap().id;
                let other = Arc::new(Waiter {
                    id: id + 1,
                    began: 1,
                    thread: std::thread::current(),
                    given: AtomicBool::new(false),
                    sleeps: AtomicBool::new(true),
                });
                {
                    let mut line = turns.line();
                    line.holders[0].event = if kept { Doing::Between } else { Doing::Else };
                    line.waiting.push_back(Arc::clone(&other));
                }
                let has_it = std::cell::Cell::new(0);
                turns.take(&mut mine, 0, || {
                    has_it.set(turns.line().holders[0].id);
                    true
                });
                assert_eq!(has_it.get(), if kept { id } else { id + 1 });
            }
        });
    }

    /// The line and the event know one end of a slice.
    #[test]
    fn a_slice_has_one_end() {
        bounded(|| {
            let turns = LongTurns::new(1);
            let mut mine = turn(&turns);
            for _ in 0..2 {
                let until = mine.as_ref().unwrap().until;
                assert_eq!(turns.line().holders[0].until, until);
                slice(&turns, &mut mine, true);
                assert!(turns.take(&mut mine, 0, || false));
            }
        });
    }

    /// Two events that take the one turn from each other, each as the other
    /// does something else and long before the end of its slice.
    #[test]
    fn a_turn_that_is_left_goes_round() {
        bounded(|| {
            let turns = woken_only(1);
            let round = std::sync::atomic::AtomicUsize::new(0);
            std::thread::scope(|s| {
                for n in 0..2 {
                    let (turns, round) = (&turns, &round);
                    s.spawn(move || {
                        let mut held = None;
                        for _ in 0..20 {
                            while round.load(Ordering::Relaxed) % 2 != n {
                                std::thread::yield_now();
                            }
                            assert!(turns.take(&mut held, 1, || false));
                            slice(turns, &mut held, false);
                            turns.pause(held.as_ref());
                            turns.leave(held.as_ref());
                            round.fetch_add(1, Ordering::Relaxed);
                        }
                        // The last one of the other's is to be left, not dropped.
                        while round.load(Ordering::Relaxed) < 40 {
                            std::thread::yield_now();
                        }
                    });
                }
            });
        });
    }

    /// Cut though a turn is free, while none is, or as it is given: the
    /// event goes on with none, and the turn is the next one's.
    #[test]
    fn an_event_that_was_cut_gets_no_turn() {
        bounded(|| {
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
        });
    }

    /// A panic, with a turn or in the line for one, leaves nothing behind.
    #[test]
    fn a_panic_gives_the_turn_back() {
        bounded(|| {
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
        });
    }
}
