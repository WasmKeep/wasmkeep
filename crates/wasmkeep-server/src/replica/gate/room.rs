//! Room for the answers that the gates of a process hold (ADR 0067,
//! amendment of 2027-01-01).
//!
//! - **Taken before what it is for** (rule 1): nothing is held that has no
//!   room, so what is held never passes the limits.
//! - **In both or in neither**: an actor's own room and the process's are
//!   one set of books under one lock.
//! - **In the order asked** (rule 7): who finds no room waits in one line.
//!   What waits for the room of its own actor holds up that actor alone,
//!   and what waits for the process's holds up everybody behind it. A try
//!   ([`Gate::try_place`], [`Place::grow`]) never passes one who waits for
//!   the process's room, and a new place none of its own actor's either. An
//!   answer that is there may grow past those: they can wait for it to end,
//!   and a body needs room to be read to its end.
//! - **Given back once**: a [`Place`] has what it took, and its drop gives
//!   back what is left of it, whatever ended its event or its carrier. A
//!   wait that is dropped leaves the line, or gives back what it was given
//!   meanwhile.
//!
//! [`Gate::try_place`]: super::Gate::try_place

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures_util::task::AtomicWaker;
use tokio::sync::watch;

/// What the gates hold at most.
#[derive(Debug, Clone, Copy)]
#[allow(unreachable_pub)] // what tests fill it with, under `test-hooks`
pub struct Limits {
    /// Bytes of the process.
    pub process: u64,
    /// Bytes of one actor.
    pub actor: u64,
    /// Answers of one actor.
    pub answers: usize,
    /// How long a body that may go waits for its reader (rule 10).
    pub reader: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            process: 64 << 20,
            actor: 4 << 20,
            answers: 1_024,
            reader: Duration::from_secs(30),
        }
    }
}

/// One actor's part of the room. Changed under the room's lock only.
#[derive(Debug, Default)]
pub(crate) struct Own {
    bytes: AtomicU64,
    answers: AtomicUsize,
    /// How many wait for room in the actor's name.
    waiting: AtomicUsize,
}

impl Own {
    /// Answers and bytes it has room for now.
    #[cfg(test)]
    pub(crate) fn taken(&self) -> (usize, u64) {
        (
            self.answers.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

/// One who waits in the line.
#[derive(Debug)]
struct Waiter {
    own: Arc<Own>,
    bytes: u64,
    /// The books count it: set under the room's lock.
    granted: AtomicBool,
    waker: AtomicWaker,
}

#[derive(Debug, Default)]
struct Books {
    bytes: u64,
    line: VecDeque<Arc<Waiter>>,
    /// Somebody in the line waits for the process's room, and not for its
    /// own actor's: no try may take any.
    held_up: bool,
}

/// The room of one process.
#[derive(Debug)]
pub(crate) struct Room {
    limits: Limits,
    books: Mutex<Books>,
    /// Some of it was given back: for a body that looks for room without a
    /// place in the line (rule 4).
    freed: watch::Sender<u64>,
    /// What the carriers hold in truth, counted apart from the books.
    held_answers: AtomicUsize,
    held_bytes: AtomicU64,
    #[cfg(any(test, feature = "test-hooks"))]
    most_held: AtomicU64,
    #[cfg(any(test, feature = "test-hooks"))]
    most_taken: AtomicU64,
}

static PROCESS: OnceLock<Arc<Room>> = OnceLock::new();

impl Room {
    pub(crate) fn new(limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            books: Mutex::default(),
            freed: watch::Sender::new(0),
            held_answers: AtomicUsize::new(0),
            held_bytes: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            most_held: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            most_taken: AtomicU64::new(0),
        })
    }

    /// The room of this process.
    pub(crate) fn process() -> &'static Arc<Self> {
        PROCESS.get_or_init(|| Self::new(Limits::default()))
    }

    /// Tests: the limits of this process, before anything of it was gated.
    /// (A test runs in a process of its own.)
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn limit_process(limits: Limits) {
        assert!(
            PROCESS.set(Self::new(limits)).is_ok(),
            "the process has its room already"
        );
    }

    pub(crate) fn limits(&self) -> &Limits {
        &self.limits
    }

    fn books(&self) -> MutexGuard<'_, Books> {
        self.books.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Room taken now: what is held, and the places of events that run.
    pub(crate) fn taken(&self) -> u64 {
        self.books().bytes
    }

    /// Answers and bytes that the carriers hold now.
    pub(crate) fn held(&self) -> (usize, u64) {
        (
            self.held_answers.load(Ordering::Acquire),
            self.held_bytes.load(Ordering::Acquire),
        )
    }

    /// Tests: the most that was ever held, and taken.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn most(&self) -> (u64, u64) {
        (
            self.most_held.load(Ordering::Acquire),
            self.most_taken.load(Ordering::Acquire),
        )
    }

    /// Tests: how many wait in the line.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn waiting(&self) -> usize {
        self.books().line.len()
    }

    /// A carrier holds `now` bytes where it held `was`.
    pub(crate) fn holds(&self, was: u64, now: u64) {
        if now > was {
            let _before = self.held_bytes.fetch_add(now - was, Ordering::AcqRel);
            #[cfg(any(test, feature = "test-hooks"))]
            self.most_held
                .fetch_max(_before + (now - was), Ordering::AcqRel);
        } else if was > now {
            self.held_bytes.fetch_sub(was - now, Ordering::AcqRel);
        }
    }

    /// A carrier has an answer, or no longer.
    pub(crate) fn holds_answer(&self, one: bool) {
        if one {
            self.held_answers.fetch_add(1, Ordering::AcqRel);
        } else {
            self.held_answers.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Ends after some room was given back since it was made. Made before
    /// the look it follows, nothing is missed.
    pub(crate) fn freed(&self) -> watch::Receiver<u64> {
        self.freed.subscribe()
    }

    fn own_has(&self, own: &Own, bytes: u64, answers: usize) -> bool {
        own.bytes.load(Ordering::Relaxed) + bytes <= self.limits.actor
            && own.answers.load(Ordering::Relaxed) + answers <= self.limits.answers
    }

    fn count(&self, books: &mut Books, own: &Own, bytes: u64, answers: usize) {
        books.bytes += bytes;
        own.bytes.fetch_add(bytes, Ordering::Relaxed);
        own.answers.fetch_add(answers, Ordering::Relaxed);
        #[cfg(any(test, feature = "test-hooks"))]
        self.most_taken.fetch_max(books.bytes, Ordering::AcqRel);
    }

    /// Takes room that is free now, if nobody waits for it. What an answer
    /// that is counted takes more of (`answers` is 0) may pass its own
    /// actor's: one that waits for an answer to end would wait for good.
    fn try_take(&self, own: &Own, bytes: u64, answers: usize) -> bool {
        let mut books = self.books();
        let free = !books.held_up
            && (answers == 0 || own.waiting.load(Ordering::Relaxed) == 0)
            && books.bytes + bytes <= self.limits.process
            && self.own_has(own, bytes, answers);
        if free {
            self.count(&mut books, own, bytes, answers);
        }
        free
    }

    /// Gives back what was taken, and hands it on in the order asked.
    fn give(&self, own: &Own, bytes: u64, answers: usize) {
        if bytes == 0 && answers == 0 {
            return;
        }
        let mut books = self.books();
        self.uncount(&mut books, own, bytes, answers);
        self.hand_on(books);
        self.tell_freed();
    }

    fn uncount(&self, books: &mut Books, own: &Own, bytes: u64, answers: usize) {
        debug_assert!(books.bytes >= bytes && own.bytes.load(Ordering::Relaxed) >= bytes);
        books.bytes -= bytes;
        own.bytes.fetch_sub(bytes, Ordering::Relaxed);
        own.answers.fetch_sub(answers, Ordering::Relaxed);
    }

    fn tell_freed(&self) {
        if self.freed.receiver_count() > 0 {
            self.freed.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    /// Gives room to those who wait, the first first. One whose own actor
    /// has none is passed over, with the others of that actor; one for
    /// whom the process has none ends the round. They are woken once the
    /// books are closed.
    fn hand_on(&self, mut books: MutexGuard<'_, Books>) {
        books.held_up = false;
        let mut granted = Vec::new();
        let mut passed: Vec<*const Own> = Vec::new();
        let mut at = 0;
        while let Some(waiter) = books.line.get(at).cloned() {
            let own = Arc::as_ptr(&waiter.own);
            if passed.contains(&own) || !self.own_has(&waiter.own, waiter.bytes, 1) {
                passed.push(own);
                at += 1;
                continue;
            }
            if books.bytes + waiter.bytes > self.limits.process {
                books.held_up = true;
                break;
            }
            books.line.remove(at);
            self.count(&mut books, &waiter.own, waiter.bytes, 1);
            waiter.own.waiting.fetch_sub(1, Ordering::Relaxed);
            waiter.granted.store(true, Ordering::Release);
            granted.push(waiter);
        }
        drop(books);
        for waiter in granted {
            waiter.waker.wake();
        }
    }

    /// A place of `bytes` for one answer of `own`, if it is free now and
    /// nobody waits for it.
    pub(crate) fn try_place(self: &Arc<Self>, own: &Arc<Own>, bytes: u64) -> Option<Place> {
        self.try_take(own, bytes, 1).then(|| Place {
            room: Arc::clone(self),
            own: Arc::clone(own),
            bytes,
        })
    }

    /// A place of `bytes` for one answer of `own`, in the order asked: it
    /// stands in the line from this call on, not from its first poll.
    /// `at`: one of [`GATED_ROOM_WAITS_AT`](crate::metrics::GATED_ROOM_WAITS_AT).
    pub(crate) fn ask(
        self: &Arc<Self>,
        own: &Arc<Own>,
        bytes: u64,
        at: &'static str,
    ) -> PlaceAsked {
        debug_assert!(
            bytes <= self.limits.process && bytes <= self.limits.actor,
            "{bytes} bytes are never free"
        );
        crate::metrics::gated_room_waits(at);
        let waiter = Arc::new(Waiter {
            own: Arc::clone(own),
            bytes,
            granted: AtomicBool::new(false),
            waker: AtomicWaker::new(),
        });
        let mut books = self.books();
        own.waiting.fetch_add(1, Ordering::Relaxed);
        books.line.push_back(Arc::clone(&waiter));
        self.hand_on(books);
        PlaceAsked {
            room: Arc::clone(self),
            waiter: Some(waiter),
            since: Instant::now(),
        }
    }
}

/// A wait for a [`Place`]. Dropped, it leaves the line.
#[derive(Debug)]
pub(crate) struct PlaceAsked {
    room: Arc<Room>,
    /// Until its place was handed out.
    waiter: Option<Arc<Waiter>>,
    since: Instant,
}

impl Future for PlaceAsked {
    type Output = Place;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Place> {
        let Some(waiter) = &self.waiter else {
            return Poll::Pending;
        };
        waiter.waker.register(cx.waker());
        if !waiter.granted.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        let place = Place {
            room: Arc::clone(&self.room),
            own: Arc::clone(&waiter.own),
            bytes: waiter.bytes,
        };
        self.waiter = None;
        Poll::Ready(place)
    }
}

impl Drop for PlaceAsked {
    fn drop(&mut self) {
        crate::metrics::gated_room_waited(self.since.elapsed());
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        let mut books = self.room.books();
        if waiter.granted.load(Ordering::Acquire) {
            self.room.uncount(&mut books, &waiter.own, waiter.bytes, 1);
        } else {
            books.line.retain(|w| !Arc::ptr_eq(w, &waiter));
            waiter.own.waiting.fetch_sub(1, Ordering::Relaxed);
        }
        // Also where it gave back nothing: it may have held up others.
        self.room.hand_on(books);
        self.room.tell_freed();
    }
}

/// Room for one answer: counted in its actor's gate and in the process
/// until it is given back, at the latest by its drop.
#[derive(Debug)]
pub(crate) struct Place {
    room: Arc<Room>,
    own: Arc<Own>,
    bytes: u64,
}

impl Place {
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Takes what is missing to `to` bytes, if that is free now and nobody
    /// waits for the process's room. Nothing changes otherwise.
    pub(crate) fn grow(&mut self, to: u64) -> bool {
        let more = to.saturating_sub(self.bytes);
        if more > 0 {
            if !self.room.try_take(&self.own, more, 0) {
                return false;
            }
            self.bytes = to;
        }
        true
    }

    /// Gives back all but `keeps` bytes.
    pub(crate) fn settle(&mut self, keeps: u64) {
        let more = self.bytes.saturating_sub(keeps);
        self.bytes -= more;
        self.room.give(&self.own, more, 0);
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.room.give(&self.own, self.bytes, 1);
    }
}

#[cfg(test)]
mod tests;
