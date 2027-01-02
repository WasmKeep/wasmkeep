//! The host's `instr`, `replace`, two-argument `trim`, `ltrim`, `rtrim` and
//! `unhex`, and `like` and `glob` (the `LIKE` and `GLOB` operators), in
//! place of SQLite's own, on every connection that runs a guest's SQL or
//! schema: guest connections, and the offline ones of [`crate::readonly`]
//! (whose `integrity_check` recomputes a guest's indexes).
//!
//! SQLite's versions run inside one virtual machine step, where the progress
//! handler that enforces the statement's budgets cannot stop them, and take
//! time quadratic in their arguments: minutes, or far longer, on values of a
//! few MiB. These follow SQLite's algorithms step for step, so they answer
//! exactly as SQLite does (blobs, numbers, NULLs and invalid UTF-8
//! included), and check the statement's budgets as they go.

use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::functions::{Context, FunctionFlags};
use rusqlite::types::{ToSql, ToSqlOutput, ValueRef};
use rusqlite::{Connection, Error, Result};

/// Bytes compared (or positions stepped over) between two budget checks:
/// a few milliseconds of work.
const WORK_PER_CHECK: u64 = 1 << 22;

/// What stops a guest statement and never a host one.
#[derive(Debug)]
pub(crate) struct GuestStops {
    /// Thread CPU deadline (`thread_cpu_ns`), set while a guest statement
    /// runs; 0: none runs.
    pub(crate) cpu_deadline: AtomicU64,
    /// Guest calls counted so far ([`crate::StatementCut`]).
    pub(crate) calls: AtomicU64,
    /// The guest's call whose statements run; 0: none does, what runs is the
    /// host's: nothing cuts it, and it takes no turn.
    pub(crate) call: AtomicU64,
    /// The last call that was cut.
    pub(crate) cut: AtomicU64,
    /// When the event ends (`clock_ns_at`), cut or not yet; 0: when it is cut.
    pub(crate) ends: AtomicU64,
    /// The host runs a statement of its own inside a guest's call: nothing
    /// stops it.
    pub(crate) host: AtomicBool,
    /// The running guest statement writes, as SQLite sees it
    /// (`sqlite3_stmt_readonly`).
    pub(crate) writes: AtomicBool,
    /// The running statement has reached its own commit, its last act:
    /// nothing stops it, for it would answer an error for what is committed.
    pub(crate) committing: AtomicBool,
    /// The log's length below which it stops no statement; [`WAL_UNREAD`]:
    /// what it is when first looked at.
    pub(crate) wal_from: AtomicU64,
    /// The running guest statement is a `ROLLBACK` of its transaction.
    pub(crate) rollback: AtomicBool,
    /// SQLite rolled back all that was open since the guest's call began.
    pub(crate) rolled_back: AtomicBool,
    /// The running statement was told to stop, and is told so until it ends:
    /// some of SQLite drops an error and goes on, and might commit.
    pub(crate) stopping: AtomicBool,
    /// The host prepares the guest's statement: SQLite's authorizer looks.
    /// Not for what a running statement prepares inside it, as fts and rtree
    /// do: refused there, it would fail as another error than a stop.
    pub(crate) preparing: AtomicBool,
    /// Something was prepared, or undone, that the guest's kept statements
    /// may not outlive: it can change the schema, or makes SQLite prepare
    /// them again by itself. They are dropped before the next one is looked
    /// for, and none that ran meanwhile is kept.
    pub(crate) kept_stale: AtomicBool,
    /// Which of the guest's statements are worth keeping prepared.
    pub(crate) texts: crate::db::Texts,
    /// For a test: how many looks are left before the one that stops; 0: none
    /// does. Every look counts then, however soon after the last.
    #[cfg(test)]
    pub(crate) looks_left: AtomicU64,
    /// The turns that long events take ([`crate::LongTurns`]).
    pub(crate) turns: crate::LongTurns,
    /// The event's, once it is long.
    pub(crate) turn: Mutex<Option<crate::turns::Turn>>,
    /// When the event's SQL began (`clock_ms`); 0: it did not.
    pub(crate) began: AtomicU64,
    /// Thread CPU time (`thread_cpu_ns`) from which the event is long, as
    /// its running statement counts it.
    pub(crate) long_from: AtomicU64,
    /// What `thread_cpu_ns` counted while the running statement waited for a
    /// turn: nothing, but where it is a wall clock.
    pub(crate) waited_cpu: AtomicU64,
    /// The database is in use, or on its way there: what the event waits for
    /// is its SQL ([`EventSql`]).
    pub(crate) used: AtomicBool,
    /// The open transaction must not commit: it is still to be rolled back.
    pub(crate) stuck: AtomicBool,
}

/// For [`GuestStops::wal_from`].
pub(crate) const WAL_UNREAD: u64 = u64::MAX;

impl GuestStops {
    pub(crate) fn new(turns: crate::LongTurns) -> Self {
        Self {
            turns,
            turn: Mutex::default(),
            cpu_deadline: AtomicU64::default(),
            calls: AtomicU64::default(),
            call: AtomicU64::default(),
            cut: AtomicU64::default(),
            ends: AtomicU64::default(),
            host: AtomicBool::default(),
            writes: AtomicBool::default(),
            committing: AtomicBool::default(),
            wal_from: AtomicU64::default(),
            rollback: AtomicBool::default(),
            rolled_back: AtomicBool::default(),
            stopping: AtomicBool::default(),
            preparing: AtomicBool::default(),
            kept_stale: AtomicBool::default(),
            texts: crate::db::Texts::default(),
            #[cfg(test)]
            looks_left: AtomicU64::default(),
            began: AtomicU64::default(),
            long_from: AtomicU64::default(),
            waited_cpu: AtomicU64::default(),
            used: AtomicBool::default(),
            stuck: AtomicBool::default(),
        }
    }

    /// SQLite is about to commit. It is the running statement's own commit
    /// only if that statement writes: while one does, SQLite commits nothing
    /// else on the connection (`COMMIT` and `RELEASE` answer "SQL statements
    /// in progress", and a statement run inside it leaves its writes to it).
    /// A read may have a commit inside it and go on, as with the `optimize`
    /// function of fts3 and fts4.
    pub(crate) fn commits(&self) {
        if self.writes.load(Ordering::Relaxed) {
            self.committing.store(true, Ordering::Relaxed);
        }
    }

    /// Whether no limit applies to what runs now.
    pub(crate) fn off(&self) -> bool {
        self.host.load(Ordering::Relaxed) || self.committing.load(Ordering::Relaxed)
    }

    /// Prepares a statement of the guest's with `f`.
    pub(crate) fn prepares<T>(&self, f: impl FnOnce() -> T) -> T {
        self.preparing.store(true, Ordering::Relaxed);
        let out = f();
        self.preparing.store(false, Ordering::Relaxed);
        out
    }

    /// Runs `f`, statements of the host's, past the guest's limits.
    pub(crate) fn unstopped<T>(&self, f: impl FnOnce() -> T) -> T {
        self.host.store(true, Ordering::Relaxed);
        let out = f();
        self.host.store(false, Ordering::Relaxed);
        out
    }

    fn turn(&self) -> MutexGuard<'_, Option<crate::turns::Turn>> {
        self.turn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a guest's call runs its statements. All that is about turns asks
    /// this: a statement of the host's, in whatever way it was run, would wait
    /// with nothing to end the wait, maybe on a thread that others need.
    fn in_call(&self) -> bool {
        self.call.load(Ordering::Relaxed) != 0
    }

    /// Has a long event wait for its turn, if it has none. False: it was cut,
    /// and must not go on. Its wall clock ends the wait: nothing else does.
    pub(crate) fn take_turn(&self) -> bool {
        if !self.in_call() {
            return true;
        }
        let began = self.began.load(Ordering::Relaxed);
        self.turns.take(&mut self.turn(), began, || self.is_cut())
    }

    /// The end of a statement: the event keeps its turn for the next one, for
    /// what is left of its slice.
    pub(crate) fn pause_turn(&self) {
        if !self.in_call() {
            return;
        }
        self.turns.pause(self.turn().as_ref());
    }

    /// Leaves the turn, or the line for one, to the others.
    pub(crate) fn end_turn(&self) {
        *self.turn() = None;
    }

    /// Whether the guest call whose statements run was cut, or is to be: its
    /// event's time is over, and whoever cuts it may not have run yet.
    pub(crate) fn is_cut(&self) -> bool {
        let call = self.call.load(Ordering::Relaxed);
        if call == 0 {
            return false;
        }
        self.cut.load(Ordering::Relaxed) == call || self.is_over()
    }

    /// Whether the event's time is over.
    pub(crate) fn is_over(&self) -> bool {
        let ends = self.ends.load(Ordering::Relaxed);
        ends != 0 && crate::db::clock_ns_at(std::time::Instant::now()) >= ends
    }
}

/// What an event waits for, told by who runs it: its SQL, or something else.
#[derive(Debug, Clone)]
pub struct EventSql(pub(crate) Arc<GuestStops>);

impl EventSql {
    /// The database is taken for a call, or back from it.
    pub fn used(&self, used: bool) {
        self.0.used.store(used, Ordering::Relaxed);
    }

    /// The event waits. If not for its SQL, its turn is for another now.
    /// To call where the guest is known not to be computing.
    pub fn waits(&self) {
        if !self.0.used.load(Ordering::Relaxed) {
            self.0.turns.leave(self.0.turn().as_ref());
        }
    }
}

/// When the running statement must stop, as the progress handler reads it.
#[derive(Debug, Clone)]
pub(crate) struct Budget {
    /// Wall-clock deadline (`clock_ms`); 0: none.
    pub(crate) deadline: Arc<AtomicU64>,
    /// What stops guest statements alone.
    pub(crate) guest: Arc<GuestStops>,
}

impl Budget {
    /// Where a running statement is looked at: whether it must stop. If its
    /// event is long, and no turn is free, this waits for one.
    pub(crate) fn must_stop(&self) -> bool {
        self.spent() || !self.has_turn()
    }

    fn has_turn(&self) -> bool {
        let guest = &self.guest;
        // The host's statements need no turn: most have no CPU deadline, and
        // none is in a guest's call.
        if guest.cpu_deadline.load(Ordering::Relaxed) == 0
            || !guest.in_call()
            || crate::db::thread_cpu_ns() < guest.long_from.load(Ordering::Relaxed)
            || crate::LongTurns::has(guest.turn().as_ref())
        {
            return true;
        }
        let (clock, cpu) = (crate::db::clock_ms(), crate::db::thread_cpu_ns());
        let goes_on = guest.take_turn();
        self.waited(
            crate::db::clock_ms().saturating_sub(clock),
            crate::db::thread_cpu_ns().saturating_sub(cpu),
        );
        goes_on
    }

    /// The statement waited, for a while that is none of its own time.
    fn waited(&self, clock_ms: u64, cpu_ns: u64) {
        // The statement's thread alone writes them. A limit may be the
        // largest number there is.
        let add = |to: &AtomicU64, more| {
            let now = to.load(Ordering::Relaxed);
            to.store(now.saturating_add(more), Ordering::Relaxed);
        };
        if self.deadline.load(Ordering::Relaxed) != 0 {
            add(&self.deadline, clock_ms);
        }
        add(&self.guest.cpu_deadline, cpu_ns);
        add(&self.guest.waited_cpu, cpu_ns);
    }

    /// Whether the running statement is past one of its deadlines.
    pub(crate) fn spent(&self) -> bool {
        let at = self.deadline.load(Ordering::Relaxed);
        let cpu_at = self.guest.cpu_deadline.load(Ordering::Relaxed);
        // A cut is for guest statements: the host's, which capture what the
        // event committed, run on after it.
        (at != 0 && crate::db::clock_ms() > at)
            || (cpu_at != 0 && (self.guest.is_cut() || crate::db::thread_cpu_ns() > cpu_at))
    }
}

/// How often the budget is checked: most looks only read the clock, and the
/// system calls of a check are paid once in this while.
const CHECK_EVERY: std::time::Duration = std::time::Duration::from_millis(1);

/// A place that SQLite asks whether to go on: its progress handler, and its
/// authorizer as it prepares a statement.
pub(crate) struct Look {
    budget: Budget,
    checked: std::time::Instant,
}

impl Look {
    pub(crate) fn new(budget: &Budget) -> Self {
        Self {
            budget: budget.clone(),
            checked: std::time::Instant::now(),
        }
    }

    /// Whether the running statement is to stop: past its budget, or for what
    /// `also` says. Once it is, it stays so until it ends.
    pub(crate) fn stops(&mut self, also: impl FnOnce(&GuestStops) -> bool) -> bool {
        let guest = &self.budget.guest;
        if guest.off() {
            return false;
        }
        if guest.stopping.load(Ordering::Relaxed) {
            return true;
        }
        #[cfg(test)]
        match guest.looks_left.load(Ordering::Relaxed) {
            0 => {}
            left => {
                guest.looks_left.store(left - 1, Ordering::Relaxed);
                guest.stopping.store(left == 1, Ordering::Relaxed);
                return left == 1;
            }
        }
        let now = std::time::Instant::now();
        if now.duration_since(self.checked) < CHECK_EVERY {
            return false;
        }
        let stops = self.budget.must_stop() || also(guest);
        // After the wait for a turn, if there was one.
        self.checked = std::time::Instant::now();
        if stops {
            guest.stopping.store(true, Ordering::Relaxed);
        }
        stops
    }
}

/// Counts work and checks the budget every [`WORK_PER_CHECK`] units.
struct Meter<'a> {
    budget: &'a Budget,
    work: u64,
}

impl Meter<'_> {
    fn charge(&mut self, units: usize) -> Result<()> {
        self.work += u64::try_from(units).unwrap_or(u64::MAX).max(1);
        if self.work >= WORK_PER_CHECK {
            self.work = 0;
            if self.budget.must_stop() {
                self.budget.guest.stopping.store(true, Ordering::Relaxed);
                // The message is what the caller recognises as a stop.
                return Err(Error::UserFunctionError(
                    "interrupted: the statement reached its time or CPU budget".into(),
                ));
            }
        }
        Ok(())
    }
}

/// A text result made of raw bytes, as SQLite's own functions return them
/// (not necessarily valid UTF-8).
struct RawText(Vec<u8>);

impl ToSql for RawText {
    fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(ValueRef::Text(&self.0)))
    }
}

/// An argument as `sqlite3_value_text` gives it, and whether it is a blob;
/// `None` for NULL.
fn text_arg<'a>(ctx: &'a Context<'_>, i: usize) -> Result<Option<(Cow<'a, [u8]>, bool)>> {
    Ok(match ctx.get_raw(i) {
        ValueRef::Null => None,
        ValueRef::Integer(n) => Some((Cow::Owned(n.to_string().into_bytes()), false)),
        ValueRef::Real(f) => Some((Cow::Owned(real_text(f)?), false)),
        ValueRef::Text(t) => Some((Cow::Borrowed(t), false)),
        ValueRef::Blob(b) => Some((Cow::Borrowed(b), true)),
    })
}

/// A real as SQLite renders it as text, asked of SQLite itself (its format
/// is not Rust's), on a plain connection of this thread.
fn real_text(f: f64) -> Result<Vec<u8>> {
    thread_local! {
        static PLAIN: RefCell<Option<Connection>> = const { RefCell::new(None) };
    }
    PLAIN.with(|plain| {
        let mut plain = plain.borrow_mut();
        if plain.is_none() {
            *plain = Some(Connection::open_in_memory()?);
        }
        let conn = plain
            .as_ref()
            .ok_or_else(|| Error::UserFunctionError("no connection".into()))?;
        conn.prepare_cached("SELECT CAST(?1 AS TEXT)")?
            .query_row([f], |r| Ok(r.get_ref(0)?.as_bytes()?.to_vec()))
    })
}

/// `instr(haystack, needle)`: SQLite's `instrFunc`.
fn instr(ctx: &Context<'_>, budget: &Budget) -> Result<Option<i64>> {
    let (Some((hay, hay_blob)), Some((needle, needle_blob))) =
        (text_arg(ctx, 0)?, text_arg(ctx, 1)?)
    else {
        return Ok(None);
    };
    let Some(&first) = needle.first() else {
        return Ok(Some(1));
    };
    // Characters are counted unless both are blobs.
    let is_text = !(hay_blob && needle_blob);
    let mut meter = Meter { budget, work: 0 };
    let mut pos = 0;
    let mut n = 1;
    while needle.len() <= hay.len() - pos {
        meter.charge(1)?;
        if hay[pos] == first {
            meter.charge(needle.len())?;
            if hay[pos..pos + needle.len()] == needle[..] {
                return Ok(Some(n));
            }
        }
        n += 1;
        pos += 1;
        while is_text && pos < hay.len() && hay[pos] & 0xc0 == 0x80 {
            pos += 1;
        }
    }
    Ok(Some(0))
}

/// `replace(x, pattern, replacement)`: SQLite's `replaceFunc`. `max_len` is
/// the connection's `SQLITE_LIMIT_LENGTH`.
fn replace(ctx: &Context<'_>, budget: &Budget, max_len: usize) -> Result<Option<RawText>> {
    let Some((s, _)) = text_arg(ctx, 0)? else {
        return Ok(None);
    };
    let Some((pattern, _)) = text_arg(ctx, 1)? else {
        return Ok(None);
    };
    // SQLite reads the pattern as a C string: empty when it starts with NUL.
    let Some(&first) = pattern.first().filter(|&&b| b != 0) else {
        return Ok(Some(RawText(s.into_owned())));
    };
    let Some((rep, _)) = text_arg(ctx, 2)? else {
        return Ok(None);
    };
    let mut meter = Meter { budget, work: 0 };
    let mut out = Vec::with_capacity(s.len());
    let mut out_len = s.len();
    let mut i = 0;
    while i + pattern.len() <= s.len() {
        meter.charge(1)?;
        let found = s[i] == first && {
            meter.charge(pattern.len())?;
            s[i..i + pattern.len()] == pattern[..]
        };
        if found {
            if rep.len() > pattern.len() {
                out_len += rep.len() - pattern.len();
                if out_len > max_len {
                    // No message: rusqlite would set it after the code,
                    // which turns the code back into a plain error.
                    return Err(Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_TOOBIG),
                        None,
                    ));
                }
            }
            out.extend_from_slice(&rep);
            i += pattern.len();
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    out.extend_from_slice(&s[i..]);
    Ok(Some(RawText(out)))
}

/// Trim from the left (1), the right (2) or both (3).
#[derive(Debug, Clone, Copy)]
struct Sides(u8);

/// `trim(x, set)`, `ltrim` and `rtrim`: SQLite's `trimFunc`.
fn trim(ctx: &Context<'_>, budget: &Budget, sides: Sides) -> Result<Option<RawText>> {
    let Some((input, _)) = text_arg(ctx, 0)? else {
        return Ok(None);
    };
    let Some((set, _)) = text_arg(ctx, 1)? else {
        return Ok(None);
    };
    // The set is read as a C string, split into characters as SQLite's
    // SQLITE_SKIP_UTF8 does: a byte, and if it is 0xc0 or above, every
    // continuation byte after it.
    let set = &set[..set.iter().position(|&b| b == 0).unwrap_or(set.len())];
    let (mut lo, mut hi) = (0, input.len());
    // A character is longer than a byte only where a byte of 0xc0 or above
    // is followed by a continuation byte.
    let multibyte = set.windows(2).any(|w| w[0] >= 0xc0 && w[1] & 0xc0 == 0x80);
    if !multibyte {
        // Each character one byte: a match consumes that byte, whichever
        // character of the set it is. Nothing allocated: the set can be
        // as large as a value.
        let mut member = [false; 256];
        for &b in set {
            member[usize::from(b)] = true;
        }
        if sides.0 & 1 != 0 {
            while lo < hi && member[usize::from(input[lo])] {
                lo += 1;
            }
        }
        if sides.0 & 2 != 0 {
            while hi > lo && member[usize::from(input[hi - 1])] {
                hi -= 1;
            }
        }
        return Ok(Some(RawText(input[lo..hi].to_vec())));
    }
    // The set's characters are read where they are, at each position of the
    // input: a list of them would be memory outside SQLite's heap cap.
    let mut meter = Meter { budget, work: 0 };
    if sides.0 & 1 != 0 {
        while lo < hi {
            match first_match(set, &mut meter, &input[lo..hi], false)? {
                Some(len) => lo += len,
                None => break,
            }
        }
    }
    if sides.0 & 2 != 0 {
        while lo < hi {
            match first_match(set, &mut meter, &input[lo..hi], true)? {
                Some(len) => hi -= len,
                None => break,
            }
        }
    }
    Ok(Some(RawText(input[lo..hi].to_vec())))
}

/// The length of the first character of `set`, in order, that `rest`
/// starts with (or ends with, from the right).
fn first_match(
    set: &[u8],
    meter: &mut Meter<'_>,
    rest: &[u8],
    right: bool,
) -> Result<Option<usize>> {
    let mut next = 0;
    while next < set.len() {
        let at = next;
        next = utf8_skip(set, at);
        let c = &set[at..next];
        meter.charge(c.len())?;
        let here = if right {
            rest.len().checked_sub(c.len()).map(|at| &rest[at..])
        } else {
            rest.get(..c.len())
        };
        if here == Some(c) {
            return Ok(Some(c.len()));
        }
    }
    Ok(None)
}

/// What `LIKE` or `GLOB` matches with: SQLite's `compareInfo`.
#[derive(Debug, Clone, Copy)]
struct Wildcards {
    /// `%` or `*`; 0: none (the escape is `%`).
    all: u32,
    /// `_` or `?`; 0: none (the escape is `_`).
    one: u32,
    /// `[` for `GLOB`; 0 for `LIKE`.
    set: u32,
    /// ASCII letters match in either case (`LIKE`).
    no_case: bool,
}

const GLOB: Wildcards = Wildcards {
    all: b'*' as u32,
    one: b'?' as u32,
    set: b'[' as u32,
    no_case: false,
};

const LIKE: Wildcards = Wildcards {
    all: b'%' as u32,
    one: b'_' as u32,
    set: 0,
    no_case: true,
};

/// `sqlite3Utf8Trans1`: the payload bits of a lead byte of 0xc0 or above.
const UTF8_TRANS1: [u8; 64] = [
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x00, 0x01, 0x02, 0x03, 0x00, 0x01, 0x00, 0x00,
];

/// `sqlite3Utf8Read` on a C string ending at `z`'s end: the character at
/// `*i` (0 at the end, where `*i` stays), and `*i` moved past it. Any
/// number of continuation bytes are taken, as SQLite takes them.
fn utf8_read(z: &[u8], i: &mut usize, meter: &mut Meter<'_>) -> Result<u32> {
    let Some(&lead) = z.get(*i) else {
        return Ok(0);
    };
    let start = *i;
    *i += 1;
    let mut c = u32::from(lead);
    if c >= 0xc0 {
        c = u32::from(UTF8_TRANS1[usize::from(lead - 0xc0)]);
        while let Some(&b) = z.get(*i)
            && b & 0xc0 == 0x80
        {
            c = (c << 6).wrapping_add(u32::from(b & 0x3f));
            *i += 1;
        }
        if c < 0x80 || c & 0xFFFF_F800 == 0xD800 {
            c = 0xFFFD;
        }
    }
    meter.charge(*i - start)?;
    Ok(c)
}

/// `SQLITE_SKIP_UTF8`: past the character at `i`.
fn utf8_skip(z: &[u8], mut i: usize) -> usize {
    if z.get(i).is_some_and(|&b| b >= 0xc0) {
        i += 1;
        while z.get(i).is_some_and(|&b| b & 0xc0 == 0x80) {
            i += 1;
        }
    } else {
        i += 1;
    }
    i
}

/// A C string: the bytes before the first NUL.
fn c_str(z: &[u8]) -> &[u8] {
    &z[..z.iter().position(|&b| b == 0).unwrap_or(z.len())]
}

/// Where the match goes on after its latest `*` (or `%`) failed further
/// on. SQLite's `patternCompare` recurses at every wildcard, but a call
/// that reaches the next wildcard never answers "no match, try further":
/// it matches, or fails the whole comparison. So only the latest
/// wildcard's search is ever resumed, and one of these replaces the
/// recursion (and its stack, one frame per wildcard).
#[derive(Debug, Clone, Copy)]
enum Resume {
    /// Find the next of the two ASCII bytes (the character in both cases)
    /// in the value from `next`, and go on past it at `pattern`.
    Byte {
        stop: [u8; 2],
        pattern: usize,
        next: usize,
    },
    /// Find the next character `c` (not ASCII) from `next`.
    Char { c: u32, pattern: usize, next: usize },
    /// `*[`: try the set at `pattern` at each character from `next`.
    Set { pattern: usize, next: usize },
}

/// How a comparison from one position ended: SQLite's `SQLITE_MATCH`,
/// `SQLITE_NOMATCH` and `SQLITE_NOWILDCARDMATCH`.
enum Outcome {
    Match,
    NoMatch,
    Never,
}

/// `patternCompare`: whether `string` matches `pattern`, with `escape`
/// the escape character (`LIKE`) or `[` (`GLOB`).
fn pattern_compare(
    pattern: &[u8],
    string: &[u8],
    w: Wildcards,
    escape: u32,
    meter: &mut Meter<'_>,
) -> Result<bool> {
    let (p, s) = (pattern, string);
    let (mut pi, mut si) = (0, 0);
    let mut escaped: Option<usize> = None;
    let mut resume: Option<Resume> = None;
    loop {
        let outcome = 'compare: loop {
            let mut c = utf8_read(p, &mut pi, meter)?;
            if c == 0 {
                break if si == s.len() {
                    Outcome::Match
                } else {
                    Outcome::NoMatch
                };
            }
            if c == w.all {
                // Further wildcards, and each `?` takes one character.
                loop {
                    c = utf8_read(p, &mut pi, meter)?;
                    if c == w.all || (c == w.one && w.one != 0) {
                        if c == w.one && utf8_read(s, &mut si, meter)? == 0 {
                            break 'compare Outcome::Never;
                        }
                    } else {
                        break;
                    }
                }
                if c == 0 {
                    break Outcome::Match;
                }
                if c == escape {
                    if w.set == 0 {
                        c = utf8_read(p, &mut pi, meter)?;
                        if c == 0 {
                            break Outcome::Never;
                        }
                    } else {
                        // `[` is one byte.
                        resume = Some(Resume::Set {
                            pattern: pi - 1,
                            next: si,
                        });
                        break Outcome::NoMatch;
                    }
                }
                resume = Some(if c < 0x80 {
                    // `c` is ASCII: one byte.
                    let b = c as u8;
                    let stop = if w.no_case {
                        [b.to_ascii_uppercase(), b.to_ascii_lowercase()]
                    } else {
                        [b, b]
                    };
                    Resume::Byte {
                        stop,
                        pattern: pi,
                        next: si,
                    }
                } else {
                    Resume::Char {
                        c,
                        pattern: pi,
                        next: si,
                    }
                });
                break Outcome::NoMatch;
            }
            if c == escape {
                if w.set == 0 {
                    c = utf8_read(p, &mut pi, meter)?;
                    if c == 0 {
                        break Outcome::NoMatch;
                    }
                    escaped = Some(pi);
                } else {
                    let mut prior = 0;
                    let mut seen = false;
                    let mut invert = false;
                    c = utf8_read(s, &mut si, meter)?;
                    if c == 0 {
                        break Outcome::NoMatch;
                    }
                    let mut c2 = utf8_read(p, &mut pi, meter)?;
                    if c2 == u32::from(b'^') {
                        invert = true;
                        c2 = utf8_read(p, &mut pi, meter)?;
                    }
                    if c2 == u32::from(b']') {
                        if c == u32::from(b']') {
                            seen = true;
                        }
                        c2 = utf8_read(p, &mut pi, meter)?;
                    }
                    while c2 != 0 && c2 != u32::from(b']') {
                        let peek = p.get(pi).copied().unwrap_or(0);
                        if c2 == u32::from(b'-') && peek != b']' && peek != 0 && prior > 0 {
                            c2 = utf8_read(p, &mut pi, meter)?;
                            if c >= prior && c <= c2 {
                                seen = true;
                            }
                            prior = 0;
                        } else {
                            if c == c2 {
                                seen = true;
                            }
                            prior = c2;
                        }
                        c2 = utf8_read(p, &mut pi, meter)?;
                    }
                    if c2 == 0 || seen == invert {
                        break Outcome::NoMatch;
                    }
                    continue;
                }
            }
            let c2 = utf8_read(s, &mut si, meter)?;
            if c == c2 {
                continue;
            }
            if w.no_case && c < 0x80 && c2 < 0x80 && (c as u8).eq_ignore_ascii_case(&(c2 as u8)) {
                continue;
            }
            if c == w.one && escaped != Some(pi) && c2 != 0 {
                continue;
            }
            break Outcome::NoMatch;
        };
        match outcome {
            Outcome::Match => return Ok(true),
            Outcome::Never => return Ok(false),
            Outcome::NoMatch => {}
        }
        // Go on from the latest wildcard's next candidate, as SQLite's
        // search loop after a recursive call that did not match.
        let Some(at) = resume.as_mut() else {
            return Ok(false);
        };
        escaped = None;
        match at {
            Resume::Byte {
                stop,
                pattern,
                next,
            } => {
                let rest = &s[*next..];
                let found = rest.iter().position(|b| stop.contains(b));
                meter.charge(found.map_or(rest.len(), |n| n + 1))?;
                let Some(n) = found else {
                    return Ok(false);
                };
                *next += n + 1;
                (pi, si) = (*pattern, *next);
            }
            Resume::Char { c, pattern, next } => loop {
                let c2 = utf8_read(s, next, meter)?;
                if c2 == 0 {
                    return Ok(false);
                }
                if c2 == *c {
                    (pi, si) = (*pattern, *next);
                    break;
                }
            },
            Resume::Set { pattern, next } => {
                if *next == s.len() {
                    return Ok(false);
                }
                (pi, si) = (*pattern, *next);
                let after = utf8_skip(s, *next);
                meter.charge(after - *next)?;
                *next = after;
            }
        }
    }
}

/// `like(pattern, value[, escape])` and `glob(pattern, value)`: SQLite's
/// `likeFunc`. `max_pattern` is the connection's
/// `SQLITE_LIMIT_LIKE_PATTERN_LENGTH`.
fn like(
    ctx: &Context<'_>,
    budget: &Budget,
    w: Wildcards,
    max_pattern: usize,
) -> Result<Option<i64>> {
    let pattern = text_arg(ctx, 0)?;
    if pattern.as_ref().map_or(0, |(p, _)| p.len()) > max_pattern {
        return Err(Error::UserFunctionError(
            "LIKE or GLOB pattern too complex".into(),
        ));
    }
    let mut w = w;
    let mut meter = Meter { budget, work: 0 };
    let escape = if ctx.len() == 3 {
        let Some((e, _)) = text_arg(ctx, 2)? else {
            return Ok(None);
        };
        let e = c_str(&e);
        // One character, as `sqlite3Utf8CharLen` counts them.
        if e.is_empty() || utf8_skip(e, 0) < e.len() {
            return Err(Error::UserFunctionError(
                "ESCAPE expression must be a single character".into(),
            ));
        }
        let escape = utf8_read(e, &mut 0, &mut meter)?;
        if escape == w.all {
            w.all = 0;
        }
        if escape == w.one {
            w.one = 0;
        }
        escape
    } else {
        w.set
    };
    let (Some((p, _)), Some((s, _))) = (pattern, text_arg(ctx, 1)?) else {
        return Ok(None);
    };
    let matched = pattern_compare(c_str(&p), c_str(&s), w, escape, &mut meter)?;
    Ok(Some(i64::from(matched)))
}
/// The characters of `unhex`'s second argument.
struct SkipSet<'a> {
    text: &'a [u8],
    /// A bit for each ASCII character in `text`, once one was looked for.
    ascii: Option<u128>,
}

impl SkipSet<'_> {
    fn contains(&mut self, c: u32, meter: &mut Meter<'_>) -> Result<bool> {
        if c < 128 {
            let bits = match self.ascii {
                Some(bits) => bits,
                None => {
                    // An ASCII byte is never part of a longer character.
                    meter.charge(self.text.len())?;
                    let ascii = self.text.iter().filter(|b| b.is_ascii());
                    *self.ascii.insert(ascii.fold(0, |bits, b| bits | 1 << b))
                }
            };
            return Ok(bits >> c & 1 == 1);
        }
        let mut i = 0;
        while i < self.text.len() {
            if utf8_read(self.text, &mut i, meter)? == c {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// `unhex(x, skip)`: SQLite's `unhexFunc` with two arguments. Each character
/// that is not a digit is looked for in all of `skip`, as SQLite does, but
/// for ASCII ones, and under the statement's budgets.
fn unhex(ctx: &Context<'_>, budget: &Budget) -> Result<Option<Vec<u8>>> {
    let (Some((hex, _)), Some((skip, _))) = (text_arg(ctx, 0)?, text_arg(ctx, 1)?) else {
        return Ok(None);
    };
    let hex = c_str(&hex);
    let mut skip = SkipSet {
        text: &skip,
        ascii: None,
    };
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let mut meter = Meter { budget, work: 0 };
    let mut out = Vec::with_capacity(hex.len() / 2);
    let mut i = 0;
    while let Some(&b) = hex.get(i) {
        let Some(high) = digit(b) else {
            let c = utf8_read(hex, &mut i, &mut meter)?;
            if !skip.contains(c, &mut meter)? {
                return Ok(None);
            }
            continue;
        };
        // The pair's second digit follows at once.
        let Some(low) = hex.get(i + 1).and_then(|&b| digit(b)) else {
            return Ok(None);
        };
        out.push(high << 4 | low);
        i += 2;
    }
    Ok(Some(out))
}

/// Installs the functions on a guest connection. `max_len` and
/// `max_pattern` are its `SQLITE_LIMIT_LENGTH` and
/// `SQLITE_LIMIT_LIKE_PATTERN_LENGTH`.
pub(crate) fn register(
    conn: &Connection,
    budget: &Budget,
    max_len: usize,
    max_pattern: usize,
) -> Result<()> {
    // Innocuous and deterministic, as SQLite's own: usable in views,
    // triggers, CHECK constraints and indexes under `trusted_schema=OFF`.
    let flags = FunctionFlags::SQLITE_UTF8
        | FunctionFlags::SQLITE_DETERMINISTIC
        | FunctionFlags::SQLITE_INNOCUOUS;
    let b = budget.clone();
    conn.create_scalar_function("instr", 2, flags, move |ctx| instr(ctx, &b))?;
    let b = budget.clone();
    conn.create_scalar_function("replace", 3, flags, move |ctx| replace(ctx, &b, max_len))?;
    for (name, sides) in [("trim", 3), ("ltrim", 1), ("rtrim", 2)] {
        let b = budget.clone();
        conn.create_scalar_function(name, 2, flags, move |ctx| trim(ctx, &b, Sides(sides)))?;
    }
    let b = budget.clone();
    conn.create_scalar_function("unhex", 2, flags, move |ctx| unhex(ctx, &b))?;
    // The `LIKE` and `GLOB` operators call these. `PRAGMA
    // case_sensitive_like` would put SQLite's own back: the guest
    // connection's authorizer refuses it, and the offline connections run
    // no guest pragma.
    for (name, args, w) in [("like", 2, LIKE), ("like", 3, LIKE), ("glob", 2, GLOB)] {
        let b = budget.clone();
        conn.create_scalar_function(name, args, flags, move |ctx| like(ctx, &b, w, max_pattern))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turns::bounded;

    fn budget(turns: crate::LongTurns) -> Budget {
        Budget {
            deadline: Arc::default(),
            guest: Arc::new(GuestStops::new(turns)),
        }
    }

    /// With no turn free, a statement goes on while its event is short, and
    /// a host's always does. A long event's waits, here until its cut.
    #[test]
    fn a_short_event_needs_no_turn() {
        bounded(|| {
            let turns = crate::LongTurns::new(1);
            let _taken = turns.hold();
            let budget = budget(turns);
            let guest = &budget.guest;
            // Cut from the start: waiting ends at once, by a stop.
            guest.call.store(1, Ordering::Relaxed);
            guest.cut.store(1, Ordering::Relaxed);
            guest.cpu_deadline.store(u64::MAX / 2, Ordering::Relaxed);
            guest.long_from.store(u64::MAX, Ordering::Relaxed);
            assert!(budget.has_turn(), "it is short");
            guest.long_from.store(0, Ordering::Relaxed);
            assert!(!budget.has_turn(), "it is long");
            guest.cpu_deadline.store(0, Ordering::Relaxed);
            assert!(budget.has_turn(), "it is the host's");
        });
    }

    /// What a statement waited, on either clock, moves its limits.
    #[test]
    fn waiting_is_none_of_a_statements_own_time() {
        let budget = budget(crate::LongTurns::new(1));
        budget.waited(5, 7);
        assert_eq!(budget.deadline.load(Ordering::Relaxed), 0, "it had none");
        budget.deadline.store(100, Ordering::Relaxed);
        budget.guest.cpu_deadline.store(1_000, Ordering::Relaxed);
        budget.guest.waited_cpu.store(0, Ordering::Relaxed);
        budget.waited(5, 7);
        assert_eq!(budget.deadline.load(Ordering::Relaxed), 105);
        assert_eq!(budget.guest.cpu_deadline.load(Ordering::Relaxed), 1_007);
        assert_eq!(budget.guest.waited_cpu.load(Ordering::Relaxed), 7);
        // No limit stays none.
        budget.deadline.store(u64::MAX - 1, Ordering::Relaxed);
        budget.guest.cpu_deadline.store(u64::MAX, Ordering::Relaxed);
        budget.waited(5, 7);
        assert_eq!(budget.deadline.load(Ordering::Relaxed), u64::MAX);
        let cpu = budget.guest.cpu_deadline.load(Ordering::Relaxed);
        assert_eq!(cpu, u64::MAX);
    }

    /// A stop in one of the host's functions lasts too.
    #[test]
    fn a_functions_stop_lasts() {
        let budget = budget(crate::LongTurns::new(1));
        // The clock starts at its first reading.
        crate::db::clock_ms();
        budget.deadline.store(1, Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(3));
        let mut meter = Meter {
            budget: &budget,
            work: 0,
        };
        meter
            .charge(usize::try_from(WORK_PER_CHECK).unwrap())
            .unwrap_err();
        assert!(budget.guest.stopping.load(Ordering::Relaxed));
    }

    /// Reading a long set of characters to skip, for one of ASCII or not,
    /// counts against the budgets.
    #[test]
    fn a_long_skip_set_stops_at_the_budget() {
        let budget = budget(crate::LongTurns::new(1));
        let text = vec![b' '; usize::try_from(WORK_PER_CHECK).unwrap()];
        let read = |c| {
            let mut skip = SkipSet {
                text: &text,
                ascii: None,
            };
            let mut meter = Meter {
                budget: &budget,
                work: 0,
            };
            skip.contains(c, &mut meter)
        };
        assert!(read(32).unwrap());
        assert!(!read(0xE9).unwrap());
        budget.guest.cpu_deadline.store(1, Ordering::Relaxed);
        read(32).unwrap_err();
        read(0xE9).unwrap_err();
    }
}
