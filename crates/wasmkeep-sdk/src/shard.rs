//! Sharding on the shared directory (ADR 0049), first stage (K1): the
//! shard's ownership check and the routed client.
//!
//! A **map** is a set of ranges of points (the directory's
//! [`point`](crate::directory::point) of a key) published in a directory
//! actor, and served by **shard** actors of one class:
//!
//! | Role | Address |
//! |---|---|
//! | shard `n` | `<shard class>/<map>.<n>` |
//! | keeper | `<shard class>/<map>` |
//! | directory | `<directory class>/shard:<map>` |
//!
//! **A shard serves only what its own database says.** Every request for a
//! key reads the shard's `ranges` rows in the same event, and is served only
//! if the key's point lies in a range whose state is `serving`. Otherwise it
//! is refused: `moved` (with the shard's map version) when no range of the
//! shard holds the point or the range is `aside`, `closed` (with a delay)
//! when the range is `closed` or `incoming`. Nothing is decided from memory
//! or from the caller's map, so a caller holding any map, however old,
//! reaches at most a refusal.
//!
//! Shard `0` is born owning `[0, 2^64)`; every other shard is born owning
//! nothing. The keeper's `setup` creates the directory's map naming shard
//! `0`; [`Admin::setup`] then splits until the map has the asked number of
//! entries.
//!
//! **A change** (a split or a merge, ADR 0049, section 5) moves one range
//! from a source shard to a target while the other ranges keep serving. It
//! is one row in the source's database, driven by the source's alarm, and
//! every step is repeatable: the grant from the keeper (one change per map
//! at a time), the paged copy, the fence (the range `closed`, flushed), the
//! last page and its seal, the directory's change as the commit point, the
//! target's activation, and the cleaning. Before the seal a change can be
//! cancelled, and it reopens by itself when its closed window outlasts its
//! budget. `check` and `repair` after a restore (section 9) are not in this
//! version.
//!
//! The client offers three routes ([`Route`]); a wrong route costs calls,
//! never correctness. The key-value store on a map
//! (`kv::Client::on_map`, `kv::MappedShard`) is the first user.
// The routed loop's users (the key-value client) are actors; a front has
// the routes, the shape and the check.
#![cfg_attr(not(feature = "actor"), allow(dead_code))]
use crate::directory::{self, Map};
use crate::wire::{self, Reader, Writer};

#[cfg_attr(not(feature = "actor"), allow(dead_code))]
pub(crate) const PREFIX: &str = "/wasmkeep-shard/v1/";
/// The largest `n` of [`Route::Shape`] and [`Admin::setup`]: the
/// directory's entry limit.
pub const MAX_SHAPE: u64 = directory::MAX_ENTRIES as u64;
/// The delay a shard names in a `closed` refusal, in milliseconds.
pub const CLOSED_DELAY_MS: u64 = 50;
/// How long the client waits out refusals before it reports
/// [`Error::Closed`], by default.
pub const RETRY_FOR_MS: u64 = 10_000;
const WAIT_FIRST_MS: u64 = 50;
const WAIT_MAX_MS: u64 = 800;
const MOVED: &[u8] = b"moved";
const CLOSED: &[u8] = b"closed";
/// The request header with which a caller asks a shard to name, in a
/// `409 moved`, the shard the range went to (the hint). Without it a shard
/// never writes the hint: a caller of an SDK before 0.16 reads any byte
/// after the version as a malformed refusal.
pub const HINT_HEADER: &str = "x-wasmkeep-shard-hint";
/// The request header in which the host says which incarnation of the
/// calling actor made the call (ADR 0049, amendment of 2026-12-22): it
/// changes when the caller is put back by `actor restore`.
pub const CALLER_INCARNATION_HEADER: &str = "x-wasmkeep-caller-incarnation";
/// The response header with which a shard names, on every key request it
/// served (never on a refusal), the map version of the range that served
/// it: the version of that range's last change, read from the shard's own
/// rows in the same event. A response header, not a byte of the `v1` body,
/// so a caller of any release ignores it; a shard before 0.16.1 sends none.
/// Outside the `x-wasmkeep-` range, which the host keeps for itself and
/// drops from an actor's answer to a call.
pub const VERSION_HEADER: &str = "wasmkeep-shard-version";

/// Errors of the shard module, its client and its admin calls. Match with a
/// last arm for the kinds to come.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The point stayed refused (`closed`, or `moved` with no better map)
    /// for the whole retry time.
    Closed,
    /// `setup` did not reach the asked shape in its time (a split was
    /// still running or was refused); run it again to continue.
    NotBuilt(String),
    /// The keeper holds a grant for another change, or the shard is in one.
    Busy(String),
    /// The change was refused (the caller does not own the entry, the
    /// change is sealed, there is none to cancel).
    Refused(String),
    /// The caller may not ask this: the shard's text, or empty.
    Forbidden(String),
    /// What the request was made for is not what is there any more, or is
    /// another's: the shard's text.
    Conflict(String),
    Invalid(String),
    Storage(String),
    Call(String),
    /// `repair` did nothing yet, or no more: these shards have rows that the map
    /// leaves behind. Export them, then run it with this list. The text, if any, is
    /// for the operator to read first: the map is older than the shards, and what
    /// brings it forward again loses nothing.
    #[cfg(feature = "actor")]
    Newer(Vec<Newer>, Option<String>),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("closed"),
            Self::Forbidden(m) if m.is_empty() => f.write_str("forbidden"),
            Self::NotBuilt(m)
            | Self::Forbidden(m)
            | Self::Conflict(m)
            | Self::Busy(m)
            | Self::Refused(m)
            | Self::Invalid(m)
            | Self::Storage(m)
            | Self::Call(m) => f.write_str(m),
            #[cfg(feature = "actor")]
            Self::Newer(list, first) => {
                let lines = list.iter().map(ToString::to_string).chain(first.clone());
                f.write_str(&lines.collect::<Vec<_>>().join("\n"))
            }
        }
    }
}
impl std::error::Error for Error {}
#[cfg(feature = "actor")]
impl From<crate::SqlError> for Error {
    fn from(e: crate::SqlError) -> Self {
        Self::Storage(e.to_string())
    }
}
impl From<directory::Error> for Error {
    fn from(e: directory::Error) -> Self {
        Self::Call(format!("directory: {e}"))
    }
}
fn invalid() -> Error {
    Error::Invalid("invalid shard request or reply".into())
}

/// The state of one of a shard's ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Served by this shard.
    Serving,
    /// Leaving this shard: refused while a change moves it.
    Closed,
    /// Arriving at this shard: refused until the change opens it.
    Incoming,
    /// Kept after a repair, never served.
    Aside,
}
impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Serving => "serving",
            Self::Closed => "closed",
            Self::Incoming => "incoming",
            Self::Aside => "aside",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "serving" => Self::Serving,
            "closed" => Self::Closed,
            "incoming" => Self::Incoming,
            "aside" => Self::Aside,
            _ => return None,
        })
    }
}
/// One row of a shard's `ranges` table. `hi = None` is 2^64.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Range {
    pub lo: u64,
    pub hi: Option<u64>,
    pub state: State,
    /// The map version of the range's last change.
    pub version: u64,
    /// A reopened or cancelled range, `serving` once the bucket holds that
    /// fact: refused (`closed`) until then.
    pub held: bool,
}
impl Range {
    pub fn contains(&self, point: u64) -> bool {
        self.lo <= point && self.hi.is_none_or(|hi| point < hi)
    }
}
/// A shard's answer for a point, from its own rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    Serve,
    /// `409 moved`, with the shard's map version.
    Moved(u64),
    /// `503 closed`, with a delay in milliseconds.
    Closed(u64),
}
/// The ownership check (ADR 0049, section 2): `ranges` are the shard's rows,
/// read in the same event as the request, and `version` the map version of
/// its last change. A point covered by more than one row (which the protocol
/// never writes) is not served.
pub fn check(ranges: &[Range], version: u64, point: u64) -> Answer {
    let mut holding = ranges.iter().filter(|r| r.contains(point));
    match (holding.next(), holding.next()) {
        (None, _) => Answer::Moved(version),
        (Some(_), Some(_)) => Answer::Closed(CLOSED_DELAY_MS),
        (Some(r), None) => match r.state {
            State::Serving if !r.held => Answer::Serve,
            State::Serving => Answer::Closed(CLOSED_DELAY_MS),
            State::Aside => Answer::Moved(version),
            State::Closed | State::Incoming => Answer::Closed(CLOSED_DELAY_MS),
        },
    }
}
/// Whether ranges served by the shards of a map cover every point exactly
/// once: the test a listing over every shard must pass.
pub fn covers_once(ranges: &[(u64, Option<u64>)]) -> bool {
    let mut sorted = ranges.to_vec();
    sorted.sort_by_key(|r| r.0);
    let mut next: Option<u64> = Some(0);
    for (lo, hi) in sorted {
        if next != Some(lo) || hi.is_some_and(|hi| hi <= lo) {
            return false;
        }
        next = hi;
    }
    next.is_none()
}

/// The refusal a shard sends for an [`Answer`] other than `Serve`.
pub(crate) fn refusal(answer: Answer) -> Option<(u16, Vec<u8>)> {
    refusal_with(answer, None)
}
/// [`refusal`], a `409 moved` naming the shard the range went to, `hint`.
pub(crate) fn refusal_with(answer: Answer, hint: Option<&str>) -> Option<(u16, Vec<u8>)> {
    let (status, tag, n) = match answer {
        Answer::Serve => return None,
        Answer::Moved(v) => (409, MOVED, v),
        Answer::Closed(ms) => (503, CLOSED, ms),
    };
    let mut w = Writer::default();
    w.bytes(tag).u64(n);
    if let (Answer::Moved(_), Some(hint)) = (answer, hint) {
        w.bytes(hint.as_bytes());
    }
    Some((status, w.finish()))
}
/// Reads a refusal from a shard's answer, with the hint of a `409 moved`
/// (the shard the range went to) when it carries one. A `409` or `503`
/// without the shard's tag (a key-value conflict, a host's own `503`) is
/// not one. Bytes after the fields this version knows are ignored, and a
/// hint that is empty, cut off or not text is no hint.
pub(crate) fn parse_refusal(status: u16, body: &[u8]) -> Option<(Answer, Option<String>)> {
    let mut r = Reader::new(body);
    let tag = r.bytes()?;
    let n = r.u64()?;
    match (status, tag) {
        (409, MOVED) => {
            let hint = r
                .bytes()
                .filter(|h| !h.is_empty())
                .and_then(|h| String::from_utf8(h.to_vec()).ok());
            Some((Answer::Moved(n), hint))
        }
        (503, CLOSED) => Some((Answer::Closed(n), None)),
        _ => None,
    }
}
/// Whether a caller goes to the shard a `409 moved` from `refused_by`
/// names: another shard of the same map. The hint is advice; that shard
/// checks its own rows as for any request.
pub(crate) fn follows_hint(names: &Names, refused_by: &str, hint: &str) -> bool {
    hint != refused_by && names.shard_number(hint).is_some()
}

/// One cut of `setup(n)`: the entry at `lo` gives `[at, hi)` to `shard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cut {
    pub lo: u64,
    pub at: u64,
    pub shard: u64,
}
fn check_shape(n: u64) -> Result<(), Error> {
    if (1..=MAX_SHAPE).contains(&n) {
        Ok(())
    } else {
        Err(invalid())
    }
}
/// The cuts `setup(n)` makes, in order: each splits the widest entry (the
/// lowest `lo` among equals) at its midpoint and gives the upper half to the
/// next shard number. A plain simulation of the rule; [`shape_shard`] is its
/// closed form.
pub fn shape_cuts(n: u64) -> Result<Vec<Cut>, Error> {
    check_shape(n)?;
    // (lo, hi as u128, shard), kept in `lo` order.
    let mut entries: Vec<(u64, u128)> = vec![(0, 1 << 64)];
    let mut cuts = Vec::new();
    for shard in 1..n {
        let i = (0..entries.len())
            .max_by(|a, b| {
                let width = |i: usize| entries[i].1 - u128::from(entries[i].0);
                width(*a)
                    .cmp(&width(*b))
                    .then_with(|| entries[*b].0.cmp(&entries[*a].0))
            })
            .ok_or_else(invalid)?;
        let (lo, hi) = entries[i];
        let at = u64::try_from((u128::from(lo) + hi) / 2).map_err(|_| invalid())?;
        entries[i].1 = u128::from(at);
        entries.insert(i + 1, (at, hi));
        cuts.push(Cut { lo, at, shard });
    }
    Ok(cuts)
}
/// The shard that owns `point` in the map `setup(n)` builds, computed from
/// `n` alone. After `2^j` entries all ranges have the same width, and cut
/// `2^j + i` halves the `i`-th of them, so the owner follows the point's
/// high bits down to the first range not cut.
pub fn shape_shard(n: u64, point: u64) -> Result<u64, Error> {
    check_shape(n)?;
    let mut owner = 0;
    for j in 0..63 {
        let i = if j == 0 { 0 } else { point >> (64 - j) };
        let cut = (1u64 << j) + i;
        if cut >= n {
            break;
        }
        if (point >> (63 - j)) & 1 == 1 {
            owner = cut;
        }
    }
    Ok(owner)
}

fn map_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 48
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}
fn class_ok(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && !s.contains('/') && !s.chars().any(char::is_control)
}
fn parse_number(s: &str) -> Option<u64> {
    let n: u64 = s.parse().ok()?;
    (n.to_string() == s && n <= i64::MAX as u64).then_some(n)
}
/// The addresses of one map's actors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Names {
    class: String,
    map: String,
    directory_class: String,
}
impl Names {
    /// A map of shards of `class`, published in the default `directory`
    /// class.
    pub fn new(class: &str, map: &str) -> Self {
        Self {
            class: class.into(),
            map: map.into(),
            directory_class: "directory".into(),
        }
    }
    pub fn with_directory_class(mut self, class: &str) -> Self {
        self.directory_class = class.into();
        self
    }
    pub fn validate(&self) -> Result<(), Error> {
        let classes = [&self.class, &self.directory_class];
        if map_ok(&self.map) && classes.iter().all(|c| class_ok(c)) {
            Ok(())
        } else {
            Err(invalid())
        }
    }
    pub fn map(&self) -> &str {
        &self.map
    }
    pub fn shard(&self, n: u64) -> String {
        format!("{}/{}.{n}", self.class, self.map)
    }
    pub fn keeper(&self) -> String {
        format!("{}/{}", self.class, self.map)
    }
    pub fn directory(&self) -> String {
        format!("{}/shard:{}", self.directory_class, self.map)
    }
    /// The one actor that checks and repairs this map: its class is `operator`
    /// ([`operator::MapOperator`]).
    pub fn operator(&self) -> String {
        format!("operator/{}", self.map)
    }
    /// The shard number of `address`, if it is a shard of this map.
    pub fn shard_number(&self, address: &str) -> Option<u64> {
        let rest = address
            .strip_prefix(self.class.as_str())?
            .strip_prefix('/')?
            .strip_prefix(self.map.as_str())?
            .strip_prefix('.')?;
        parse_number(rest)
    }
}
/// An actor's role in a map, read from its own name (the class is the
/// shard class for both).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    Shard { map: String, number: u64 },
    Keeper { map: String },
}
impl Role {
    pub fn parse(name: &str) -> Result<Self, Error> {
        match name.split_once('.') {
            Some((map, n)) if map_ok(map) => Ok(Self::Shard {
                map: map.into(),
                number: parse_number(n).ok_or_else(invalid)?,
            }),
            None if map_ok(name) => Ok(Self::Keeper { map: name.into() }),
            _ => Err(invalid()),
        }
    }
}

/// How a client finds the shard of a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// The map `setup(n)` builds, computed from `n` alone: one call while
    /// the map is in that shape; on a miss a `lookup`, then the shard.
    Shape(u64),
    /// [`Map::lookup`] on a copy, which the client replaces with the
    /// directory's `entries()` on a miss.
    Snapshot(Map),
    /// A `lookup` in the directory before every request.
    Directory,
}
/// What one attempt at a shard gave.
#[derive(Debug)]
pub(crate) enum Reply<T> {
    Served(T),
    /// A shard's refusal, with the hint of a `409 moved`.
    Refused(Answer, Option<String>),
}
/// Why a routed request did not get an answer.
#[derive(Debug)]
pub(crate) enum Failure<E> {
    /// The attempt's own error: not a refusal, never retried.
    Attempt(E),
    Shard(Error),
}
/// The client's surroundings, so its loop can be tested natively.
pub(crate) trait Io {
    fn now_ms(&mut self) -> u64;
    fn sleep_ms(&mut self, ms: u64);
    fn random(&mut self) -> u64;
    fn lookup(&mut self, point: u64) -> Result<(directory::Entry, u64), directory::Error>;
    fn entries(&mut self) -> Result<Map, directory::Error>;
}
/// The live [`Io`]: the host's clocks and randomness, the directory actor.
#[derive(Debug)]
pub(crate) struct Live(pub(crate) directory::Client);
impl Io for Live {
    fn now_ms(&mut self) -> u64 {
        crate::now_ms()
    }
    fn sleep_ms(&mut self, ms: u64) {
        crate::wasi::clocks::monotonic_clock::subscribe_duration(ms.saturating_mul(1_000_000))
            .block();
    }
    fn random(&mut self) -> u64 {
        crate::wasi::random::random::get_random_u64()
    }
    fn lookup(&mut self, point: u64) -> Result<(directory::Entry, u64), directory::Error> {
        self.0.lookup(point)
    }
    fn entries(&mut self) -> Result<Map, directory::Error> {
        self.0.entries()
    }
}
fn target_of(names: &Names, target: &str) -> Result<String, Error> {
    names
        .shard_number(target)
        .map(|_| target.to_owned())
        .ok_or_else(|| Error::Invalid(format!("the map names {target}, not a shard of it")))
}
/// The client's loop (ADR 0049, sections 6 and 7). `snapshot` is the
/// client's copy for [`Route::Snapshot`] (replaced on a miss). A `moved`
/// that names another shard of the map (the hint) sends the caller there
/// once per request, without reading the map; otherwise a `moved`
/// sends the caller to the map at once, unless the map it holds is at or
/// above the refusal's version, when it counts as `closed`; a `closed` is
/// waited out (50 ms doubling to 800 ms, with jitter, at least the shard's
/// delay), then the map is read again, at most once per wait. Only a
/// shard's refusal is retried, never an attempt's error: a write whose call
/// failed may have applied. No attempt after the first is sent once
/// `retry_for_ms` is spent, whatever led to it (a hint, a read of the map,
/// a wait): the request is then `Closed`.
pub(crate) fn routed<T, E, I: Io>(
    names: &Names,
    route: &Route,
    snapshot: &mut Option<Map>,
    point: u64,
    retry_for_ms: u64,
    io: &mut I,
    mut attempt: impl FnMut(&str) -> Result<Reply<T>, E>,
) -> Result<T, Failure<E>> {
    let fail = Failure::Shard;
    names.validate().map_err(fail)?;
    let deadline = io.now_ms().saturating_add(retry_for_ms);
    // Reads the map again and names the target with the version it holds.
    let read = |io: &mut I, snapshot: &mut Option<Map>| -> Result<(String, u64), Error> {
        if let Route::Snapshot(_) = route {
            let map = io.entries()?;
            let entry = map.lookup(point).ok_or_else(invalid)?;
            let found = (target_of(names, &entry.target)?, map.version);
            *snapshot = Some(map);
            Ok(found)
        } else {
            let (entry, version) = io.lookup(point)?;
            Ok((target_of(names, &entry.target)?, version))
        }
    };
    let (mut target, mut known) = match route {
        Route::Shape(n) => (names.shard(shape_shard(*n, point).map_err(fail)?), None),
        Route::Snapshot(_) => match snapshot.as_ref() {
            Some(map) => {
                let entry = map.lookup(point).ok_or_else(invalid).map_err(fail)?;
                (
                    target_of(names, &entry.target).map_err(fail)?,
                    Some(map.version),
                )
            }
            None => {
                let (t, v) = read(io, snapshot).map_err(fail)?;
                (t, Some(v))
            }
        },
        Route::Directory => {
            let (t, v) = read(io, snapshot).map_err(fail)?;
            (t, Some(v))
        }
    };
    let mut wait = WAIT_FIRST_MS;
    let mut just_read = false;
    let mut hinted = false;
    let mut first = true;
    loop {
        // The retry time bounds every attempt after the first.
        if !first && io.now_ms() >= deadline {
            return Err(fail(Error::Closed));
        }
        first = false;
        let delay = match attempt(&target).map_err(Failure::Attempt)? {
            Reply::Served(t) => return Ok(t),
            Reply::Refused(Answer::Moved(_), Some(hint))
                if !hinted && follows_hint(names, &target, &hint) =>
            {
                hinted = true;
                target = hint;
                continue;
            }
            Reply::Refused(Answer::Moved(n), _)
                if !just_read
                    && *route != Route::Directory
                    && known.is_none_or(|known| known < n) =>
            {
                let (t, v) = read(io, snapshot).map_err(fail)?;
                (target, known, just_read) = (t, Some(v), true);
                continue;
            }
            Reply::Refused(Answer::Moved(_) | Answer::Serve, _) => 0,
            Reply::Refused(Answer::Closed(ms), _) => ms,
        };
        let now = io.now_ms();
        if now >= deadline {
            return Err(fail(Error::Closed));
        }
        let jitter = io.random() % (wait / 2 + 1);
        let pause = (wait / 2 + jitter).max(delay.min(WAIT_MAX_MS));
        io.sleep_ms(pause.min(deadline - now));
        wait = wait.saturating_mul(2).min(WAIT_MAX_MS);
        let (t, v) = read(io, snapshot).map_err(fail)?;
        (target, known, just_read) = (t, Some(v), false);
    }
}

/// An operator's calls, or the app's own: sent to the map's keeper.
#[derive(Debug, Clone)]
pub struct Admin {
    names: Names,
}
impl Admin {
    /// The map `map` of the shard class `class`, published in the default
    /// `directory` class.
    pub fn new(class: &str, map: &str) -> Self {
        Self {
            names: Names::new(class, map),
        }
    }
    pub fn with_directory_class(mut self, class: &str) -> Self {
        self.names = self.names.with_directory_class(class);
        self
    }
    fn call(&self, address: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), Error> {
        let r = wire::call_known(address, "POST", format!("{PREFIX}{op}"), vec![], body)
            .map_err(Error::Call)?;
        Ok((r.status, r.body))
    }
    /// For a request that is sent again after a `503`, whatever became of it.
    #[cfg(feature = "actor")]
    fn ask(&self, address: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), Error> {
        let r = wire::call(address, "POST", format!("{PREFIX}{op}"), vec![], body)
            .map_err(Error::Call)?;
        Ok((r.status, r.body))
    }
    /// Creates the map naming shard `0` (repeated, it changes nothing), then
    /// splits one entry at a time, each the widest (the lowest `lo` among
    /// equals) at its midpoint, until the map has `n` entries; returns the
    /// entry count. The loop is the caller's: a split that does not finish
    /// in this call's time answers [`Error::NotBuilt`], and running `setup`
    /// again reads the map and continues.
    #[cfg(feature = "actor")]
    pub fn setup(&self, n: u64) -> Result<u64, Error> {
        self.names.validate()?;
        check_shape(n)?;
        let count = set_up(&self.names, n, |to, op, body| self.call(to, op, body))?;
        let deadline = crate::now_ms().saturating_add(SETUP_FOR_MS);
        let mut count = count;
        while count < n {
            // A change already running (this setup's own, from an earlier
            // call) is waited for first.
            let current = self.keeper_status()?.current;
            if let Some(g) = current {
                self.wait_until(g.op, deadline)?;
            } else {
                let map = self.entries()?;
                let (lo, at) = widest_cut(&map).ok_or_else(invalid)?;
                let op = self.split(lo, at)?;
                self.wait_until(op, deadline)?;
            }
            count = self.entries()?.entries.len() as u64;
            if crate::now_ms() >= deadline && count < n {
                break;
            }
        }
        if count < n {
            return Err(Error::NotBuilt(format!(
                "the map has {count} of {n} entries; run setup again"
            )));
        }
        if let Some(why) = operator::missing(&self.names) {
            eprintln!("warning: {why}");
        }
        Ok(count)
    }
    /// Asks the shard serving the entry at `lo` to give `[at, hi)` to a new
    /// shard; returns the keeper's `op` once the change is granted.
    #[cfg(feature = "actor")]
    pub fn split(&self, lo: u64, at: u64) -> Result<u64, Error> {
        let map = self.entries()?;
        let e = map
            .entries
            .iter()
            .find(|e| e.lo == lo)
            .ok_or_else(|| Error::Refused("the map has no entry at that lo".into()))?;
        if at <= lo || e.hi.is_some_and(|hi| at >= hi) {
            return Err(invalid());
        }
        let (source, hi) = (e.target.clone(), e.hi);
        self.start(&source, lo, hi, change::Kind::Split { at })
    }
    /// Asks the shard serving the entry at `lo` to give its whole range to
    /// its neighbour on `keep`'s side ([`Keep::Left`]: the entry before it);
    /// returns the keeper's `op` once the change is granted.
    #[cfg(feature = "actor")]
    pub fn merge(&self, lo: u64, keep: directory::Keep) -> Result<u64, Error> {
        let map = self.entries()?;
        let e = map
            .entries
            .iter()
            .find(|e| e.lo == lo)
            .ok_or_else(|| Error::Refused("the map has no entry at that lo".into()))?;
        let (source, hi) = (e.target.clone(), e.hi);
        self.start(&source, lo, hi, change::Kind::Merge { keep })
    }
    #[cfg(feature = "actor")]
    fn start(
        &self,
        source: &str,
        lo: u64,
        hi: Option<u64>,
        kind: change::Kind,
    ) -> Result<u64, Error> {
        target_of(&self.names, source)?;
        let mut w = Writer::default();
        change::Ask { lo, hi, kind }.encode(&mut w);
        let (status, body) = self.call(source, "start", w.finish())?;
        if status != 200 {
            return Err(answer_error(status, &body));
        }
        let mut r = Reader::new(&body);
        let request = r.bytes().ok_or_else(invalid)?.to_vec();
        let deadline = crate::now_ms().saturating_add(RETRY_FOR_MS);
        loop {
            let s = self.shard_status(source)?;
            if let Some(c) = &s.change
                && c.request == request
                && let Some(op) = c.op
            {
                return Ok(op);
            }
            if let Some((_, op, result)) = s.outcomes.iter().find(|o| o.0 == request) {
                return match op {
                    Some(op) if result == "done" => Ok(*op),
                    _ if result.starts_with("refused: busy") => Err(Error::Busy(result.clone())),
                    _ => Err(Error::Refused(result.clone())),
                };
            }
            if crate::now_ms() >= deadline {
                return Err(Error::Call("the change was not granted in time".into()));
            }
            pause(20);
        }
    }
    /// Waits until the change `op` has ended at the keeper, or `deadline`.
    #[cfg(feature = "actor")]
    fn wait_until(&self, op: u64, deadline: u64) -> Result<(), Error> {
        loop {
            let k = self.keeper_status()?;
            if k.current.as_ref().is_none_or(|g| g.op != op) {
                return Ok(());
            }
            if crate::now_ms() >= deadline {
                return Ok(());
            }
            pause(20);
        }
    }
    #[cfg(feature = "actor")]
    fn keeper_status(&self) -> Result<KeeperStatus, Error> {
        let (status, body) = self.call(&self.names.keeper(), "status", keeper::asks_all())?;
        if status != 200 {
            return Err(answer_error(status, &body));
        }
        KeeperStatus::decode(&body)
    }
    #[cfg(feature = "actor")]
    fn shard_status(&self, shard: &str) -> Result<ShardStatus, Error> {
        let (status, body) = self.call(shard, "status", vec![])?;
        if status != 200 {
            return Err(answer_error(status, &body));
        }
        ShardStatus::decode(&body)
    }
    /// What the keeper and the directory hold: the change in progress and
    /// the last 64 changes, and the published map. Two calls, neither to a
    /// shard, so it stays cheap to poll while the shards are loaded or one
    /// of them is copying a range. The two are read one after the other,
    /// so around a commit the keeper and the map can each be on either side
    /// of it. [`Admin::source`] adds the source's view of the change,
    /// [`Admin::status`] that and every shard's size.
    #[cfg(feature = "actor")]
    pub fn summary(&self) -> Result<Summary, Error> {
        self.names.validate()?;
        Ok(Summary {
            keeper: self.keeper_status()?,
            map: self.entries()?,
            auto: self.policy()?,
        })
    }
    /// The keeper's policy alone: one call, to the keeper. A keeper before
    /// 0.17 has no `policy` route and is read as off.
    #[cfg(feature = "actor")]
    pub fn policy(&self) -> Result<auto::AutoStatus, Error> {
        self.names.validate()?;
        let (status, body) = self.call(&self.names.keeper(), "policy", vec![])?;
        match status {
            200 => auto::AutoStatus::decode(&body),
            404 => Ok(auto::AutoStatus::off()),
            s => Err(answer_error(s, &body)),
        }
    }
    /// Gives the map a policy (ADR 0049, amendment of 2026-12-18): from now
    /// on its keeper reads every shard's size at each interval, and splits a
    /// shard above `split_above` or merges two small neighbours, one change
    /// at a time, as an operator would. It stops, and [`Admin::summary`]
    /// says why, rather than insist; only this call starts it again.
    ///
    /// Refused when the policy is out of its bounds, when a shard's store
    /// reports no size, or by a keeper before 0.17. A map with a policy is
    /// best reached by `Route::Snapshot` or `Route::Directory`: an automatic
    /// split takes ranges out of the `Shape(n)` family.
    #[cfg(feature = "actor")]
    pub fn auto(&self, policy: auto::Policy) -> Result<auto::AutoStatus, Error> {
        self.names.validate()?;
        policy.check().map_err(Error::Invalid)?;
        // The keeper calls no shard from a handler (A6): the size is checked
        // here, and the first reading stops on `no size` as the backstop.
        let map = self.entries()?;
        if let Some(e) = map.entries.first()
            && self.inspect(&e.target)?.size().is_none()
        {
            return Err(Error::Refused(format!(
                "{} reports no size: a map whose store counts no bytes cannot have a policy",
                e.target
            )));
        }
        // And names where to cut: a shard of an SDK before 0.17 has no
        // `middle` route, a store may name none.
        if let Some(e) = map.entries.first() {
            let (status, body) = self.call(&e.target, "middle", auto::encode_middle(e.lo, e.hi))?;
            if status == 404 || status == 501 {
                return Err(Error::Refused(format!(
                    "{} names no middle ({status} {}): its class runs an SDK before 0.17, or its store cannot split",
                    e.target,
                    String::from_utf8_lossy(&body).trim()
                )));
            }
        }
        self.send_auto(Some(&policy))
    }
    /// Turns the policy off. A change it started finishes, unless cancelled.
    #[cfg(feature = "actor")]
    pub fn auto_off(&self) -> Result<auto::AutoStatus, Error> {
        self.names.validate()?;
        self.send_auto(None)
    }
    #[cfg(feature = "actor")]
    fn send_auto(&self, policy: Option<&auto::Policy>) -> Result<auto::AutoStatus, Error> {
        let (status, body) = self.call(&self.names.keeper(), "auto", auto::encode_auto(policy))?;
        match status {
            200 => auto::AutoStatus::decode(&body),
            404 => Err(Error::Refused(
                "the keeper has no policy: its class runs an SDK before 0.17".into(),
            )),
            s => Err(answer_error(s, &body)),
        }
    }
    /// Clears the `aside` range of shard `shard` that starts at `lo` (#686,
    /// item 4), for a held map only: reopens it when the map names that
    /// shard for all of it, or deletes its rows when the map names other
    /// shards for all of it and `check` finds each part served once. A copy
    /// never opened (a target's, set aside with its change) is not reopened
    /// while another shard holds a range over it (#835). When both copies of
    /// a change are aside and the map names the target (0.19), the source's
    /// range can be reopened, then the target's copy dropped; a
    /// [`Admin::repair`] after it moves the range to the target.
    /// [`Admin::advice`] writes these calls out. Runs
    /// `check` first (with the bucket's highest shard number, as
    /// [`Admin::repair`]). Deleting is the one deletion outside a change:
    /// the rows of an `aside` range set aside because two shards took writes
    /// may be the only copy of some of them. So it is refused, with nothing
    /// deleted, when the range holds more rows than the count you give
    /// ([`auto::AsideHow::Drop`]). If it stops before the end, make the same
    /// call again.
    #[cfg(feature = "actor")]
    pub fn clear_aside(
        &self,
        highest: u64,
        shard: u64,
        lo: u64,
        how: auto::AsideHow,
    ) -> Result<(), Error> {
        let report = self.check(Some(highest))?;
        let (hi, how) = aside_decision(&self.names, &report, shard, lo, how)?;
        let me = self.names.shard(shard);
        let body = auto::encode_aside(
            lo,
            hi,
            &how,
            highest,
            &auto::servers(&report, shard, lo, hi),
        );
        let deadline = crate::now_ms().saturating_add(SETUP_FOR_MS);
        loop {
            let (status, answer) = self.ask(&me, "aside", body.clone())?;
            match status {
                200 if Reader::new(&answer).u64() == Some(1) => return Ok(()),
                200 => {}
                503 => pause(50),
                s => return Err(answer_error(s, &answer)),
            }
            if crate::now_ms() >= deadline {
                return Err(Error::NotBuilt(
                    "the range still holds rows; run it again".into(),
                ));
            }
        }
    }
    /// What to do about a report of [`Admin::check`] or [`Admin::repair`],
    /// in words, for the lines whose way out is a sequence of calls (0.19):
    /// a copy a target keeps, a range two shards hold and none serves, and
    /// what to do once the report is clean. Empty when there is nothing to
    /// add to the lines.
    #[cfg(feature = "actor")]
    pub fn advice(&self, report: &Report) -> Vec<String> {
        advice::advice(&self.names, report)
    }
    /// [`Admin::summary`] and the source's view of the change in progress
    /// (its step, closed time, reopenings, `delta`, `stalled`, pages): one
    /// call more, to the source, which answers between two events of the
    /// change (so it can wait for one page). No size is counted.
    #[cfg(feature = "actor")]
    pub fn source(&self) -> Result<SourceSummary, Error> {
        self.names.validate()?;
        let keeper = self.keeper_status()?;
        let source = match &keeper.current {
            Some(g) => Some(self.shard_status(&g.source)?),
            None => None,
        };
        Ok(SourceSummary {
            keeper,
            map: self.entries()?,
            source,
        })
    }
    /// The rows and bytes of each shard the map names, in the map's order:
    /// one call per shard, each of which counts its rows (a scan of its
    /// store). For an operator, not for a poller under load.
    #[cfg(feature = "actor")]
    pub fn sizes(&self) -> Result<Vec<ShardSize>, Error> {
        self.names.validate()?;
        Ok(self.sizes_of(&self.entries()?))
    }
    #[cfg(feature = "actor")]
    fn sizes_of(&self, map: &Map) -> Vec<ShardSize> {
        let mut shards: Vec<ShardSize> = Vec::new();
        for e in &map.entries {
            if shards.iter().any(|s| s.shard == e.target) {
                continue;
            }
            // A shard of an SDK before 0.16 has no `inspect`: no size.
            let size = self.inspect(&e.target).ok().and_then(|v| v.size());
            shards.push(ShardSize {
                shard: e.target.clone(),
                rows: size.map(|s| s.0),
                bytes: size.map(|s| s.1),
            });
        }
        shards
    }
    /// The keeper's view (the change in progress, the last 64 changes), the
    /// source's (its step, closed time, reopenings, `delta`, `stalled`), and
    /// the rows and bytes of each shard the map names: [`Admin::source`]
    /// and [`Admin::sizes`]. Every shard is asked, so a poller under load
    /// should call [`Admin::summary`] or [`Admin::source`].
    #[cfg(feature = "actor")]
    pub fn status(&self) -> Result<Status, Error> {
        let s = self.source()?;
        Ok(Status {
            keeper: s.keeper,
            source: s.source,
            shards: self.sizes_of(&s.map),
        })
    }
    #[cfg(feature = "actor")]
    fn inspect(&self, shard: &str) -> Result<ShardView, Error> {
        let (status, body) = self.call(shard, "inspect", vec![])?;
        if status != 200 {
            return Err(answer_error(status, &body));
        }
        ShardView::decode(&body)
    }
    /// After a restore (ADR 0049, section 9): reads shards `0` to `highest`
    /// (the highest shard number the bucket holds, from a listing of the
    /// shard class's actors: `wasmkeep actor list`), the keeper and the
    /// directory, and reports each range served by two shards, by none, held
    /// `incoming`, or held by a shard the directory does not name.
    /// [`Report::clean`] is never true without `highest`, or with a shard,
    /// the keeper or the directory silent. Reads only; a shard number above
    /// the real highest is created as an empty actor.
    #[cfg(feature = "actor")]
    pub fn check(&self, highest: Option<u64>) -> Result<Report, Error> {
        self.names.validate()?;
        if highest.is_some_and(|h| h > MAX_CHECKED) {
            return Err(Error::Invalid(format!(
                "check visits at most {MAX_CHECKED} shards"
            )));
        }
        let keeper = self.keeper_status().ok();
        let map = self.entries().ok();
        // Without the number, the shards the map names are read, and the
        // report says the inventory is unknown.
        let visit = highest.or_else(|| {
            map.as_ref().and_then(|m| {
                m.entries
                    .iter()
                    .filter_map(|e| self.names.shard_number(&e.target))
                    .max()
                    .filter(|n| *n <= MAX_CHECKED)
            })
        });
        // Sixteen at once: one that does not answer costs its batch the wait, not
        // each shard after it its own.
        let mut shards = Vec::new();
        let all: Vec<_> = visit.map_or(0..0, |h| 0..h.saturating_add(1)).collect();
        for some in all.chunks(16) {
            let ask = |n: &u64| {
                let r = crate::actors::Request {
                    method: "POST".into(),
                    path: format!("{PREFIX}inspect"),
                    headers: Vec::new(),
                    body: Vec::new(),
                };
                (self.names.shard(*n), r)
            };
            let calls: Vec<_> = some.iter().map(ask).collect();
            let read = |r: Result<crate::actors::Response, _>| {
                let r = r.ok().filter(|r| r.status == 200)?;
                ShardView::decode(&r.body).ok()
            };
            shards.extend(crate::calls::call_many(&calls).into_iter().map(read));
        }
        let lines = restore::analyze(&self.names, highest, &shards, keeper.as_ref(), map.as_ref());
        Ok(Report {
            highest,
            lines,
            shards,
            keeper,
            map,
        })
    }
    /// After a restore, with the map held (ADR 0049, section 9): `check`
    /// with `highest`, then the record's one rule, until the report is
    /// clean, with no change left to end (#835), or nothing more can be
    /// done by it. The directory decides who serves, rows travel only by the protocol (a move, the one change a
    /// held shard steps), and nothing is deleted outside it: of two copies
    /// it sets aside the one the directory does not name, and keeps an
    /// `incoming` range it cannot open. Returns the last report: what is
    /// left in it is the operator's. Refused without a complete report, or
    /// with a shard not held unless the report is clean (then it is
    /// returned and nothing changes); [`Error::NotBuilt`] when a move outlasts this
    /// call's time (run it again).
    #[cfg(feature = "actor")]
    pub fn repair(&self, highest: u64) -> Result<Report, Error> {
        self.repair_accepting(highest, &[])
    }
    /// [`Admin::repair`], once the rows that [`Error::Newer`] lists have been
    /// exported and compared: it goes on although the map leaves them behind,
    /// aside. A list that no longer speaks of what is there stops it again.
    #[cfg(feature = "actor")]
    pub fn repair_accepting(&self, highest: u64, accepted: &[Newer]) -> Result<Report, Error> {
        match self.repair_part(highest, accepted, &[])? {
            repair::End::Done(report) => Ok(*report),
            repair::End::Again { waits, .. } => Err(Error::NotBuilt(waits)),
        }
    }
    /// What one call has time for ([`repair::run_on`]).
    #[cfg(feature = "actor")]
    fn repair_part(
        &self,
        highest: u64,
        accepted: &[Newer],
        after: &[u8],
    ) -> Result<repair::End, Error> {
        self.names.validate()?;
        let mut io = LiveRepair {
            admin: self,
            highest,
            deadline: crate::now_ms().saturating_add(SETUP_FOR_MS),
        };
        repair::run_on(&self.names, &mut io, accepted, after)
    }
    /// Moves the boundary at the end of the entry at `lo` to `at`: a split
    /// and a merge, one after the other (`lo < at`, and `at` at most the next
    /// entry's end). Waits for each; returns once the entry at `lo` ends at
    /// `at` and the entry after it starts there. Run again, it reads the map
    /// and the keeper's last change and goes on ([`boundary_step`]);
    /// [`Error::NotBuilt`] if it did not finish in this call's time.
    #[cfg(feature = "actor")]
    pub fn move_boundary(&self, lo: u64, at: u64) -> Result<(), Error> {
        self.names.validate()?;
        let deadline = crate::now_ms().saturating_add(SETUP_FOR_MS);
        loop {
            let k = self.keeper_status()?;
            if let Some(g) = &k.current {
                self.wait_until(g.op, deadline)?;
            } else {
                let map = self.entries()?;
                let last = k
                    .changes
                    .iter()
                    .max_by_key(|g| g.op)
                    .map(|g| (g.source.as_str(), g.target.as_str()));
                let op = match boundary_step(&map, last, lo, at)? {
                    BoundaryStep::Done => return Ok(()),
                    BoundaryStep::Split { lo, at } => self.split(lo, at)?,
                    BoundaryStep::Merge { lo, keep } => self.merge(lo, keep)?,
                };
                self.wait_until(op, deadline)?;
            }
            if crate::now_ms() >= deadline {
                return Err(Error::NotBuilt(
                    "the boundary is still moving; run move_boundary again".into(),
                ));
            }
        }
    }
    /// Cancels the change `op` (what [`Admin::split`] or [`Admin::merge`]
    /// answered, or [`Admin::status`] says), if the source has not seen its seal;
    /// `false` if it is not in progress. After an error it is not known whether
    /// the change is cancelled: call it again.
    #[cfg(feature = "actor")]
    pub fn cancel(&self, op: u64) -> Result<bool, Error> {
        let Some(g) = self.keeper_status()?.current.filter(|g| g.op == op) else {
            return Ok(false);
        };
        let mut w = Writer::default();
        w.u64(g.op).bytes(b"");
        let (status, body) = self.call(&g.source, "cancel", w.finish())?;
        match status {
            200 => Ok(true),
            s => Err(answer_error(s, &body)),
        }
    }
    /// The published map.
    pub fn entries(&self) -> Result<Map, Error> {
        self.names.validate()?;
        Ok(directory::Client::new(self.names.directory()).entries()?)
    }
}

/// What `Admin::clear_aside` sends for the `aside` range of `shard` at `lo`,
/// decided from `check`'s report: the range's end and the call, or why it
/// is refused. A pure function of the report, tested on the model.
#[cfg(feature = "actor")]
pub(crate) fn aside_decision(
    names: &Names,
    report: &restore::Report,
    shard: u64,
    lo: u64,
    how: auto::AsideHow,
) -> Result<(Option<u64>, auto::AsideHow), Error> {
    let Some((hi, rows)) = report.lines.iter().find_map(|l| match l {
        Line::Aside {
            shard: s,
            lo: l,
            hi,
            rows,
        } if *s == shard && *l == lo => Some((*hi, *rows)),
        _ => None,
    }) else {
        return Err(Error::Refused("check finds no such aside range".into()));
    };
    let map = report
        .map
        .clone()
        .ok_or_else(|| Error::Refused("no map".into()))?;
    let me = names.shard(shard);
    let over: Vec<&directory::Entry> = map
        .entries
        .iter()
        .filter(|e| e.lo < hi.unwrap_or(u64::MAX) && lo < e.hi.unwrap_or(u64::MAX))
        .collect();
    let end = |h: Option<u64>| h.map_or(u128::from(u64::MAX) + 1, u128::from);
    let overlaps = |a: u64, b: Option<u64>| u128::from(a) < end(hi) && u128::from(lo) < end(b);
    // Whether shard `n` serves all of `[a, b)`, by its own ranges.
    let serves = |n: u64, a: u64, b: Option<u64>| -> bool {
        let Some(Some(v)) = report.shards.get(n as usize) else {
            return false;
        };
        let mut ranges: Vec<&restore::RangeView> = v
            .ranges
            .iter()
            .filter(|r| r.state == State::Serving)
            .collect();
        ranges.sort_by_key(|r| r.lo);
        let mut at = u128::from(a);
        for r in ranges {
            if u128::from(r.lo) <= at && at < end(r.hi) {
                at = end(r.hi);
            }
        }
        at >= end(b)
    };
    // Version 0: a target's incoming copy, set aside before it was opened.
    let never_opened = report
        .shards
        .get(shard as usize)
        .and_then(Option::as_ref)
        .and_then(|v| {
            v.ranges
                .iter()
                .find(|r| r.state == State::Aside && r.lo == lo)
        })
        .is_some_and(|r| r.version == 0);
    let how = match how {
        auto::AsideHow::Reopen => {
            // The rules below look for other copies of the range: a shard
            // that did not answer could hold one.
            if let Some(l) = repair::incomplete(report) {
                return Err(Error::Refused(format!(
                    "check is not complete ({l}): reopening needs every shard, \
                     the keeper and the map"
                )));
            }
            // Nobody else serves any of it: reopened, it is served once.
            let elsewhere = report.shards.iter().enumerate().any(|(n, v)| {
                n as u64 != shard
                    && v.as_ref().is_some_and(|v| {
                        v.ranges
                            .iter()
                            .any(|r| r.state == State::Serving && overlaps(r.lo, r.hi))
                    })
            });
            if elsewhere {
                return Err(Error::Refused(
                    "another shard already serves part of the range".into(),
                ));
            }
            // A copy never opened (version 0, a target's incoming copy set
            // aside) lacks what its source never sent it (#835): reopened
            // while another shard holds a range over it, in any state, it
            // would serve without rows only that one holds. It may be
            // reopened once it is the only copy.
            let other = report.shards.iter().enumerate().find(|(n, v)| {
                *n as u64 != shard
                    && v.as_ref()
                        .is_some_and(|v| v.ranges.iter().any(|r| overlaps(r.lo, r.hi)))
            });
            if never_opened && let Some((n, _)) = other {
                return Err(Error::Refused(format!(
                    "the range was never opened on {me}, and {} holds a range over it: \
                     reopen or export that copy first",
                    names.shard(n as u64)
                )));
            }
            // The map gives the range to a shard that holds nothing of it, or
            // a copy that was never opened: that copy is not complete, this
            // one is (as of this shard's restore point). Reopened here and the
            // other dropped, a repair moves the range to where the map says
            // (0.19).
            let named = over.iter().all(|e| e.target == me);
            let only_unopened = report.shards.iter().enumerate().all(|(n, v)| {
                n as u64 == shard
                    || v.as_ref().is_some_and(|v| {
                        v.ranges
                            .iter()
                            .filter(|r| overlaps(r.lo, r.hi))
                            .all(|r| r.state == State::Aside && r.version == 0)
                    })
            });
            if !named && !only_unopened {
                return Err(Error::Refused(
                    "the map does not name that shard for all of the range".into(),
                ));
            }
            auto::AsideHow::Reopen
        }
        auto::AsideHow::Drop { rows: seen, of } => {
            // The rows that the operator saw, on the shard that had them.
            let view = report.shards.get(shard as usize).and_then(Option::as_ref);
            let now = view.and_then(|v| v.incarnation.clone());
            if now.as_ref().is_some_and(|now| *now != of) {
                return Err(Error::Refused(format!(
                    "{me} was put back since its rows were read ({of:?} then, {} now): \
                     look at them and export them again",
                    now.unwrap_or_default(),
                )));
            }

            // A copy never opened, beside another shard that serves all of
            // the range though the map does not name it (reopened above):
            // the one line that blocks is that one.
            let beside = never_opened
                && repair::incomplete(report).is_none()
                && report
                    .lines
                    .iter()
                    .filter(|l| l.blocks())
                    .all(|l| matches!(l, Line::Unnamed { lo, hi, .. } if overlaps(*lo, *hi)))
                && (0..report.shards.len() as u64).any(|n| n != shard && serves(n, lo, hi));
            // Otherwise no line that blocks, and every part of the range
            // served by the shard the map names there. Or the rows keep out a
            // change that brings the range here: its source has it whole, as
            // of its own last restore, until the change has opened. What the
            // rows here have beyond that is in the operator's export, as for
            // any range dropped. Nothing else blocks then, but that this
            // source still serves the range while it copies, or that the keeper does
            // not know a change which a repair has taken on.
            let brings = |v: &restore::ShardView, a: u64, b: Option<u64>| {
                v.change.as_ref().is_some_and(|c| {
                    c.source
                        && c.peer == me
                        && matches!(&*c.step, "copying" | "closed" | "sealed" | "committed")
                        && c.lo <= a
                        && end(b) <= end(c.hi)
                })
            };
            let brought = |a: u64, b: Option<u64>| {
                let mut views = report.shards.iter().flatten();
                views.any(|v| brings(v, a, b))
            };
            let kept_out = |l: &Line| matches!(l, Line::Blocked { shard: s, .. } if *s == shard);
            let taken_on = |v: &restore::ShardView| {
                v.change.as_ref().is_some_and(|c| c.kind == "move") && brings(v, lo, hi)
            };
            let its_source = |l: &Line| match l {
                Line::Unnamed { shard, lo, hi, .. } => {
                    let view = report.shards.get(*shard as usize);
                    let view = view.and_then(Option::as_ref);
                    view.is_some_and(|v| brings(v, *lo, *hi))
                }
                // Taken on by a repair for a keeper that does not know it: it
                // goes on without a grant once the rows have gone, and until
                // then no repair can end it.
                Line::Ungranted { shard, .. } => {
                    let view = report.shards.get(*shard as usize);
                    view.and_then(Option::as_ref).is_some_and(taken_on)
                }
                // It ends a grant that nobody is in only after that.
                Line::Grant { .. } => report.shards.iter().flatten().any(taken_on),
                _ => false,
            };
            let mut blocks = report.lines.iter().filter(|l| l.blocks());
            let only_out =
                report.lines.iter().any(kept_out) && blocks.all(|l| kept_out(l) || its_source(l));
            if !beside && !only_out && !report.clean() {
                return Err(Error::Refused(
                    "check is not clean: drop an aside range only from a clean map".into(),
                ));
            }
            let covered = over.iter().all(|e| {
                let a = e.lo.max(lo);
                let b = match (e.hi, hi) {
                    (Some(x), Some(y)) => Some(x.min(y)),
                    (x, None) => x,
                    (None, y) => y,
                };
                let named = names.shard_number(&e.target);
                let served = e.target != me && named.is_some_and(|n| serves(n, a, b));
                served || (only_out && brought(a, b))
            });
            if !beside && (over.is_empty() || !covered) {
                return Err(Error::Refused(
                    "another shard does not serve all of the range".into(),
                ));
            }
            let now = rows.ok_or_else(|| {
                Error::Refused("the store does not count the range's rows".into())
            })?;
            // More than the operator saw: some were never looked at. Fewer
            // goes on, since a drop that stopped half way leaves fewer, and
            // the same call must be able to finish it.
            if now > seen {
                return Err(Error::Refused(auto::more_rows(now, seen)));
            }
            // What `check` counted just now: the shard refuses rows that
            // came since.
            auto::AsideHow::Drop { rows: now, of }
        }
    };
    Ok((hi, how))
}

#[cfg(feature = "actor")]
mod advice;
#[cfg(feature = "actor")]
pub mod auto;
#[cfg(feature = "actor")]
mod change;
#[cfg(feature = "actor")]
mod incarnation;
#[cfg(feature = "actor")]
mod keeper;
#[cfg(feature = "actor")]
pub(crate) mod life;
#[cfg(feature = "actor")]
mod newer;
#[cfg(feature = "actor")]
pub mod node;
#[cfg(feature = "actor")]
pub mod operator;
#[cfg(feature = "actor")]
mod repair;
#[cfg(feature = "actor")]
mod restore;
#[cfg(feature = "actor")]
mod serve;
#[cfg(feature = "actor")]
pub use repair::{RepairStep, plan as repair_plan};
/// [`Admin::repair`]'s loop on the host.
#[cfg(feature = "actor")]
struct LiveRepair<'a> {
    admin: &'a Admin,
    highest: u64,
    deadline: u64,
}
#[cfg(feature = "actor")]
impl LiveRepair<'_> {
    /// A question to a shard, until it answers or the time is out.
    fn asks(&self, to: &str, op: &str, body: &[u8]) -> Result<Vec<u8>, Error> {
        loop {
            match self.admin.ask(to, op, body.to_vec())? {
                (200, answer) => return Ok(answer),
                (503, _) if crate::now_ms() < self.deadline => pause(50),
                (s, answer) => return Err(answer_error(s, &answer)),
            }
        }
    }
}
#[cfg(feature = "actor")]
impl repair::RepairIo for LiveRepair<'_> {
    fn report(&mut self) -> Result<Report, Error> {
        self.admin.check(Some(self.highest))
    }
    fn apply(&mut self, step: &RepairStep, of: Option<&str>) -> Result<(), Error> {
        let names = &self.admin.names;
        let (to, op, body) = match step {
            RepairStep::Raise { op, shard, read } => {
                let raise = repair::Raise {
                    op: *op,
                    shard: *shard,
                    read: read.clone(),
                };
                (names.keeper(), "raise", raise.encode())
            }
            RepairStep::Abandon { op } => {
                let mut w = Writer::default();
                w.u64(*op);
                (names.keeper(), "abandon", w.finish())
            }
            s => (
                names.shard(repair::step_shard(s).ok_or_else(invalid)?),
                "repair",
                repair::encode_step_of(s, of).ok_or_else(invalid)?,
            ),
        };
        let (status, body) = self.admin.call(&to, op, body)?;
        if status == 200 {
            Ok(())
        } else {
            Err(answer_error(status, &body))
        }
    }
    fn accept(&mut self, list: &[Newer]) -> Result<(), Error> {
        let mut w = Writer::default();
        newer::put(&mut w, list);
        let keeper = self.admin.names.keeper();
        match self.admin.call(&keeper, "accept-exactly", w.finish())? {
            // A keeper before 0.20 keeps no list: the next repair shows it again.
            (200 | 404, _) => Ok(()),
            (s, answer) => Err(answer_error(s, &answer)),
        }
    }
    fn newer(
        &mut self,
        report: &Report,
        steps: Option<&[RepairStep]>,
        known: &[Newer],
    ) -> Result<Vec<Newer>, Error> {
        let known = (known, crate::now_ms());
        let names = &self.admin.names;
        newer::list(names, report, steps, known, &mut |to, op, body| {
            self.asks(to, op, &body)
        })
    }
    fn between(
        &mut self,
        report: &Report,
        shards: (u64, u64),
        range: (u64, Option<u64>),
    ) -> Result<Option<Newer>, Error> {
        let (names, now) = (&self.admin.names, crate::now_ms());
        let ask = &mut |to: &str, op: &str, body: Vec<u8>| self.asks(to, op, &body);
        newer::between(names, report, shards, range, now, ask)
    }
    fn wait(&mut self) -> bool {
        pause(50);
        self.time()
    }
    fn time(&mut self) -> bool {
        crate::now_ms() < self.deadline
    }
}
/// The policy's tables' form, for the schema module's tests.
#[cfg(all(test, feature = "actor"))]
pub(crate) use auto::PATTERN as AUTO_PATTERN;
#[cfg(feature = "actor")]
pub use auto::{AsideHow, AutoState, AutoStatus, Policy};
#[cfg(feature = "actor")]
pub use change::{
    Action, Ask, CLEAN_ROWS, ChangeRow, ChangeStatus, Kind, PAGE_BYTES, PAGE_GAP_FACTOR,
    PAGE_GAP_MAX_MS, PAGE_GAP_MIN_MS, PAGE_ROWS, Page, PageDecision, Progress, ShardStatus, Side,
    Step, WALKED, next_action, older_round, page_decision, page_gap, retry,
};
#[cfg(feature = "actor")]
pub(crate) use incarnation::{CopyMark, Heard};
#[cfg(feature = "actor")]
pub use incarnation::{Incarnation, Incarnations};
/// The keeper's tables' form, for the schema module's tests.
#[cfg(all(test, feature = "actor"))]
pub(crate) use keeper::PATTERN as KEEPER_PATTERN;
#[cfg(feature = "actor")]
pub use keeper::{Granted, KeeperStatus};
#[cfg(feature = "actor")]
pub use newer::{How, KEYS, Key, Newer};
#[cfg(feature = "actor")]
pub use restore::{ChangeView, Line, RangeView, Report, ShardView, analyze};

/// How long one `setup` call splits before it answers `NotBuilt`.
#[cfg(feature = "actor")]
const SETUP_FOR_MS: u64 = 20_000;
/// The most shards [`Admin::check`] visits.
#[cfg(feature = "actor")]
const MAX_CHECKED: u64 = 65_535;
/// What [`Admin::status`] reports.
#[cfg(feature = "actor")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub keeper: KeeperStatus,
    /// The source's status of the change in progress.
    pub source: Option<ShardStatus>,
    /// Each shard the map names, in the map's order, with its rows and
    /// their bytes (`None`: the shard did not answer, or its store does not
    /// count).
    pub shards: Vec<ShardSize>,
}
/// What [`Admin::summary`] reports.
#[cfg(feature = "actor")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub keeper: KeeperStatus,
    /// The published map.
    pub map: Map,
    /// The keeper's policy (ADR 0049, amendment of 2026-12-18): off, on
    /// with what its last reading found, or stopped with the reason. A
    /// keeper before 0.17 is read as off.
    pub auto: auto::AutoStatus,
}
/// What [`Admin::source`] reports.
#[cfg(feature = "actor")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceSummary {
    pub keeper: KeeperStatus,
    /// The published map.
    pub map: Map,
    /// The source's status of the change in progress.
    pub source: Option<ShardStatus>,
}
/// A shard's size, as [`Admin::sizes`] and [`Admin::status`] report it.
#[cfg(feature = "actor")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardSize {
    pub shard: String,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
}
/// The next step of [`Admin::move_boundary`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryStep {
    Done,
    Split { lo: u64, at: u64 },
    Merge { lo: u64, keep: directory::Keep },
}
/// The next step of moving the boundary at the end of the entry at `lo` to
/// `at`, from the map and the keeper's last change (`last_source`,
/// `last_target`: its source and target addresses). Moving it left is a
/// split of the entry at `at`, then a merge of the new entry into its right
/// neighbour; moving it right is a split of the next entry at `at`, then a
/// merge of its lower part into the entry at `lo`. After the first half of
/// a left move the map looks like a plain split; it is told apart by the
/// keeper's last change (the entry at `lo`'s shard gave the entry at `at`
/// its range) and by a right neighbour of the entry at `at`. So a
/// `move_boundary` run just after a plain split by the same shard at the
/// same point reads as its own first half and merges.
pub fn boundary_step(
    map: &Map,
    last: Option<(&str, &str)>,
    lo: u64,
    at: u64,
) -> Result<BoundaryStep, Error> {
    let i = map
        .entries
        .iter()
        .position(|e| e.lo == lo)
        .ok_or_else(|| Error::Refused("the map has no entry at that lo".into()))?;
    let e = &map.entries[i];
    let Some(b) = e.hi else {
        return Err(Error::Invalid(
            "the last entry has no boundary after it".into(),
        ));
    };
    let next = map.entries.get(i + 1).ok_or_else(invalid)?;
    if at <= lo || next.hi.is_some_and(|h| at > h) {
        return Err(Error::Invalid(
            "at must lie above lo and at most at the next entry's end".into(),
        ));
    }
    Ok(if at == b {
        let pending = last.is_some_and(|(s, t)| s == e.target && t == next.target)
            && map.entries.get(i + 2).is_some();
        if pending {
            BoundaryStep::Merge {
                lo: at,
                keep: directory::Keep::Right,
            }
        } else {
            BoundaryStep::Done
        }
    } else if at < b {
        BoundaryStep::Split { lo, at }
    } else if next.hi == Some(at) {
        BoundaryStep::Merge {
            lo: b,
            keep: directory::Keep::Left,
        }
    } else {
        BoundaryStep::Split { lo: b, at }
    })
}
#[cfg(feature = "actor")]
fn pause(ms: u64) {
    crate::wasi::clocks::monotonic_clock::subscribe_duration(ms.saturating_mul(1_000_000)).block();
}
/// Has the keeper set the map up, and answers its entry count. A keeper that has
/// no map yet, over one that looks new, wants to know from the first shard
/// whether it has lived (ADR 0058, section 4): asked from here, since the keeper
/// and that shard would wait for each other.
#[cfg(feature = "actor")]
fn set_up(
    names: &Names,
    n: u64,
    mut call: impl FnMut(&str, &str, Vec<u8>) -> Result<(u16, Vec<u8>), Error>,
) -> Result<u64, Error> {
    let body = |lived: Option<bool>| {
        let mut w = Writer::default();
        w.u64(n).bytes(names.directory_class.as_bytes());
        if let Some(lived) = lived {
            w.u64(u64::from(lived));
        }
        w.finish()
    };
    let mut answer = call(&names.keeper(), "setup", body(None))?;
    if answer.0 == 409 && answer.1.starts_with(keeper::ASK_FIRST_SHARD.as_bytes()) {
        let lived = match call(&names.shard(0), "lived", Vec::new())? {
            (200, said) => Reader::new(&said).u64().ok_or_else(invalid)? != 0,
            // One of code from before the question: not known.
            (404, _) => true,
            (s, said) => return Err(answer_error(s, &said)),
        };
        answer = call(&names.keeper(), "setup", body(Some(lived)))?;
    }
    match answer {
        (200, body) => Reader::new(&body).u64().ok_or_else(invalid),
        (s, body) => Err(answer_error(s, &body)),
    }
}
pub(crate) fn answer_error(status: u16, body: &[u8]) -> Error {
    let text = String::from_utf8_lossy(body).trim().to_owned();
    match status {
        400 => Error::Invalid(text),
        403 => Error::Forbidden(text),
        409 if text.starts_with("busy") => Error::Busy(text),
        409 if text.starts_with("conflict") => Error::Conflict(text),
        409 => Error::Refused(text),
        s => Error::Call(format!("answered {s}: {text}")),
    }
}
/// The next cut of `setup`'s rule on `map`: the widest entry (the lowest
/// `lo` among equals) at its midpoint.
pub fn widest_cut(map: &Map) -> Option<(u64, u64)> {
    let width = |e: &directory::Entry| e.hi.map_or(1u128 << 64, u128::from) - u128::from(e.lo);
    let e = map
        .entries
        .iter()
        .filter(|e| width(e) >= 2)
        .max_by(|a, b| width(a).cmp(&width(b)).then_with(|| b.lo.cmp(&a.lo)))?;
    let hi = e.hi.map_or(1u128 << 64, u128::from);
    Some((e.lo, u64::try_from((u128::from(e.lo) + hi) / 2).ok()?))
}

#[cfg(test)]
#[path = "shard/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "shard/model.rs"]
mod model;
