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
//! `0`. In this version nothing moves a range yet: splits and merges are the
//! record's next stages, so a map has one entry and [`Admin::setup`] with
//! more than one shard answers [`Error::NotBuilt`] once the map exists.
//!
//! The client offers three routes ([`Route`]); a wrong route costs calls,
//! never correctness. The key-value store on a map
//! (`kv::Client::on_map`, `kv::MappedShard`) is the first user.
// The routed loop's users (the key-value client) are actors; a front has
// the routes, the shape and the check.
#![cfg_attr(not(feature = "actor"), allow(dead_code))]
use crate::directory::{self, Map};
use crate::wire::{self, Reader, Writer};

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

/// Errors of the shard module, its client and its admin calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The point stayed refused (`closed`, or `moved` with no better map)
    /// for the whole retry time.
    Closed,
    /// The map exists, but reaching the asked shape needs a split, which
    /// this version does not have yet.
    NotBuilt(String),
    Forbidden,
    Conflict,
    Invalid(String),
    Storage(String),
    Call(String),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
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
            State::Serving => Answer::Serve,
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
    let (status, tag, n) = match answer {
        Answer::Serve => return None,
        Answer::Moved(v) => (409, MOVED, v),
        Answer::Closed(ms) => (503, CLOSED, ms),
    };
    let mut w = Writer::default();
    w.bytes(tag).u64(n);
    Some((status, w.finish()))
}
/// Reads a refusal from a shard's answer. A `409` or `503` without the
/// shard's tag (a key-value conflict, a host's own `503`) is not one.
pub(crate) fn parse_refusal(status: u16, body: &[u8]) -> Option<Answer> {
    let mut r = Reader::new(body);
    let tag = r.bytes()?;
    let n = r.u64()?;
    if !r.is_empty() {
        return None;
    }
    match (status, tag) {
        (409, MOVED) => Some(Answer::Moved(n)),
        (503, CLOSED) => Some(Answer::Closed(n)),
        _ => None,
    }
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
        if map_ok(&self.map) && class_ok(&self.class) && class_ok(&self.directory_class) {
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
    Refused(Answer),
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
/// sends the caller to the map at once, unless the map it holds is at or
/// above the refusal's version, when it counts as `closed`; a `closed` is
/// waited out (50 ms doubling to 800 ms, with jitter, at least the shard's
/// delay), then the map is read again, at most once per wait. Only a
/// shard's refusal is retried, never an attempt's error: a write whose call
/// failed may have applied.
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
    loop {
        let delay = match attempt(&target).map_err(Failure::Attempt)? {
            Reply::Served(t) => return Ok(t),
            Reply::Refused(Answer::Moved(n))
                if !just_read
                    && *route != Route::Directory
                    && known.is_none_or(|known| known < n) =>
            {
                let (t, v) = read(io, snapshot).map_err(fail)?;
                (target, known, just_read) = (t, Some(v), true);
                continue;
            }
            Reply::Refused(Answer::Moved(_) | Answer::Serve) => 0,
            Reply::Refused(Answer::Closed(ms)) => ms,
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
    /// Creates the map naming shard `0` (repeated, it changes nothing), and
    /// returns its entry count. A map that needs splits to reach `n` entries
    /// answers [`Error::NotBuilt`]: splits are not in this version.
    pub fn setup(&self, n: u64) -> Result<u64, Error> {
        self.names.validate()?;
        check_shape(n)?;
        let mut w = Writer::default();
        w.u64(n).bytes(self.names.directory_class.as_bytes());
        let r = wire::call(
            &self.names.keeper(),
            "POST",
            format!("{PREFIX}setup"),
            vec![],
            w.finish(),
        )
        .map_err(Error::Call)?;
        match r.status {
            200 => {
                let mut r = Reader::new(&r.body);
                let count = r.u64().ok_or_else(invalid)?;
                if !r.is_empty() {
                    return Err(invalid());
                }
                Ok(count)
            }
            400 => Err(invalid()),
            403 => Err(Error::Forbidden),
            409 => Err(Error::Conflict),
            501 => Err(Error::NotBuilt(
                String::from_utf8_lossy(&r.body).trim().to_owned(),
            )),
            s => Err(Error::Call(format!(
                "keeper answered {s}: {}",
                String::from_utf8_lossy(&r.body)
            ))),
        }
    }
    /// The published map.
    pub fn entries(&self) -> Result<Map, Error> {
        self.names.validate()?;
        Ok(directory::Client::new(self.names.directory()).entries()?)
    }
}

/// The shard side: the tables, the birth, the check of a request and the
/// keeper. For a store's own shard class; the key-value store's is
/// `kv::MappedShard`.
#[cfg(feature = "actor")]
pub mod node {
    use super::*;
    use crate::{Value, params, storage};

    /// Creates the tables, then writes the shard's first state if it has
    /// none: shard `0` owns `[0, 2^64)`, serving, at map version 1; any
    /// other shard owns nothing. The `born` row is written in the same
    /// transaction, so a later run (a new component version) never writes it
    /// again. Call from `on_init`.
    pub fn init() -> Result<(), Error> {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS wasmkeep_shard_ranges (lo BLOB PRIMARY KEY CHECK (length(lo) = 8), hi BLOB CHECK (hi IS NULL OR length(hi) = 8), state TEXT NOT NULL, version INTEGER NOT NULL)",
            &[],
        )?;
        storage::exec(
            "CREATE TABLE IF NOT EXISTS wasmkeep_shard_change (id INTEGER PRIMARY KEY CHECK (id = 1), op TEXT NOT NULL, role TEXT NOT NULL, lo BLOB, hi BLOB, peer TEXT, step TEXT NOT NULL, round INTEGER, have INTEGER, cursor BLOB, last_id BLOB, sealed INTEGER, closed_at INTEGER)",
            &[],
        )?;
        storage::exec(
            "CREATE TABLE IF NOT EXISTS wasmkeep_shard_delta (key BLOB PRIMARY KEY)",
            &[],
        )?;
        storage::exec(
            "CREATE TABLE IF NOT EXISTS wasmkeep_shard_meta (id INTEGER PRIMARY KEY CHECK (id = 1), born INTEGER NOT NULL, version INTEGER NOT NULL)",
            &[],
        )?;
        let me = crate::actors::self_address();
        let number = match Role::parse(&me.name)? {
            Role::Shard { number, .. } => Some(number),
            Role::Keeper { .. } => None,
        };
        storage::exec("BEGIN", &[])?;
        let result = (|| {
            let first = number == Some(0);
            let born = storage::exec(
                "INSERT OR IGNORE INTO wasmkeep_shard_meta (id, born, version) VALUES (1, ?1, ?2)",
                &params![
                    i64::try_from(crate::now_ms()).unwrap_or(i64::MAX),
                    i64::from(first)
                ],
            )?;
            if born == 1 && first {
                storage::exec(
                    "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, NULL, 'serving', 1)",
                    &params![0u64.to_be_bytes().to_vec()],
                )?;
            }
            storage::exec("COMMIT", &[])
        })();
        if result.is_err() {
            let _ = storage::exec("ROLLBACK", &[]);
        }
        result?;
        Ok(())
    }
    fn corrupt() -> Error {
        Error::Storage("invalid shard state".into())
    }
    fn point_of(v: Option<&Value>) -> Result<u64, Error> {
        Ok(u64::from_be_bytes(
            v.and_then(Value::as_bytes)
                .ok_or_else(corrupt)?
                .try_into()
                .map_err(|_| corrupt())?,
        ))
    }
    /// The shard's ranges and map version, from its database.
    pub fn ranges() -> Result<(Vec<Range>, u64), Error> {
        let rows = storage::query(
            "SELECT lo, hi, state, version FROM wasmkeep_shard_ranges ORDER BY lo",
            &[],
        )?;
        let mut ranges = Vec::new();
        for i in 0..rows.len() {
            let hi = match rows.get(i, "hi") {
                None | Some(Value::Null) => None,
                v => Some(point_of(v)?),
            };
            ranges.push(Range {
                lo: point_of(rows.get(i, "lo"))?,
                hi,
                state: rows
                    .get(i, "state")
                    .and_then(Value::as_str)
                    .and_then(State::parse)
                    .ok_or_else(corrupt)?,
                version: rows
                    .get(i, "version")
                    .and_then(Value::as_i64)
                    .and_then(|v| u64::try_from(v).ok())
                    .ok_or_else(corrupt)?,
            });
        }
        let meta = storage::query("SELECT version FROM wasmkeep_shard_meta WHERE id = 1", &[])?;
        let version = meta
            .get(0, "version")
            .and_then(Value::as_i64)
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(corrupt)?;
        Ok((ranges, version))
    }
    /// The check for one key's point, read from the database now: call it in
    /// the event that serves the request, before reading or writing the key.
    pub fn admit(point: u64) -> Result<Answer, Error> {
        let (ranges, version) = ranges()?;
        Ok(check(&ranges, version, point))
    }
    /// The ranges this shard serves now, for a listing.
    pub fn serving() -> Result<Vec<(u64, Option<u64>)>, Error> {
        Ok(ranges()?
            .0
            .into_iter()
            .filter(|r| r.state == State::Serving)
            .map(|r| (r.lo, r.hi))
            .collect())
    }
    /// The refusal to send for an answer, if it is one: `(status, body)`.
    pub fn refuse(answer: Answer) -> Option<(u16, Vec<u8>)> {
        refusal(answer)
    }
    /// The keeper's `setup`: creates the map naming shard `0` in the class's
    /// directory. Its only call is to the directory, which calls nobody.
    fn setup(class: &str, map: &str, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
        let mut r = Reader::new(body);
        let n = r.u64().ok_or_else(invalid)?;
        let directory_class =
            String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())?;
        if !r.is_empty() {
            return Err(invalid());
        }
        check_shape(n)?;
        let names = Names::new(class, map).with_directory_class(&directory_class);
        names.validate()?;
        let directory = directory::Client::new(names.directory());
        let created = match directory.create(&names.shard(0), &[]) {
            Ok(map) => map,
            Err(directory::Error::Conflict(_)) => return Err(Error::Conflict),
            Err(e) => return Err(e.into()),
        };
        let count = created.entries.len() as u64;
        if count < n {
            return Ok((
                501,
                format!(
                    "the map has {count} entries; reaching {n} needs a split, which this version does not have\n"
                )
                .into_bytes(),
            ));
        }
        let mut w = Writer::default();
        w.u64(count);
        Ok((200, w.finish()))
    }
    /// Serves the keeper's calls (`POST /wasmkeep-shard/v1/setup`) from an
    /// actor of the map. `None` if the request is not one of them.
    pub fn serve_keeper(op: &str, body: &[u8]) -> Option<(u16, Vec<u8>)> {
        let me = crate::actors::self_address();
        let Ok(Role::Keeper { map }) = Role::parse(&me.name) else {
            return None;
        };
        let result = match op {
            "setup" => setup(&me.class, &map, body),
            _ => return None,
        };
        Some(match result {
            Ok(r) => r,
            Err(Error::Forbidden) => (403, b"forbidden\n".to_vec()),
            Err(Error::Conflict) => (409, b"the map belongs to another actor\n".to_vec()),
            Err(Error::Invalid(m)) => (400, format!("{m}\n").into_bytes()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        })
    }
}

#[cfg(test)]
#[path = "shard/tests.rs"]
mod tests;
