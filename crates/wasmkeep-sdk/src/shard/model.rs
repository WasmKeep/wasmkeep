//! The model test of ADR 0049's changes (K2, K3): the SDK's own code (the
//! key-value requests, the source's alarm, the target's and the keeper's
//! handlers) over an in-memory world of actors, each with a live database
//! and the bucket's copy of it, a directory, calls that are lost, answered
//! late or never answered, and kills at every storage call or call of an
//! actor. After every event: at most one shard serves any point. At the end:
//! every key served by exactly one shard, no acknowledged write lost, none
//! doubled, nothing left outside the ranges a shard serves.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::node::{self, Config, Db, Dir, Env, Me};
use super::*;
use crate::Value;
use crate::kv::mapped::{self, KeyOp};
use crate::kv::{Expect, KvStore, PutOptions};
use rusqlite::Connection;
use rusqlite::types::Value as Sv;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};

#[path = "model_gated.rs"]
mod gated;

// Give each schedule its own nextest case in both modes.
macro_rules! also_gated {
    ($($(#[$attr:meta])* $name:ident),* $(,)?) => {
        mod with_gate {
            $(
                $(#[$attr])*
                #[test]
                fn $name() {
                    use crate::shard::model::gated;
                    gated::run(gated::Mode::Gated, super::$name);
                }
            )*
        }
    };
}

const KEEPER: &str = "kv/m";
const DRIVER: &str = "driver/main";
const SHARDS: u64 = 6;
fn shard(n: u64) -> String {
    format!("kv/m.{n}")
}

pub(super) struct Rng(u64);
impl Rng {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }
    pub(super) fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn chance(&mut self, p: f64) -> bool {
        #[allow(clippy::cast_precision_loss)]
        let x = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        p > 0.0 && x < p
    }
}

/// What happens to one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Drawn from the probabilities.
    Random,
    Deliver,
    /// Never reaches the callee.
    LostBefore,
    /// Runs at the callee; the answer is lost.
    LostAfter,
    /// Times out at the caller and runs at the callee later.
    Late,
    /// The map changes under the keeper (a foreign change, as after a
    /// restore), then the call is delivered.
    BumpThenDeliver,
    /// Every late call runs first, then this one.
    LateFirst,
    /// Never reaches the callee; the caller gets this answer.
    Answer(u16, &'static str),
    /// Runs at the callee; its `inspect` answer comes back with no sizes
    /// (a store that does not count).
    NoSizes,
    /// Runs now, and again later: an exact duplicate.
    Duplicate,
}
#[derive(Debug, Clone, Copy, Default)]
struct Probs {
    kill: f64,
    lost_before: f64,
    lost_after: f64,
    late: f64,
    /// A background upload after a commit (an unflushed commit survives).
    upload: f64,
    /// `storage.flush` answers `still uploading`.
    uploading: f64,
    alarm_lost: f64,
    duplicate: f64,
}
type Script = Box<dyn FnMut(&str, &str, &str, &[u8]) -> Fate>;
struct Faults {
    on: bool,
    rng: Rng,
    p: Probs,
    kill_at: Option<(String, u64)>,
    ops: BTreeMap<String, u64>,
    kills: u64,
    script: Option<Script>,
}
/// A call that timed out at its caller: `(from, to, op, body)`, and the
/// caller's incarnation as it left.
type LateCall = (String, String, String, Vec<u8>, Incarnations);
type Snapshot = Vec<(String, Option<(String, Vec<Vec<Sv>>)>)>;
struct Actor {
    gate: gated::Gate,
    conn: Connection,
    bucket: Snapshot,
    /// Uploads so far: a write before an upload is in the bucket, unless a
    /// takeover (counted in `restarts`) came between them.
    uploads: u64,
    restarts: u64,
    alarm: Option<u64>,
    dead: bool,
    /// The host's: the app's epoch (its scope here) and the restores since.
    scope: u64,
    restores: u64,
    /// Put back: what it has to hold of a range to serve it whole, each of
    /// them the truth of some moment of its copy.
    owes: Vec<Keys>,
    /// Its ranges before the transaction that changes them.
    ranges_before: Option<Vec<Range>>,
}
fn snapshot(conn: &Connection) -> Snapshot {
    let mut stmt = conn
        .prepare("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, name")
        .unwrap();
    let items: Vec<(String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    items
        .into_iter()
        .map(|(kind, name, sql)| {
            if kind != "table" {
                return (sql, None);
            }
            let mut stmt = conn.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
            let n = stmt.column_count();
            let rows = stmt
                .query_map([], |r| (0..n).map(|i| r.get::<_, Sv>(i)).collect())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (sql, Some((name, rows)))
        })
        .collect()
}
fn restore(s: &Snapshot) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    for (sql, data) in s {
        conn.execute(sql, []).unwrap();
        if let Some((name, rows)) = data {
            for row in rows {
                let marks = vec!["?"; row.len()].join(",");
                conn.execute(
                    &format!("INSERT INTO \"{name}\" VALUES ({marks})"),
                    rusqlite::params_from_iter(row.iter()),
                )
                .unwrap();
            }
        }
    }
    conn
}
fn to_sql(v: &Value) -> Sv {
    match v {
        Value::Integer(n) => Sv::Integer(*n),
        Value::Text(s) => Sv::Text(s.clone()),
        Value::Blob(b) => Sv::Blob(b.clone()),
        Value::Real(r) => Sv::Real(*r),
        _ => Sv::Null,
    }
}
fn from_sql(v: Sv) -> Value {
    match v {
        Sv::Integer(n) => Value::Integer(n),
        Sv::Text(s) => Value::Text(s),
        Sv::Blob(b) => Value::Blob(b),
        Sv::Real(r) => Value::Real(r),
        Sv::Null => Value::Null,
    }
}

// A shard that answers no report,
// and the highest number that it is asked with.
thread_local! {
    pub(crate) static SILENT: Cell<Option<u64>> = const { Cell::new(None) };
    pub(crate) static HIGHEST: Cell<Option<u64>> = const { Cell::new(None) };
}
// The directory, or everybody, runs the code of before.
thread_local! {
    pub(crate) static OLD_DIR: Cell<bool> = const { Cell::new(false) };
}
/// A released SDK beside this one, taken from its tag by scripts/released-sdk.sh,
/// which sets this flag. Without it nobody runs the code of before.
#[cfg(wasmkeep_released)]
#[path = "model_released.rs"]
mod beside;
#[cfg(not(wasmkeep_released))]
mod beside {
    use super::*;
    type Answer = Result<(u16, Vec<u8>), String>;
    pub(super) fn released(_: &str) -> bool {
        false
    }
    pub(super) fn init(_: &mut Ctx<'_>) {}
    pub(super) fn serve(
        _: &mut Ctx<'_>,
        _: &Config,
        _: (&str, &Incarnations),
        _: &str,
        _: &[u8],
    ) -> Option<(u16, Vec<u8>)> {
        None
    }
    pub(super) fn serve_keeper(
        _: &mut Ctx<'_>,
        _: &mut MDir<'_>,
        _: (&str, &Incarnations),
        _: &str,
        _: &[u8],
    ) -> Option<(u16, Vec<u8>)> {
        None
    }
    pub(super) fn alarm(_: &mut Ctx<'_>, _: &mut MDir<'_>, _: &Config) -> Result<(), String> {
        Ok(())
    }
    pub(super) fn key(_: &mut Ctx<'_>, _: &[u8], _: KeyOp) -> Answer {
        Err("no released SDK".into())
    }
    pub(super) fn list(_: &mut Ctx<'_>) -> (u16, Vec<u8>) {
        (404, Vec::new())
    }
}
use beside::released;
// Off: what `check` promises is not asserted. And what a repair of the model
// does after each of its steps: an operator who does something else meanwhile.
type Meanwhile = Box<dyn FnMut(&World)>;
thread_local! {
    static PROMISE: Cell<bool> = const { Cell::new(false) };
    static MEANWHILE: RefCell<Option<Meanwhile>> = const { RefCell::new(None) };
}
// The highest version of the map in this history.
thread_local! { pub(crate) static MAPS: Cell<u64> = const { Cell::new(0) }; }
// A repair from before the confirmation.
thread_local! { pub(crate) static OLDER_REPAIR: Cell<bool> = const { Cell::new(false) }; }
thread_local! {
    /// While set, what the bucket holds after each durable commit.
    /// The same, of the actor that commits alone.
    /// What the servers of the moment held, for each copy a bucket ever had:
    /// a shard put back to it has the whole of what it served if it has all
    /// of these. Several, where the copy stayed and the others went on.
    static WHOLE: RefCell<Option<BTreeMap<u64, Vec<Keys>>>> = const { RefCell::new(None) };
    /// While set, every call that an actor made, and when.
    static CALLS: RefCell<Option<Vec<(u64, LateCall)>>> = const { RefCell::new(None) };
    /// A repair is cut off after this many of its steps (0: not).
    static CUT: Cell<usize> = const { Cell::new(0) };
    /// How many steps one call of a repair has time for; 0: all of them.
    static CALL: Cell<usize> = const { Cell::new(0) };
    /// The directory does not answer that one of the owner's next questions,
    /// counted from 1; 0: it answers all.
    static NO_ANSWER: Cell<usize> = const { Cell::new(0) };
    static COMMITS: RefCell<Option<Vec<(String, Snapshot)>>> = const { RefCell::new(None) };
    static FILM: RefCell<Option<Vec<repairs::Frame>>> = const { RefCell::new(None) };
}
/// The walks go through more than a pull request can wait for. Each takes one
/// part of its cases: small enough to run always, and large enough to catch a
/// fault that it is there for. That was tried once for each, and the fault stands
/// beside the size. The nightly takes other and larger parts. From the
/// environment, `WASMKEEP_SHARD_<name>`:
///
/// - `TIMES`: so many times the default size;
/// - `PART`: which part, counted on past the last one;
/// - `SEEDS` and `FROM`: how many random histories, and the first of them;
/// - `PARTS`: into how many parts, for one walk run by itself;
/// - and what a single walk varies.
///
/// Each prints what it took, so that a failure is run again as it was.
///
/// A run with `gated` shards takes a fifth of that: of a walk's part, of the
/// histories, and of the kills of a sweep. The orders that the gate adds are
/// counted in the random schedules, which fail without them, and the rest is
/// the same code over the same histories. `TIMES=5` gives it the size of the
/// others (`SEEDS`, where a test reads only that), and the nightly takes other
/// parts.
const GATED_SHARE: usize = 5;
fn share() -> usize {
    if gated::enabled() { GATED_SHARE } else { 1 }
}
/// So many histories by default, as this kind of run takes them.
fn sized(n: usize) -> usize {
    n.div_ceil(share())
}
fn set(name: &str) -> bool {
    std::env::var(format!("WASMKEEP_SHARD_{name}")).is_ok()
}
fn num(name: &str, default: usize) -> usize {
    let name = format!("WASMKEEP_SHARD_{name}");
    std::env::var(&name).map_or(default, |v| {
        v.parse().unwrap_or_else(|_| panic!("{name}={v}"))
    })
}
/// `(parts, part)`. A prime number of parts: one that divides a walk's own steps
/// meets the same kind of case again and again.
fn part_of(parts: usize) -> (usize, usize) {
    part_sized(parts * share())
}
/// The same with a gate as without: a walk that meets what it is for in no
/// smaller part.
fn whole_part_of(parts: usize) -> (usize, usize) {
    part_sized(parts)
}
fn part_sized(parts: usize) -> (usize, usize) {
    let prime = |n: &usize| {
        *n == 1
            || (2..*n)
                .take_while(|d| d * d <= *n)
                .all(|d| !n.is_multiple_of(d))
    };
    let fewer = parts.div_ceil(num("TIMES", 1).max(1));
    let parts = num("PARTS", (fewer..).find(prime).unwrap_or(1)).max(1);
    let part = num("PART", 0) % parts;
    eprintln!("WASMKEEP_SHARD_PARTS={parts} WASMKEEP_SHARD_PART={part}");
    (parts, part)
}
/// The cases of a walk that takes each of them: all, or with a gate the part
/// of them that a run of its size takes.
struct Cases {
    parts: usize,
    part: usize,
    met: usize,
}
impl Cases {
    fn new() -> Self {
        let (parts, part) = part_of(1);
        Self {
            parts,
            part,
            met: 0,
        }
    }
    /// Whether the next case is one of them.
    fn take(&mut self) -> bool {
        self.met += 1;
        (self.met - 1) % self.parts == self.part
    }
}
pub(super) struct World {
    /// For each key a client deleted, the version of the row it took: what a
    /// restore brings back at or below it, a repair may take again.
    deletes: RefCell<BTreeMap<Vec<u8>, u64>>,
    actors: BTreeMap<String, RefCell<Actor>>,
    dir: RefCell<Option<directory::State>>,
    /// The actors in an event now, each waiting for the next: a call back to one
    /// of them is refused, as a node refuses it (`reentrant`).
    running: RefCell<Vec<String>>,
    /// How often the directory was put back.
    dir_restores: Cell<u64>,
    /// After how many calls the changes in `dir_late` land by themselves; 0: not.
    lands_after: Cell<u64>,
    /// Which question to shut a change out gets no answer, counted from 1; 0: none.
    fence_fails: Cell<u64>,
    /// The highest change that a shard had seen when the directory was put back last,
    /// and what an operator has accepted since.
    line: Cell<u64>,
    /// The value that a client was told a version of a key for: nobody else is ever told
    /// that version for another one, or a compare-and-set succeeds over a value that
    /// its client has not seen.
    given: RefCell<Given>,
    accepted: RefCell<Vec<super::newer::Newer>>,
    /// Which of its lives by that name: one more each time it is deleted.
    dir_scope: Cell<u64>,
    now: Cell<u64>,
    f: RefCell<Faults>,
    late: RefCell<Vec<LateCall>>,
    config: Config,
    /// Directory changes that timed out at the keeper and run later.
    dir_late: RefCell<Vec<directory::Change>>,
    /// Late calls may stay pending from one change to the next.
    carry_late: Cell<bool>,
    /// Calls delivered, by `op` (and `drop more` for a drop with rows left).
    calls: RefCell<BTreeMap<String, u64>>,
    /// The shard class's `WASMKEEP_SHARD_HOLD`, if set.
    hold: RefCell<Option<String>>,
    /// Each shard's rows just before its last restore.
    before_restore: RefCell<BTreeMap<String, Held>>,
    /// The host says no incarnation (a node before 0.19).
    no_header: Cell<bool>,
    /// Shards whose SDK is before 0.19: they do not say that they are held.
    older: RefCell<BTreeSet<String>>,
    /// Calls refused for the incarnation of their caller.
    refused: Cell<u64>,
    /// Calls answered by a target whose copy names its source's incarnation.
    heard: Cell<u64>,
    /// Deletions that lose a row, and (`later`) those that are what the
    /// same call would have done just before the restore.
    audit: RefCell<Option<Audit>>,
    /// An operator's `clear_aside` is being served.
    operator: Cell<bool>,
    /// The host says its incarnation to an actor in every event,
    /// and a restore waits out the calls that its actor sent.
    lives: Cell<bool>,
    /// Some actor was put back and does not know it ([`World::left_as`]): two may
    /// serve one range from before the repair, which must not add to that.
    unaware: Cell<bool>,
    /// The highest shard that was put back so: the bucket lists it, whatever its
    /// database says.
    listed: Cell<u64>,
}
/// A shard's rows: key, version and value.
type Held = BTreeMap<Vec<u8>, (u64, Vec<u8>)>;
#[derive(Debug, Default)]
struct Audit {
    lost: Vec<String>,
    later: u64,
}
struct Ctx<'w> {
    w: &'w World,
    me: String,
    /// Reads of the checker and inits after a restart: no faults.
    quiet: bool,
    lost_named: bool,
}
type Keys = BTreeSet<Vec<u8>>;
type Given = BTreeMap<(Vec<u8>, u64), Told>;
/// The value under a version, and, unless the write waited for the bucket, the shard
/// that took it and how often that had died: it can lose such a write with its version.
#[derive(Debug, Clone)]
struct Told {
    value: Vec<u8>,
    lost_with: Option<(String, u64)>,
}
fn mark_of_copy(name: &str, copy: &Snapshot) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    (name, format!("{copy:?}")).hash(&mut h);
    h.finish()
}
impl World {
    /// The keys that the shards serve now, and, where nobody serves, those that
    /// a source holds whole behind its fence: past it, and not cleaning yet. No
    /// flag of the protocol says whether a copy is whole: this does. `but`: not
    /// that one's.
    fn truth(&self, but: Option<&str>) -> Keys {
        let within =
            |all: &[Range], p: u64| all.iter().any(|r| r.lo <= p && r.hi.is_none_or(|h| p < h));
        let (mut served, mut fenced) = (Vec::new(), Vec::new());
        for (n, a) in &self.actors {
            if n == KEEPER || Some(n.as_str()) == but {
                continue;
            }
            let a = a.borrow();
            let q = "SELECT count(*) FROM wasmkeep_shard_change WHERE role = 'source' AND step IN ('closed', 'sealed', 'committed')";
            let whole = a.conn.query_row(q, [], |r| r.get::<_, i64>(0));
            let whole = whole.unwrap_or(0) > 0;
            let of = |s: State| -> Vec<_> {
                let all = live_ranges(&a.conn).into_iter();
                all.filter(|r| r.state == s).collect()
            };
            let keys = keys_of(&a.conn);
            served.push((of(State::Serving), keys.clone()));
            if whole {
                fenced.push((of(State::Closed), keys));
            }
        }
        let nobody = |p: u64| !served.iter().any(|(r, _)| within(r, p));
        let mut all = Keys::new();
        for (ranges, keys) in &served {
            let mine = |k: &&Vec<u8>| within(ranges, directory::point(k));
            all.extend(keys.iter().filter(mine).cloned());
        }
        for (ranges, keys) in &fenced {
            let mine = |k: &&Vec<u8>| {
                let p = directory::point(k);
                nobody(p) && within(ranges, p)
            };
            all.extend(keys.iter().filter(mine).cloned());
        }
        all
    }
    /// A bucket has a new copy: what the servers hold at that moment.
    fn note_copy(&self, name: &str) {
        if name == KEEPER || WHOLE.with_borrow(Option::is_none) {
            return;
        }
        let mark = mark_of_copy(name, &self.actors[name].borrow().bucket);
        let mut truth = self.truth(None);
        // Behind its fence a source is whole as of the fence. What its target
        // took since is the target's, and the map says which of them serves.
        {
            let a = self.actors[name].borrow();
            let q = "SELECT count(*) FROM wasmkeep_shard_change WHERE role = 'source' AND step IN ('closed', 'sealed', 'committed')";
            let fenced = a.conn.query_row(q, [], |r| r.get::<_, i64>(0));
            if fenced.unwrap_or(0) > 0 {
                let ranges = live_ranges(&a.conn);
                truth.retain(|k| check_state(&ranges, directory::point(k)) != Some(State::Closed));
            }
        }
        WHOLE.with_borrow_mut(|w| {
            let of = w.as_mut().unwrap().entry(mark).or_default();
            if !of.contains(&truth) {
                of.push(truth);
            }
        });
    }
    /// Whether shard `n`'s fenced change is from before the directory was put back, and
    /// an operator has accepted since to leave exactly those rows behind.
    fn seen_since(&self, conn: &Connection, n: &str, keys: &[String]) -> bool {
        let q = "SELECT op FROM wasmkeep_shard_change WHERE role = 'source'";
        let op = conn.query_row(q, [], |r| r.get::<_, Option<i64>>(0));
        let old = op.is_ok_and(|op| op.is_none_or(|op| op as u64 <= self.line.get()));
        let has = versions_of(conn);
        let accepted = self.accepted.borrow();
        old && keys.iter().all(|k| {
            let on = |a: &super::newer::Newer| {
                let here = |x: &super::newer::Key| {
                    x.key == k.as_bytes() && has.get(&x.key).is_some_and(|v| *v as u64 == x.here)
                };
                shard(a.shard) == n && a.keys.iter().any(here)
            };
            accepted.iter().any(on)
        })
    }
    /// It starts to serve `point`s: does it hold every key there that the
    /// range had, as of the moment its rows are from?
    fn whole(&self, me: &str, before: &[Range], points: impl Fn(u64) -> bool) {
        if WHOLE.with_borrow(Option::is_none) {
            return;
        }
        let here = |k: &&Vec<u8>| points(directory::point(k));
        let has = keys_of(&self.actors[me].borrow().conn);
        let copied = |p: u64| check_state(before, p) == Some(State::Incoming);
        let came = has
            .iter()
            .chain(&self.truth(Some(me)))
            .any(|k| here(&k) && copied(directory::point(k)));
        let owes = if came {
            // Opened as a target: all that its source holds behind its fence.
            vec![self.truth(Some(me))]
        } else {
            self.actors[me].borrow().owes.clone()
        };
        let short = |o: &Keys| -> Vec<String> {
            let gone = o.iter().filter(here).filter(|k| !has.contains(*k));
            gone.map(|k| String::from_utf8_lossy(k).into_owned())
                .collect()
        };
        let all: Vec<_> = owes.iter().map(short).collect();
        assert!(
            all.is_empty() || all.iter().any(Vec::is_empty),
            "SERVED WITH ROWS MISSING by {me}: {:?}",
            all.iter().min_by_key(|a| a.len())
        );
        // A source holds the range whole behind its fence, for a change that has
        // not ended: nothing there may be newer than what is served from now on.
        let mine = versions_of(&self.actors[me].borrow().conn);
        for (n, other) in self.actors.iter().filter(|(n, _)| *n != me && *n != KEEPER) {
            let other = other.borrow();
            let q = "SELECT count(*) FROM wasmkeep_shard_change WHERE role = 'source' AND step IN ('closed', 'sealed', 'committed')";
            let fenced = other.conn.query_row(q, [], |r| r.get::<_, i64>(0));
            if fenced.unwrap_or(0) == 0 {
                continue;
            }
            let ranges = live_ranges(&other.conn);
            let newer: Vec<_> = versions_of(&other.conn)
                .into_iter()
                .filter(|(k, v)| {
                    let p = directory::point(k);
                    points(p)
                        && check_state(&ranges, p) == Some(State::Closed)
                        && mine.get(k).is_none_or(|m| m < v)
                })
                .map(|(k, _)| String::from_utf8_lossy(&k).into_owned())
                .collect();
            // A client deleted it since, on this shard, which had opened that
            // copy; or the directory was put back, and the map is the
            // operator's: `repair` lists those rows.
            let gone = |k: &String| {
                self.deletes.borrow().get(k.as_bytes()).is_some_and(|d| {
                    versions_of(&other.conn)
                        .get(k.as_bytes())
                        .is_some_and(|v| u64::try_from(*v).unwrap() <= *d)
                })
            };
            let newer: Vec<_> = newer.into_iter().filter(|k| !gone(k)).collect();
            let map = self.dir.borrow().as_ref().map_or(0, |d| d.map.version);
            if !newer.is_empty() && map < MAPS.with(Cell::get) {
                eprintln!("THE OPERATOR'S MAP: old rows by {me}, newer on {n}");
                continue;
            }
            if !newer.is_empty() && self.seen_since(&other.conn, n, &newer) {
                eprintln!("ACCEPTED: old rows by {me}, newer on {n}");
                continue;
            }
            assert!(
                newer.is_empty(),
                "OLD ROWS SERVED by {me}, newer whole on {n}: {newer:?} (map {map}, of {}, the directory put back {} times)",
                MAPS.with(Cell::get),
                self.dir_restores.get()
            );
        }
        // From here on what it lacks, a client deleted.
        let mut a = self.actors[me].borrow_mut();
        for o in &mut a.owes {
            o.retain(|k| !points(directory::point(k)));
        }
    }
}
fn check_state(all: &[Range], p: u64) -> Option<State> {
    let r = all.iter().find(|r| r.lo <= p && r.hi.is_none_or(|h| p < h));
    r.map(|r| r.state)
}
fn versions_of(conn: &Connection) -> BTreeMap<Vec<u8>, i64> {
    let Ok(mut stmt) = conn.prepare("SELECT key, version FROM wasmkeep_shard_kv") else {
        return BTreeMap::new();
    };
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    rows.map(Result::unwrap).collect()
}
fn keys_of(conn: &Connection) -> Keys {
    let Ok(mut stmt) = conn.prepare("SELECT key FROM wasmkeep_shard_kv") else {
        return Keys::new();
    };
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}
fn live_ranges(conn: &Connection) -> Vec<Range> {
    let q = "SELECT lo, hi, state, version, held FROM wasmkeep_shard_ranges";
    let point = |b: Vec<u8>| u64::from_be_bytes(b.try_into().unwrap());
    let Ok(mut stmt) = conn.prepare(q) else {
        return Vec::new();
    };
    let rows = stmt.query_map([], |r| {
        Ok(Range {
            lo: point(r.get(0)?),
            hi: r.get::<_, Option<Vec<u8>>>(1)?.map(point),
            state: State::parse(&r.get::<_, String>(2)?).unwrap(),
            version: 0,
            held: r.get(4)?,
        })
    });
    rows.unwrap().map(Result::unwrap).collect()
}
impl World {
    /// The rule (ADR 0049, "who may serve"), at each commit of every test: a
    /// shard that starts to serve a point is named for it by the map at that
    /// moment. Or an operator reopens it, the map held, and no other shard
    /// serves it.
    fn starts(&self, me: &str, before: &[Range], after: &[Range]) {
        let serves = |all: &[Range], p: u64| check(all, 0, p) == Answer::Serve;
        let new = |p: u64| serves(after, p) && !serves(before, p);
        self.whole(me, before, new);
        let dir = self.dir.borrow();
        let Some(map) = dir.as_ref().map(|d| &d.map) else {
            return;
        };
        let ends = after.iter().map(|r| (r.lo, r.hi));
        let ends = ends.chain(before.iter().map(|r| (r.lo, r.hi)));
        let ends = ends.chain(map.entries.iter().map(|e| (e.lo, e.hi)));
        let points = ends.flat_map(|(lo, hi)| [lo, hi.map_or(u64::MAX, |h| h - 1)]);
        for p in points.filter(|p| serves(after, *p) && !serves(before, *p)) {
            if map.lookup(p).is_some_and(|e| e.target == me) {
                continue;
            }
            let others = self.actors.iter().filter(|(n, _)| *n != me && *n != KEEPER);
            let alone = others
                .map(|(_, a)| live_ranges(&a.borrow().conn))
                .all(|r| !serves(&r, p));
            let word = self.operator.get() && self.hold.borrow().is_some() && alone;
            assert!(
                word,
                "{me} starts to serve {p:016x}, which the map gives to {:?}: {before:?} -> {after:?}",
                map.lookup(p).map(|e| &e.target)
            );
        }
    }
    fn new(config: Config, seed: u64) -> Self {
        let mut actors = BTreeMap::new();
        for name in std::iter::once(KEEPER.to_owned()).chain((0..SHARDS).map(shard)) {
            actors.insert(
                name.clone(),
                RefCell::new(Actor {
                    gate: gated::Gate::new(&name),
                    conn: Connection::open_in_memory().unwrap(),
                    bucket: Vec::new(),
                    uploads: 0,
                    restarts: 0,
                    alarm: None,
                    dead: false,
                    scope: 0,
                    restores: 0,
                    ranges_before: None,
                    owes: Vec::new(),
                }),
            );
        }
        let w = Self {
            actors,
            dir: RefCell::new(None),
            running: RefCell::new(Vec::new()),
            dir_restores: Cell::new(0),
            lands_after: Cell::new(0),
            fence_fails: Cell::new(0),
            line: Cell::new(0),
            given: RefCell::default(),
            accepted: RefCell::default(),
            dir_scope: Cell::new(0),
            now: Cell::new(1_000_000),
            f: RefCell::new(Faults {
                on: false,
                rng: Rng::new(seed),
                p: Probs::default(),
                kill_at: None,
                ops: BTreeMap::new(),
                kills: 0,
                script: None,
            }),
            deletes: RefCell::default(),
            late: RefCell::new(Vec::new()),
            config,
            calls: RefCell::new(BTreeMap::new()),
            dir_late: RefCell::new(Vec::new()),
            carry_late: Cell::new(false),
            hold: RefCell::new(None),
            before_restore: RefCell::default(),
            no_header: Cell::new(false),
            older: RefCell::default(),
            refused: Cell::new(0),
            heard: Cell::new(0),
            audit: RefCell::default(),
            operator: Cell::new(false),
            lives: Cell::new(true),
            unaware: Cell::new(false),
            listed: Cell::new(0),
        };
        for name in w.actors.keys() {
            let mut c = w.ctx(name, true);
            if released(&c.me.clone()) {
                beside::init(&mut c);
            } else {
                mapped::init_with(&mut c).unwrap();
            }
            c.flush().unwrap();
        }
        w
    }
    fn ctx(&self, me: &str, quiet: bool) -> Ctx<'_> {
        Ctx {
            w: self,
            me: me.to_owned(),
            quiet,
            lost_named: false,
        }
    }
    fn tick(&self, me: &str) -> Result<(), String> {
        let a = self.actors[me].borrow();
        if a.dead {
            return Err("killed".into());
        }
        let upload = a.gate.in_flight();
        drop(a);
        if upload {
            self.background(me);
        }
        let mut f = self.f.borrow_mut();
        if !f.on {
            return Ok(());
        }
        let n = {
            let n = f.ops.entry(me.to_owned()).or_insert(0);
            *n += 1;
            *n
        };
        let at = f
            .kill_at
            .as_ref()
            .is_some_and(|(who, at)| who == me && *at == n);
        let p = f.p.kill;
        if at || f.rng.chance(p) {
            self.actors[me].borrow_mut().dead = true;
            f.kills += 1;
            return Err("killed".into());
        }
        Ok(())
    }
    /// Ends an actor's event: a killed actor comes back from the bucket (a
    /// takeover), runs its init and keeps its alarm, retried soon.
    fn finish(&self, name: &str) {
        let map = self.dir.borrow().as_ref().map_or(0, |d| d.map.version);
        MAPS.with(|m| m.set(m.get().max(map)));
        let mut a = self.actors[name].borrow_mut();
        if !a.dead {
            if a.gate.enabled() {
                drop(a);
                self.capture(name);
            }
            return;
        }
        a.gate.end_hold();
        a.conn = restore(&a.bucket);
        a.dead = false;
        a.ranges_before = None;
        a.restarts += 1;
        let now = self.now.get();
        a.alarm = Some(a.alarm.map_or(now + 100, |t| t.min(now + 100)));
        drop(a);
        if released(name) {
            beside::init(&mut self.ctx(name, true));
        } else {
            mapped::init_with(&mut self.ctx(name, true)).unwrap();
        }
        self.wakes(name);
    }
    /// Kills an actor between events: it comes back from its bucket.
    fn kill(&self, name: &str) {
        self.actors[name].borrow_mut().dead = true;
        self.finish(name);
    }
    /// What the host says of `name` on a call it makes now.
    fn incarnation(&self, name: &str) -> Incarnations {
        if self.no_header.get() {
            return Incarnations::default();
        }
        Incarnations::of_caller(
            self.actors
                .get(name)
                .map(|a| {
                    let a = a.borrow();
                    format!("{:016x}.{}", a.scope, a.restores)
                })
                .as_deref(),
        )
    }
    fn deliver(
        &self,
        from: &str,
        to: &str,
        op: &str,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), String> {
        self.deliver_as(&self.incarnation(from), from, to, op, body)
    }
    /// [`Self::deliver`], sent by the caller when it was `sent_by`.
    fn deliver_as(
        &self,
        sent_by: &Incarnations,
        from: &str,
        to: &str,
        op: &str,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), String> {
        let receipt = self.dispatch(sent_by, from, to, op, body)?;
        self.wait(to, receipt)
    }
    fn dispatch(
        &self,
        sent_by: &Incarnations,
        from: &str,
        to: &str,
        op: &str,
        body: &[u8],
    ) -> Result<gated::Receipt, String> {
        if !self.actors.contains_key(to) {
            return Err("no such actor".into());
        }
        if self.running.borrow().iter().any(|a| a == to) {
            REFUSED.with(|n| n.set(n.get() + 1));
            return Err("reentrant".into());
        }
        if self
            .lands_after
            .replace(self.lands_after.get().saturating_sub(1))
            == 1
        {
            for c in self.dir_late.take() {
                self.late_dir(&c);
            }
        }
        let event = self.event(to);
        let r = self.handle(sent_by, from, to, op, body);
        drop(event);
        Ok(self.answer(to, r, None))
    }
    fn handle(
        &self,
        sent_by: &Incarnations,
        from: &str,
        to: &str,
        op: &str,
        body: &[u8],
    ) -> gated::Reply {
        // What a shard of an SDK before 0.19 does not know, and what it refuses.
        if self.older.borrow().contains(to) {
            let late = |s: Option<Step>| {
                use Step::{Cancelling, Cleaning, Committed, Finishing};
                matches!(s, Some(Committed | Cleaning | Finishing | Cancelling))
            };
            let forgets = |b| {
                super::repair::decode_step(b, 0).is_ok_and(|s| {
                    use super::repair::Adopt::{Forget, ForgetAside};
                    matches!(
                        s,
                        RepairStep::Adopt {
                            how: Forget | ForgetAside,
                            ..
                        }
                    )
                })
            };
            match op {
                "beside" | "have" | "named" | "fate" | "lived" | "accept-exactly" => {
                    return Ok((404, b"no such call\n".to_vec()));
                }
                "repair" if forgets(body) && late(self.change_row(to).map(|c| c.step)) => {
                    return Ok((409, b"refused: no such change to forget here\n".to_vec()));
                }
                _ => {}
            }
        }
        let caller = format!("default/{from}");
        // An SDK before 0.19 adds nothing after the fields it knows.
        // One that receives it does not ask for that either.
        let older = self.older.borrow().contains(from) && !self.older.borrow().contains(to);
        let short = match op {
            "drop" if older => Some(body[..body.len().min(8)].to_vec()),
            "reset" if older => Some(body[..body.len().min(16)].to_vec()),
            "page" if older => Page::decode(body)
                .ok()
                .map(|p| Page { prev: None, ..p }.encode()),
            _ => None,
        };
        let body = short.as_deref().unwrap_or(body);
        let audited = matches!(op, "drop" | "reset") && self.audit.borrow().is_some();
        let held = audited.then(|| self.held_by(to));
        let mut ctx = self.ctx(to, false);
        let outer = self.operator.replace(op == "aside");
        let r = if released(to) && to == KEEPER {
            beside::serve_keeper(
                &mut ctx,
                &mut MDir { w: self },
                (&caller, sent_by),
                op,
                body,
            )
        } else if released(to) {
            beside::serve(&mut ctx, &self.config, (&caller, sent_by), op, body)
        } else if to == KEEPER {
            node::serve_keeper_from(&mut ctx, &mut MDir { w: self }, &caller, sent_by, op, body)
        } else {
            node::serve_from(&mut ctx, &KvStore, &self.config, &caller, sent_by, op, body)
        };
        self.operator.set(outer);
        // One of an SDK before 0.19 does not say who it is.
        let r = if op == "inspect" && self.older.borrow().contains(to) {
            r.map(|(status, body)| {
                let mut view = ShardView::decode(&body).unwrap();
                (view.marks, view.incarnation) = (false, None);
                (status, view.encode())
            })
        } else {
            r
        };
        let dead = self.actors[to].borrow().dead;
        self.finish(to);
        if let Some(held) = held {
            self.audit_cleanup(sent_by, from, to, op, &held);
        }
        if dead {
            return Err(if self.gated(to) {
                gated::UNKNOWN
            } else {
                "the callee died"
            }
            .into());
        }
        if r.as_ref().is_some_and(|r| {
            r.0 == 409
                && (r.1.starts_with(b"kept") || r.1.starts_with(incarnation::STALE.as_bytes()))
        }) {
            self.refused.set(self.refused.get() + 1);
        }
        if from.starts_with("kv/m.") && self.change_row(to).is_some_and(|c| c.copy.heard.is_some())
        {
            self.heard.set(self.heard.get() + 1);
        }
        let mut calls = self.calls.borrow_mut();
        *calls.entry(op.to_owned()).or_default() += 1;
        if op == "drop" && r.as_ref().is_some_and(|r| r.0 == 200 && r.1 == [0; 8]) {
            *calls.entry("drop more".into()).or_default() += 1;
        }
        r.ok_or_else(|| "404".into())
    }
    fn held_by(&self, name: &str) -> Held {
        let rows = self
            .ctx(name, true)
            .query("SELECT key, version, value FROM wasmkeep_shard_kv", &[])
            .unwrap();
        rows.iter()
            .map(|r| {
                let (k, v) = (
                    node::blob(r.first()).unwrap(),
                    node::blob(r.get(2)).unwrap(),
                );
                (k, (node::int(r.get(1)).unwrap(), v))
            })
            .collect()
    }
    /// A cleanup by `op` from the source `from` deleted rows of `to`: each
    /// must be one the source holds. One it held just before its restore,
    /// deleted by a call from then before the target heard the restored
    /// source, is what the same call did a moment earlier: the restore took
    /// that row from the source, whichever came first.
    fn audit_cleanup(&self, by: &Incarnations, from: &str, to: &str, op: &str, held: &Held) {
        let (after, source) = (self.held_by(to), self.held_by(from));
        let has = |rows: &Held, k: &Vec<u8>, v: &(u64, Vec<u8>)| {
            rows.get(k).is_some_and(|n| n.0 > v.0 || n == v)
        };
        let now = self.incarnation(from);
        let heard = self.change_row(to).and_then(|r| r.copy.heard);
        for (k, v) in held.iter().filter(|(k, v)| !has(&after, k, v)) {
            if has(&source, k, v) {
                continue;
            }
            let earlier = *by != now
                && heard != now.caller
                && self
                    .before_restore
                    .borrow()
                    .get(from)
                    .is_some_and(|b| has(b, k, v));
            let mut audit = self.audit.borrow_mut();
            let audit = audit.as_mut().unwrap();
            if earlier {
                audit.later += 1;
            } else {
                audit.lost.push(format!(
                    "{op} by {:?} (now {:?}) deleted {} v{} {}",
                    by.caller.as_ref().map(ToString::to_string),
                    now.caller.as_ref().map(ToString::to_string),
                    String::from_utf8_lossy(k),
                    v.0,
                    String::from_utf8_lossy(&v.1)
                ));
            }
        }
    }
    fn event<'w>(&'w self, name: &str) -> Event<'w> {
        self.actors[name].borrow_mut().gate.begin();
        self.running.borrow_mut().push(name.to_owned());
        Event(self)
    }
    fn fire(&self, name: &str) {
        let _event = self.event(name);
        self.actors[name].borrow_mut().alarm = None;
        let mut ctx = self.ctx(name, false);
        let r = if released(name) {
            beside::alarm(&mut ctx, &mut MDir { w: self }, &self.config)
        } else {
            mapped::on_alarm_with_dir(&mut ctx, &mut MDir { w: self }, &self.config)
                .map_err(|e| e.to_string())
        };
        let dead = self.actors[name].borrow().dead;
        self.finish(name);
        if let Err(e) = r
            && !dead
        {
            // A call that failed: a shard put back to before it knew of incarnations,
            // while its keeper does not say whether it does. The host tries
            // a failed alarm again.
            let e = e.to_string();
            // With a gate, a callee that died says so in the host's words.
            let unknown = gated::enabled().then_some(gated::UNKNOWN);
            let retry = ctx.lost_named
                && e == "storage: lost"
                && self.actors[name].borrow().restores > 0
                && self.actors[name].borrow().alarm == Some(self.now.get() + 1_000)
                && repairs::life_in(&self.bucket_of(name)).is_none();
            assert!(
                retry
                    || ["killed", "still uploading", "timed out", "callee died"]
                        .into_iter()
                        .chain(unknown)
                        .any(|w| e.contains(w)),
                "{name}'s alarm failed: {e}"
            );
            let now = self.now.get();
            self.actors[name]
                .borrow_mut()
                .alarm
                .get_or_insert(now + 250);
        }
    }
    /// A client's request; a delete it makes is remembered.
    fn client(&self, to: &str, key: &[u8], op: KeyOp) -> Result<(u16, Vec<u8>), String> {
        self.wait(to, self.issue(to, key, op))
    }
    fn issue(&self, to: &str, key: &[u8], op: KeyOp) -> gated::Receipt {
        let version = || {
            let q = "SELECT version FROM wasmkeep_shard_kv WHERE key = ?1";
            let rows = self.ctx(to, true).query(q, &[Value::Blob(key.to_vec())]);
            node::int(rows.unwrap().first().and_then(|r| r.first()))
        };
        let before = matches!(op, KeyOp::Delete { .. }).then(version).flatten();
        if self.gated(to) {
            // A local delete that is lost must not excuse a missing row.
            let reply = self.client_as_is(to, key, op.clone());
            return self.answer(to, reply, Some((key, &op, before)));
        }
        // Noted before it is made, or the frame of its own commit would hold
        // a row gone that nobody deleted; taken back if it was not.
        let had = self.deletes.borrow().get(key).copied();
        if let Some(v) = before {
            let mut all = self.deletes.borrow_mut();
            all.insert(key.to_vec(), had.map_or(v, |h| h.max(v)));
        }
        let r = self.client_as_is(to, key, op.clone());
        if before.is_some() && version().is_some() {
            let mut all = self.deletes.borrow_mut();
            match had {
                Some(h) => all.insert(key.to_vec(), h),
                None => all.remove(key),
            };
        }
        self.answer(to, r, Some((key, &op, None)))
    }
    fn remember(&self, to: &str, key: &[u8], version: u64, value: Vec<u8>, durable: bool) {
        let died = |who: &str| {
            let a = self.actors[who].borrow();
            a.restarts.saturating_sub(a.restores)
        };
        let told = Told {
            value: value.clone(),
            lost_with: (!durable).then(|| (to.to_owned(), died(to))),
        };
        let was = self
            .given
            .borrow_mut()
            .insert((key.to_vec(), version), told);
        // A shard that nobody told of its restore cannot know better.
        let knows = self.lives.get() && !self.unaware.get();
        let older = self.older.borrow().contains(to) || released(to);
        let lost = |t: &Told| {
            let by = t.lost_with.as_ref();
            by.is_some_and(|(who, n)| died(who) > *n)
        };
        let was = was.filter(|was| was.value != value && !lost(was));
        if let Some(was) = was.filter(|_| knows && !older) {
            panic!(
                "VERSION {version} GIVEN TWICE to {} by {to}: {} and {}",
                String::from_utf8_lossy(key),
                String::from_utf8_lossy(&was.value),
                String::from_utf8_lossy(&value)
            );
        }
    }
    fn client_as_is(&self, to: &str, key: &[u8], op: KeyOp) -> Result<(u16, Vec<u8>), String> {
        let _event = self.event(to);
        let mut ctx = self.ctx(to, false);
        let r = if released(to) {
            beside::key(&mut ctx, key, op)
        } else {
            mapped::key_request(&mut ctx, key, op).map_err(|e| e.to_string())
        };
        let _ = node::wake_if_lost(&mut ctx);
        let dead = self.actors[to].borrow().dead;
        self.finish(to);
        if dead {
            return Err(if self.gated(to) {
                gated::UNKNOWN
            } else {
                "died"
            }
            .into());
        }
        r.map_err(|e| e.to_string())
    }
    fn map(&self) -> Map {
        self.dir.borrow().as_ref().unwrap().map.clone()
    }
    /// The directory put back. Where its host counts the restore, it waits first: a change
    /// that was on its way to it has arrived before, and is gone with the restore, or
    /// never does. Elsewhere it can still arrive.
    fn dir_back(&self, to: &Option<directory::State>) {
        if self.lives.get() && !self.unaware.get() {
            self.dir_late.borrow_mut().clear();
        }
        self.dir.borrow_mut().clone_from(to);
        self.dir_restores.set(self.dir_restores.get() + 1);
        let seen = |n: u64| change::meta(&mut self.ctx(&shard(n), true)).unwrap().0;
        self.line.set((0..SHARDS).map(seen).max().unwrap_or(0));
        self.accepted.borrow_mut().clear();
    }
    /// Somebody else changed the map, and that change is over: a commit of the
    /// version before is refused.
    fn bump_dir(&self) {
        let mut d = self.dir.borrow_mut();
        let s = d.as_mut().unwrap();
        // A change that has ended, of a number that nobody here gave.
        s.map.version += 1;
        s.last_op = Some((1_000_000_000 + s.map.version).to_string());
        s.noted.clone_from(&s.last_op);
        s.open = None;
    }
    /// The map set up, or again, as `Admin::setup` does it.
    pub(super) fn set_up(&self) -> Result<u64, Error> {
        super::set_up(&Names::new("kv", "m"), 8, |to, op, body| {
            self.deliver(DRIVER, to, op, &body).map_err(Error::Call)
        })
    }
    fn next_alarm(&self) -> Option<(u64, String)> {
        self.actors
            .iter()
            .filter_map(|(n, a)| a.borrow().alarm.map(|t| (t, n.clone())))
            .min()
    }
    fn change_row(&self, name: &str) -> Option<change::ChangeRow> {
        change::load(&mut self.ctx(name, true)).unwrap()
    }
    fn keeper_busy(&self) -> bool {
        let rows = self
            .ctx(KEEPER, true)
            .query(
                "SELECT current FROM wasmkeep_shard_keeper WHERE id = 1",
                &[],
            )
            .unwrap();
        rows.first()
            .is_some_and(|r| !matches!(r.first(), Some(Value::Null) | None))
    }
    /// Runs a directory change that timed out at the keeper.
    fn late_dir(&self, c: &directory::Change) {
        let mut d = self.dir.borrow_mut();
        let s = d.as_mut().unwrap();
        let Ok(next) = s.change(&MDir::owner(), c) else {
            return;
        };
        // The source waits for this very change, fenced. One that serves the range
        // was told that the change had ended, and takes writes for it.
        let (was, now) = (s.map.clone(), next.map.clone());
        *s = next;
        drop(d);
        for e in &now.entries {
            let from = &was.lookup(e.lo).unwrap().target;
            if *from != e.target && !released(from) {
                let ranges = node::ranges_in(&mut self.ctx(from, true)).unwrap().0;
                let serves = check(&ranges, 0, e.lo) == Answer::Serve;
                assert!(
                    !serves,
                    "A CHANGE THAT HAD ENDED WAS MADE: {from} serves {:x}",
                    e.lo
                );
            }
        }
    }
    fn quiescent(&self) -> bool {
        (self.carry_late.get() || self.late.borrow().is_empty())
            && self.dir_late.borrow().is_empty()
            && !self.keeper_busy()
            && (0..SHARDS).all(|n| self.change_row(&shard(n)).is_none())
    }
    fn faults(&self, on: bool) {
        self.f.borrow_mut().on = on;
    }
}
thread_local! { pub(crate) static REFUSED: Cell<u64> = const { Cell::new(0) }; }
/// An event of an actor, while it runs.
struct Event<'w>(&'w World);
impl Drop for Event<'_> {
    fn drop(&mut self) {
        self.0.running.borrow_mut().pop();
    }
}
impl Db for Ctx<'_> {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<u64, String> {
        if !self.quiet {
            self.w.tick(&self.me)?;
        }
        let mut a = self.w.actors[&self.me].borrow_mut();
        if sql.contains("wasmkeep_shard_ranges") && !sql.starts_with("CREATE") {
            let before = a.ranges_before.take();
            a.ranges_before = Some(before.unwrap_or_else(|| live_ranges(&a.conn)));
        }
        let n = a
            .conn
            .execute(sql, rusqlite::params_from_iter(params.iter().map(to_sql)))
            .map_err(|e| e.to_string())?;
        if a.conn.is_autocommit()
            && let Some(before) = a.ranges_before.take()
        {
            let after = live_ranges(&a.conn);
            a.gate.ranges(&before, &after);
            drop(a);
            self.w.starts(&self.me, &before, &after);
            a = self.w.actors[&self.me].borrow_mut();
        }
        if a.gate.enabled() && a.conn.is_autocommit() && sql != "ROLLBACK" {
            a.gate.commit();
        }
        if !self.quiet && a.conn.is_autocommit() {
            let mut f = self.w.f.borrow_mut();
            let p = f.p.upload;
            if f.on && f.rng.chance(p) {
                drop(a);
                drop(f);
                self.w.upload(&self.me);
            }
        }
        Ok(n as u64)
    }
    fn exec_durable(&mut self, sql: &str, params: &[Value]) -> Result<u64, String> {
        let n = self.exec(sql, params)?;
        if !self.w.gated(&self.me) {
            self.flush()?;
        }
        Ok(n)
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        if !self.quiet {
            self.w.tick(&self.me)?;
        }
        let a = self.w.actors[&self.me].borrow();
        let mut stmt = a.conn.prepare(sql).map_err(|e| e.to_string())?;
        let n = stmt.column_count();
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params.iter().map(to_sql)), |r| {
                (0..n).map(|i| r.get::<_, Sv>(i).map(from_sql)).collect()
            })
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<Vec<Value>>, _>>()
            .map_err(|e| e.to_string())?;
        Ok(rows)
    }
    fn flush(&mut self) -> Result<(), String> {
        if self.w.actors[&self.me].borrow_mut().gate.skip_fence() {
            return Ok(());
        }
        if !self.quiet {
            self.w.tick(&self.me)?;
        }
        assert!(
            self.w.actors[&self.me].borrow().conn.is_autocommit(),
            "a flush inside a transaction"
        );
        if !self.quiet {
            let mut f = self.w.f.borrow_mut();
            let (p, up) = (f.p.uploading, f.p.upload);
            if f.on && f.rng.chance(p) {
                if f.rng.chance(up) {
                    drop(f);
                    self.w.upload(&self.me);
                }
                return Err("not durable: still uploading".into());
            }
        }
        self.w.upload(&self.me);
        self.w.note_copy(&self.me);
        self.w.record_upload(&self.me, self.quiet);
        Ok(())
    }
}
impl World {
    fn record_upload(&self, name: &str, quiet: bool) {
        let a = self.actors[name].borrow();
        let copy = COMMITS.with_borrow(|c| c.is_some().then(|| a.bucket.clone()));
        drop(a);
        if let Some(copy) = copy {
            let commit = (name.to_owned(), copy);
            COMMITS.with_borrow_mut(|c| c.iter_mut().for_each(|c| c.push(commit.clone())));
        }
        if !quiet {
            FILM.with_borrow_mut(|f| {
                if let Some(f) = f {
                    f.push(self.frame());
                }
            });
        }
    }
}
impl Env for Ctx<'_> {
    fn now_ms(&mut self) -> u64 {
        self.w.now.get()
    }
    fn random(&mut self) -> [u8; 16] {
        let mut f = self.w.f.borrow_mut();
        let (a, b) = (f.rng.next(), f.rng.next());
        let mut out = [0; 16];
        out[..8].copy_from_slice(&a.to_be_bytes());
        out[8..].copy_from_slice(&b.to_be_bytes());
        out
    }
    fn alarm(&mut self) -> Option<u64> {
        self.w.actors[&self.me].borrow().alarm
    }
    fn set_alarm(&mut self, at: Option<u64>) {
        let mut a = self.w.actors[&self.me].borrow_mut();
        if a.dead {
            return;
        }
        let mut f = self.w.f.borrow_mut();
        let p = f.p.alarm_lost;
        a.alarm = if !self.quiet && f.on && f.rng.chance(p) {
            None
        } else {
            at
        };
    }
    fn var(&mut self, name: &str) -> Option<String> {
        (name == node::HOLD_VAR)
            .then(|| self.w.hold.borrow().clone())
            .flatten()
    }
    fn incarnation(&mut self) -> Option<String> {
        let own = || self.w.incarnation(&self.me).caller.map(|i| i.to_string());
        self.w.lives.get().then(own).flatten()
    }
    fn me(&self) -> Me {
        let (class, name) = self.me.split_once('/').unwrap();
        Me {
            tenant: "default".into(),
            class: class.into(),
            name: name.into(),
        }
    }
    fn call(&mut self, to: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), String> {
        self.w.tick(&self.me)?;
        if self.w.actors[&self.me].borrow().gate.must_flush() {
            self.flush()?;
        }
        if CALLS.with_borrow(Option::is_some) {
            let by = self.w.incarnation(&self.me);
            let call = (self.me.clone(), to.into(), op.into(), body.clone(), by);
            let now = self.w.now.get();
            CALLS.with_borrow_mut(|c| c.as_mut().unwrap().push((now, call)));
        }
        let fate = {
            let mut f = self.w.f.borrow_mut();
            let mut fate = if f.on {
                f.script
                    .as_mut()
                    .map_or(Fate::Random, |s| s(&self.me, to, op, &body))
            } else {
                Fate::Deliver
            };
            if fate == Fate::Random {
                let p = f.p;
                fate = if f.rng.chance(p.lost_before) {
                    Fate::LostBefore
                } else if f.rng.chance(p.duplicate) {
                    Fate::Duplicate
                } else if f.rng.chance(p.late) {
                    Fate::Late
                } else if f.rng.chance(p.lost_after) {
                    Fate::LostAfter
                } else {
                    Fate::Deliver
                };
            }
            fate
        };
        self.lost_named = matches!(fate, Fate::LostBefore) && to == KEEPER && op == "named";
        if !matches!(fate, Fate::LostBefore | Fate::Answer(..)) {
            self.w.check_send(&self.me, op);
        }
        match fate {
            Fate::LostBefore => Err("lost".into()),
            Fate::Late => {
                self.w.late.borrow_mut().push((
                    self.me.clone(),
                    to.into(),
                    op.into(),
                    body,
                    self.w.incarnation(&self.me),
                ));
                Err("timed out".into())
            }
            Fate::BumpThenDeliver => {
                self.w.bump_dir();
                self.w.deliver(&self.me, to, op, &body)
            }
            Fate::LateFirst => {
                let late: Vec<_> = self.w.late.borrow_mut().drain(..).collect();
                for (from, to, op, body, sent_by) in late {
                    let _ = self.w.dispatch(&sent_by, &from, &to, &op, &body);
                }
                self.w.deliver(&self.me, to, op, &body)
            }
            Fate::Duplicate => {
                self.w.late.borrow_mut().push((
                    self.me.clone(),
                    to.into(),
                    op.into(),
                    body.clone(),
                    self.w.incarnation(&self.me),
                ));
                self.w.deliver(&self.me, to, op, &body)
            }
            Fate::LostAfter => {
                let _ = self
                    .w
                    .dispatch(&self.w.incarnation(&self.me), &self.me, to, op, &body);
                Err("timed out".into())
            }
            Fate::Answer(status, text) => Ok((status, text.as_bytes().to_vec())),
            Fate::NoSizes => {
                let (status, answer) = self.w.deliver(&self.me, to, op, &body)?;
                let mut view =
                    super::restore::ShardView::decode(&answer).map_err(|e| format!("{e:?}"))?;
                for r in &mut view.ranges {
                    r.bytes = None;
                }
                Ok((status, view.encode()))
            }
            Fate::Deliver | Fate::Random => self.w.deliver(&self.me, to, op, &body),
        }
    }
}
/// The directory as the keeper reaches it: one durable transaction per
/// change, an answer that can be lost after it applied.
struct MDir<'w> {
    w: &'w World,
}
impl MDir<'_> {
    fn owner() -> String {
        format!("default/{KEEPER}")
    }
    fn tick(&self) -> Result<(), directory::Error> {
        self.w.tick(KEEPER).map_err(directory::Error::Call)
    }
}
impl Dir for MDir<'_> {
    fn create(&mut self, _: &str, target: &str) -> Result<Map, directory::Error> {
        self.tick()?;
        let mut d = self.w.dir.borrow_mut();
        match d.as_ref() {
            Some(s) if s.owner == Self::owner() => Ok(s.map.clone()),
            Some(s) => Err(directory::Error::Conflict(s.map.version)),
            None => {
                let s = directory::State::create(&Self::owner(), target, &[])?;
                let map = s.map.clone();
                *d = Some(s);
                Ok(map)
            }
        }
    }
    fn entries(&mut self, _: &str) -> Result<Map, directory::Error> {
        self.tick()?;
        self.w
            .dir
            .borrow()
            .as_ref()
            .map(|s| s.map.clone())
            .ok_or_else(directory::not_found)
    }
    fn change(&mut self, _: &str, c: &directory::Change) -> Result<Map, directory::Error> {
        self.tick()?;
        let (lost_before, lost_after, late) = {
            let mut f = self.w.f.borrow_mut();
            let p = f.p;
            let on = f.on;
            (
                on && f.rng.chance(p.lost_before),
                on && f.rng.chance(p.lost_after),
                on && f.rng.chance(p.late),
            )
        };
        if lost_before {
            return Err(directory::Error::Call("lost".into()));
        }
        if late {
            self.w.dir_late.borrow_mut().push(c.clone());
            return Err(directory::Error::Call("timed out".into()));
        }
        let next = {
            let mut d = self.w.dir.borrow_mut();
            let s = d.as_mut().ok_or_else(directory::not_found)?;
            let mut next = s.change(&Self::owner(), c)?;
            if OLD_DIR.with(Cell::get) {
                // It writes what it knows; the rest stays as it was.
                next.open = s.open.clone();
                next.noted = s.noted.clone();
            }
            *s = next.clone();
            next
        };
        if lost_after {
            return Err(directory::Error::Call("timed out".into()));
        }
        Ok(next.map)
    }
    fn named(&mut self, _: &str) -> Result<(Map, node::Note, Option<String>), directory::Error> {
        if OLD_DIR.with(Cell::get) {
            return Err(directory::not_found());
        }
        self.tick()?;
        if NO_ANSWER.with(|n| n.replace(n.get().saturating_sub(1)) == 1) {
            return Err(directory::Error::Call("503 restored, waiting".into()));
        }
        let d = self.w.dir.borrow();
        let s = d.as_ref().ok_or_else(directory::not_found)?;
        let life = Some(format!(
            "{:016x}.{}",
            self.w.dir_scope.get(),
            self.w.dir_restores.get()
        ));
        let note = s.note(&Self::owner())?;
        Ok((s.map.clone(), node::Note::of(note), life))
    }
    fn note(
        &mut self,
        _: &str,
        op: &str,
        open: Option<&node::Open>,
    ) -> Result<(), directory::Error> {
        self.tick()?;
        if OLD_DIR.with(Cell::get) {
            return Err(directory::not_found());
        }
        let mut d = self.w.dir.borrow_mut();
        let s = d.as_mut().ok_or_else(directory::not_found)?;
        let open = open.map(node::Open::at_the_directory);
        *s = s.noting(&Self::owner(), op, open.as_ref())?;
        Ok(())
    }
    fn settle(&mut self, _: &str, op: u64) -> Result<(), directory::Error> {
        self.tick()?;
        if OLD_DIR.with(Cell::get) {
            return Err(directory::not_found());
        }
        let (before, after) = {
            let mut f = self.w.f.borrow_mut();
            let (p, on) = (f.p, f.on);
            (
                on && f.rng.chance(p.lost_before),
                on && f.rng.chance(p.lost_after),
            )
        };
        if before {
            return Err(directory::Error::Call("lost".into()));
        }
        let mut d = self.w.dir.borrow_mut();
        let s = d.as_mut().ok_or_else(directory::not_found)?;
        *s = s.settled(&Self::owner(), &op.to_string())?;
        if after {
            return Err(directory::Error::Call("timed out".into()));
        }
        Ok(())
    }
    fn fence(&mut self, _: &str, op: u64, expect: u64) -> Result<(bool, u64), directory::Error> {
        self.tick()?;
        if OLD_DIR.with(Cell::get) {
            return Err(directory::not_found());
        }
        let (before, after) = {
            let mut f = self.w.f.borrow_mut();
            let (p, on) = (f.p, f.on);
            (
                on && f.rng.chance(p.lost_before),
                on && f.rng.chance(p.lost_after),
            )
        };
        let fails = &self.w.fence_fails;
        if before || fails.replace(fails.get().saturating_sub(1)) == 1 {
            return Err(directory::Error::Call("lost".into()));
        }
        let mut d = self.w.dir.borrow_mut();
        let s = d.as_mut().ok_or_else(directory::not_found)?;
        let (next, made) = s.fenced(&Self::owner(), &op.to_string(), expect)?;
        *s = next;
        let version = s.map.version;
        if after {
            return Err(directory::Error::Call("timed out".into()));
        }
        Ok((made, version))
    }
}

/// What the clients know of each key: the last acknowledged value, the
/// writes that may have applied since (their call failed), and the values a
/// loss could take the key back to: plain writes (and durable writes whose
/// flush did not answer) are not in the bucket until their shard uploads
/// after them (`plain`, with the shard's bucket generation then).
#[derive(Debug, Default, Clone)]
struct Known {
    acked: Option<Vec<u8>>,
    version: u64,
    maybe: Vec<Option<Vec<u8>>>,
    history: Vec<Option<Vec<u8>>>,
    plain: Option<(String, u64, u64)>,
}
impl Known {
    fn allows(&self, v: &Option<Vec<u8>>) -> bool {
        *v == self.acked || self.maybe.contains(v) || self.history.contains(v)
    }
    /// Once the shard that took the last plain write has uploaded after
    /// it, no loss can take the key back.
    fn prune(&mut self, w: &World) {
        if let Some((shard, at, restarts)) = &self.plain
            && w.actors[shard].borrow().uploads > *at
            && w.actors[shard].borrow().restarts == *restarts
        {
            self.history.clear();
            self.plain = None;
        }
    }
    fn durable(&mut self, value: Option<Vec<u8>>, version: Option<u64>) {
        *self = Self {
            acked: value,
            version: version.unwrap_or(self.version),
            ..Self::default()
        };
    }
    fn not_yet_durable(&mut self, w: &World, shard: &str, value: Option<Vec<u8>>) {
        let old = self.acked.take();
        self.history.push(old);
        self.history.append(&mut self.maybe);
        self.acked = value;
        self.version = 0;
        let a = w.actors[shard].borrow();
        self.plain = Some((shard.to_owned(), a.uploads, a.restarts));
    }
    /// A read: the key holds `v` now. A value lost since cannot come back.
    fn read(&mut self, w: &World, shard: &str, v: Option<Vec<u8>>, key: &[u8]) {
        if v == self.acked {
            self.maybe.clear();
        } else if self.maybe.contains(&v) {
            self.not_yet_durable(w, shard, v);
        } else if let Some(j) = self.history.iter().rposition(|h| *h == v) {
            self.history.truncate(j);
            self.acked = v;
            self.maybe.clear();
            self.version = 0;
        } else {
            panic!("read {v:?} for {key:?}, known {self:?}");
        }
    }
}
struct Clients {
    pending: std::collections::VecDeque<(String, Vec<u8>, KeyOp, gated::Receipt)>,
    keys: Vec<Vec<u8>>,
    known: BTreeMap<Vec<u8>, Known>,
    maps: Vec<Map>,
    n: u64,
    rng: Rng,
    acked: u64,
}
impl Clients {
    fn new(seed: u64) -> Self {
        let keys: Vec<Vec<u8>> = (0..32).map(|i| format!("key{i}").into_bytes()).collect();
        Self {
            known: keys.iter().map(|k| (k.clone(), Known::default())).collect(),
            keys,
            maps: Vec::new(),
            n: 0,
            rng: Rng::new(seed ^ 0x55),
            acked: 0,
            pending: Default::default(),
        }
    }
    /// One request through a map the client holds (old or current).
    fn op(&mut self, w: &World) {
        let current = w.map();
        if self
            .maps
            .last()
            .is_none_or(|m| m.version != current.version)
        {
            self.maps.push(current.clone());
        }
        let map = if self.rng.chance(0.3) {
            self.maps[self.rng.below(self.maps.len() as u64) as usize].clone()
        } else {
            current
        };
        let key = self.keys[self.rng.below(self.keys.len() as u64) as usize].clone();
        let target = map.lookup(directory::point(&key)).unwrap().target.clone();
        let roll = self.rng.below(10);
        let op = if roll < 6 {
            self.n += 1;
            let mut value = format!("v{}", self.n).into_bytes();
            if self.rng.chance(0.1) {
                // Larger than a page: it travels alone.
                value.resize(300, b'.');
            }
            KeyOp::Put {
                value,
                options: PutOptions {
                    durable: !self.rng.chance(0.3),
                    ..PutOptions::default()
                },
            }
        } else if roll < 9 {
            KeyOp::Get
        } else {
            KeyOp::Delete {
                expect: Expect::Any,
                durable: true,
            }
        };
        self.send(w, target, key, op);
    }

    fn send(&mut self, w: &World, target: String, key: Vec<u8>, op: KeyOp) {
        self.known.get_mut(&key).unwrap().prune(w);
        let receipt = w.issue(&target, &key, op.clone());
        self.pending.push_back((target, key, op, receipt));
        self.collect(w);
    }

    // Check in request order. Across shards the answers may arrive out
    // of order, but a transfer fences the old server before the new one.
    fn collect(&mut self, w: &World) {
        while self.pending.front().is_some_and(|p| p.3.get().is_some()) {
            let (target, key, op, receipt) = self.pending.pop_front().unwrap();
            self.observe(w, &target, &key, op, w.wait(&target, receipt));
        }
    }

    fn drain(&mut self, w: &World) {
        for name in w.actors.keys().filter(|name| w.gated(name)) {
            w.upload(name);
        }
        self.collect(w);
        assert!(self.pending.is_empty());
    }

    fn observe(&mut self, w: &World, target: &str, key: &[u8], op: KeyOp, r: gated::Reply) {
        let known = self.known.get_mut(key).unwrap();
        match op {
            KeyOp::Put { value, options } => match r {
                Ok((200, body)) => {
                    let v = Reader::new(&body).u64().unwrap();
                    if known.history.is_empty() && known.plain.is_none() {
                        assert!(
                            v > known.version,
                            "a version reused or gone back for {key:?}: {v} after {}",
                            known.version
                        );
                    }
                    if options.durable || w.gated(target) {
                        known.durable(Some(value), Some(v));
                    } else {
                        known.not_yet_durable(w, target, Some(value));
                    }
                    self.acked += 1;
                }
                Ok((s, b)) if parse_refusal(s, &b).is_some() => {}
                _ => known.maybe.push(Some(value)),
            },
            KeyOp::Get => match r {
                Ok((200, body)) => {
                    let e = crate::kv::decode_entry(&body).unwrap();
                    if Some(&e.value) == known.acked.as_ref() && known.version > 0 {
                        assert_eq!(e.version, known.version, "{key:?}");
                    }
                    if w.gated(target) {
                        assert!(
                            e.version >= known.version && known.allows(&Some(e.value.clone())),
                            "read {e:?} for {key:?}, known {known:?}"
                        );
                        known.durable(Some(e.value), Some(e.version));
                    } else {
                        known.read(w, target, Some(e.value), key);
                    }
                }
                Ok((404, _)) if w.gated(target) => {
                    assert!(known.allows(&None), "missing {key:?}, known {known:?}");
                    known.durable(None, None);
                }
                Ok((404, _)) => known.read(w, target, None, key),
                _ => {}
            },
            KeyOp::Delete { .. } => match r {
                Ok((200, _)) => {
                    known.durable(None, None);
                    self.acked += 1;
                }
                Ok((s, b)) if parse_refusal(s, &b).is_some() => {}
                _ => known.maybe.push(None),
            },
        }
    }
}

/// After every event: at most one shard serves any point, read through the
/// shards' own request path for the clients' keys and through the check at
/// every boundary any shard holds.
/// The `ranges` rows of a bucket's copy.
fn bucket_ranges(s: &Snapshot) -> Vec<Range> {
    let point = |v: &Sv| match v {
        Sv::Blob(b) => Some(u64::from_be_bytes(b.as_slice().try_into().unwrap())),
        _ => None,
    };
    s.iter()
        .filter_map(|(_, data)| data.as_ref())
        .filter(|(name, _)| name == "wasmkeep_shard_ranges")
        .flat_map(|(_, rows)| rows.iter())
        .map(|r| Range {
            lo: point(&r[0]).unwrap(),
            hi: point(&r[1]),
            state: match &r[2] {
                Sv::Text(t) => State::parse(t).unwrap(),
                _ => panic!("state"),
            },
            version: match r[3] {
                Sv::Integer(v) => u64::try_from(v).unwrap(),
                _ => panic!("version"),
            },
            held: matches!(r[4], Sv::Integer(1)),
        })
        .collect()
}
/// What a shard answers to a key, by the code that it runs.
fn asked(w: &World, name: &str, key: &[u8], op: KeyOp) -> Result<(u16, Vec<u8>), String> {
    if released(name) {
        beside::key(&mut w.ctx(name, true), key, op)
    } else {
        mapped::key_request(&mut w.ctx(name, true), key, op).map_err(|e| e.to_string())
    }
}
fn one_server(w: &World, c: &Clients, context: &str) {
    // The request path for a rotating eighth of the keys (all of them at the
    // end, in `settled`), the check at every boundary.
    let turn = w.now.get() as usize;
    for key in c.keys.iter().skip(turn % 8).step_by(8) {
        let serving: Vec<u64> = (0..SHARDS)
            .filter(|n| {
                let r = asked(w, &shard(*n), key, KeyOp::Get).unwrap();
                parse_refusal(r.0, &r.1).is_none() && !r.1.starts_with(b"held")
            })
            .collect();
        assert!(
            serving.len() <= 1,
            "{key:?} served by {serving:?} ({context})"
        );
    }
    // Each shard's live rows and its bucket's: a takeover brings the bucket
    // back, so neither may serve a point another shard's serves.
    let both: Vec<(Vec<Range>, Vec<Range>)> = (0..SHARDS)
        .map(|n| {
            let live = node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0;
            // One that another life of it left is no claim: it compares, and
            // leaves, before it serves.
            let bucket = &w.actors[&shard(n)].borrow().bucket;
            let own = w.incarnation(&shard(n)).caller.map(|i| i.to_string());
            let same = super::model::repairs::life_in(bucket) == own;
            (
                live,
                if same {
                    bucket_ranges(bucket)
                } else {
                    Vec::new()
                },
            )
        })
        .collect();
    let mut points = Vec::new();
    for (live, bucket) in &both {
        for r in live.iter().chain(bucket) {
            points.extend([r.lo, r.lo.wrapping_sub(1)]);
            if let Some(hi) = r.hi {
                points.extend([hi, hi - 1]);
            }
        }
    }
    for p in points {
        let serving: Vec<u64> = (0..SHARDS)
            .filter(|n| {
                let (live, bucket) = &both[*n as usize];
                check(live, 0, p) == Answer::Serve || check(bucket, 0, p) == Answer::Serve
            })
            .collect();
        assert!(
            serving.len() <= 1,
            "point {p:016x} served by {serving:?} ({context})"
        );
    }
}
/// At the end: every key served by exactly one shard, the shard the map
/// names, with a value the clients allow; listings cover the space once with
/// no key twice; no row is left outside a shard's served ranges, and no
/// `delta` or incoming range is left.
fn settled(w: &World, c: &mut Clients, context: &str) {
    c.drain(w);
    let map = w.map();
    for key in &c.keys {
        let mut served = Vec::new();
        for n in 0..SHARDS {
            let r = asked(w, &shard(n), key, KeyOp::Get).unwrap();
            if parse_refusal(r.0, &r.1).is_none() {
                served.push((n, r));
            }
        }
        assert_eq!(
            served.len(),
            1,
            "{key:?} served by {} shards ({context})",
            served.len()
        );
        let (n, (status, body)) = &served[0];
        assert_eq!(
            map.lookup(directory::point(key)).unwrap().target,
            shard(*n),
            "the map and the shards disagree on {key:?} ({context})"
        );
        let value = match status {
            200 => {
                let e = crate::kv::decode_entry(body).unwrap();
                if w.gated(&shard(*n)) {
                    let known = &c.known[key];
                    assert!(e.version >= known.version, "{key:?} went back ({context})");
                    if known.acked.as_ref() == Some(&e.value) {
                        assert_eq!(e.version, known.version, "{key:?} ({context})");
                    }
                }
                Some(e.value)
            }
            404 => None,
            s => panic!("{s} for {key:?}"),
        };
        let known = &c.known[key];
        assert!(
            known.allows(&value),
            "{key:?} holds {value:?}, known {known:?} ({context})"
        );
    }
    let mut ranges = Vec::new();
    let mut keys = Vec::new();
    for n in 0..SHARDS {
        let mut ctx = w.ctx(&shard(n), true);
        let (_, body) = if released(&shard(n)) {
            beside::list(&mut ctx)
        } else {
            mapped::list_request(&mut ctx, b"", None, 10_000).unwrap()
        };
        let (r, k) = crate::kv::decode_listing(&body).unwrap();
        ranges.extend(r.iter().copied());
        keys.extend(k);
        let (filter, params) = crate::kv::shard::in_ranges(&r, 1);
        let outside = ctx
            .query(
                &format!("SELECT count(*) FROM wasmkeep_shard_kv WHERE NOT {filter}"),
                &params,
            )
            .unwrap();
        assert_eq!(
            node::int(outside[0].first()),
            Some(0),
            "shard {n} keeps rows outside its ranges ({context})"
        );
        let delta = ctx
            .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
            .unwrap();
        assert_eq!(node::int(delta[0].first()), Some(0), "delta left on {n}");
        let (all, _) = node::ranges_in(&mut ctx).unwrap();
        assert!(
            all.iter().all(|r| r.state == State::Serving && !r.held),
            "shard {n} keeps {all:?} ({context})"
        );
    }
    assert!(covers_once(&ranges), "{ranges:?} ({context})");
    let n = keys.len();
    keys.sort();
    keys.dedup();
    assert_eq!(n, keys.len(), "a key listed twice ({context})");
}

/// One run: a world, the clients, and the scripted start of a change.
struct Run {
    w: World,
    c: Clients,
    trace: Vec<String>,
    /// Late calls arrive at random (off: only as a script says).
    deliver_late: bool,
}
impl Run {
    fn new(seed: u64, config: Config) -> Self {
        let w = World::new(config, seed);
        assert_eq!(w.set_up(), Ok(1));
        let mut c = Clients::new(seed);
        for _ in 0..60 {
            c.op(&w);
        }
        c.drain(&w);
        Self {
            w,
            c,
            trace: Vec::new(),
            deliver_late: true,
        }
    }
    /// Asks the shard serving the entry at `lo` for a change (P1).
    fn start(&mut self, lo: u64, kind: Kind) -> Result<String, String> {
        let map = self.w.map();
        let e = map.entries.iter().find(|e| e.lo == lo).unwrap().clone();
        let mut b = Writer::default();
        change::Ask { lo, hi: e.hi, kind }.encode(&mut b);
        let r = self.w.deliver(DRIVER, &e.target, "start", &b.finish())?;
        if r.0 == 200 {
            Ok(e.target)
        } else {
            Err(String::from_utf8_lossy(&r.1).into())
        }
    }
    /// Cancels the change `source` drives, naming it by its request.
    fn cancel(&mut self, source: &str) -> (u16, String) {
        let row = self.w.change_row(source);
        let mut b = Writer::default();
        b.u64(row.as_ref().and_then(|r| r.op).unwrap_or(0))
            .bytes(&row.map(|r| r.request).unwrap_or_default());
        match self.w.deliver(DRIVER, source, "cancel", &b.finish()) {
            Ok((s, b)) => (s, String::from_utf8_lossy(&b).into()),
            Err(e) => (0, e),
        }
    }
    /// Events until the map is quiescent (or `max`): client requests, late
    /// calls, then the next alarm; the invariant after each.
    fn go(&mut self, max: usize, clients: u64) -> bool {
        for i in 0..max {
            for _ in 0..self.c.rng.below(clients + 1) {
                let kills = self.w.f.borrow().kills;
                self.c.op(&self.w);
                // A request changes no range, unless it ended in a takeover.
                if self.w.f.borrow().kills != kills {
                    one_server(&self.w, &self.c, "after a request");
                }
            }
            let late = {
                let mut l = self.w.late.borrow_mut();
                let n = l.len() as u64;
                (n > 0 && self.deliver_late && self.c.rng.chance(0.4))
                    .then(|| l.remove(self.c.rng.below(n) as usize))
            };
            let dir_late = {
                let mut l = self.w.dir_late.borrow_mut();
                (!l.is_empty() && self.c.rng.chance(0.5)).then(|| l.remove(0))
            };
            if let Some(c) = dir_late {
                self.trace.push("late directory change".into());
                self.w.late_dir(&c);
                one_server(&self.w, &self.c, "after a late directory change");
                continue;
            }
            if let Some((from, to, op, body, sent_by)) = late {
                self.trace.push(format!("late {op} {from} -> {to}"));
                let _ = self.w.dispatch(&sent_by, &from, &to, &op, &body);
                one_server(&self.w, &self.c, "after a late call");
                continue;
            }
            let Some((t, name)) = self.w.next_alarm() else {
                if self.w.quiescent() {
                    return true;
                }
                // A lost alarm: the next request finds the change.
                self.c.op(&self.w);
                self.w.now.set(self.w.now.get() + 1_000);
                continue;
            };
            if self.w.quiescent() && i > 0 {
                return true;
            }
            let jitter = self.c.rng.below(30);
            self.w.now.set(self.w.now.get().max(t) + jitter);
            self.trace.push(format!("alarm {name}"));
            self.w.fire(&name);
            one_server(&self.w, &self.c, &format!("after {name}'s alarm"));
        }
        self.w.quiescent()
    }
    /// Turns faults off and runs to the end; the change must end there.
    fn finish(&mut self, context: &str) {
        self.w.faults(false);
        self.w.f.borrow_mut().script = None;
        self.deliver_late = true;
        // Late calls still arrive, after the faults.
        if !self.go(20_000, 1) {
            let state: Vec<String> = (0..SHARDS)
                .map(|n| {
                    let mut c = self.w.ctx(&shard(n), true);
                    format!(
                        "shard {n}: {:?} {:?}",
                        self.w.change_row(&shard(n)),
                        node::ranges_in(&mut c).unwrap()
                    )
                })
                .collect();
            panic!(
                "not quiescent ({context}); {state:#?}; keeper busy {}; trace tail {:?}",
                self.w.keeper_busy(),
                &self.trace[self.trace.len().saturating_sub(10)..]
            );
        }
        settled(&self.w, &mut self.c, context);
    }
}
/// Small budgets, and pages of 3 rows or 100 bytes: a walk takes several
/// pages, `delta` often does not fit one, and a large value is a page alone.
fn small() -> Config {
    Config {
        close_budget_ms: 400,
        stall_after_ms: 5_000,
        give_up_after_ms: 60_000,
        page_rows: 3,
        page_bytes: 100,
        clean_rows: 3,
    }
}
const HALF: u64 = 1 << 63;
fn split_half(r: &mut Run) -> String {
    r.start(0, Kind::Split { at: HALF }).unwrap()
}
/// A map of two entries, shard 0 and shard 1, built by a clean split.
fn two(seed: u64) -> Run {
    let mut r = Run::new(seed, small());
    split_half(&mut r);
    assert!(r.go(5_000, 2), "the clean split did not finish");
    settled(&r.w, &mut r.c, "two");
    assert_eq!(r.w.map().entries.len(), 2);
    r
}

#[test]
fn a_clean_split_then_merges_back_on_either_side() {
    let mut r = two(1);
    assert_eq!(r.w.map().entries[1].target, shard(1));
    // Shard 1 gives its range back to shard 0, its left neighbour.
    r.start(
        HALF,
        Kind::Merge {
            keep: directory::Keep::Left,
        },
    )
    .unwrap();
    assert!(r.go(5_000, 2));
    settled(&r.w, &mut r.c, "merged left");
    assert_eq!(r.w.map().entries.len(), 1);
    assert_eq!(r.w.map().entries[0].target, shard(0));
    // Shard 1 owns nothing now and refuses everything with `moved`.
    let key = b"key1";
    let a = mapped::key_request(&mut r.w.ctx(&shard(1), true), key, KeyOp::Get).unwrap();
    assert!(matches!(
        parse_refusal(a.0, &a.1),
        Some((Answer::Moved(_), _))
    ));
    // A new split uses shard 2, never 1 again; then 0 gives everything to 2.
    split_half(&mut r);
    assert!(r.go(5_000, 2));
    assert_eq!(r.w.map().entries[1].target, shard(2));
    r.start(
        0,
        Kind::Merge {
            keep: directory::Keep::Right,
        },
    )
    .unwrap();
    assert!(r.go(5_000, 2));
    settled(&r.w, &mut r.c, "merged right");
    assert_eq!(r.w.map().entries.len(), 1);
    assert_eq!(r.w.map().entries[0].target, shard(2));
    assert!(r.c.acked > 30, "{}", r.c.acked);
}

/// Section 6, the copy's pace: after each page of `copying` the source's
/// row and alarm name a later time ([`page_gap`]), and a write to the half
/// it keeps, sent between two pages, is served by it; a write to the moving
/// half is served too, and reaches the target through `delta`.
#[test]
fn a_copying_source_waits_between_pages_and_serves_what_it_keeps() {
    let mut r = Run::new(5, small());
    let source = split_half(&mut r);
    let kept = (0..)
        .map(|i| format!("kept{i}").into_bytes())
        .find(|k| directory::point(k) < HALF)
        .unwrap();
    let moving = (0..)
        .map(|i| format!("moving{i}").into_bytes())
        .find(|k| directory::point(k) >= HALF)
        .unwrap();
    let put = |n: usize| KeyOp::Put {
        value: format!("v{n}").into_bytes(),
        options: PutOptions::default(),
    };
    let (mut paced, mut last) = (0, 0);
    for n in 0..5_000 {
        let Some((t, name)) = r.w.next_alarm() else {
            break;
        };
        r.w.now.set(r.w.now.get().max(t));
        let before = r.w.change_row(&source);
        r.w.fire(&name);
        one_server(&r.w, &r.c, "after an alarm");
        let after = r.w.change_row(&source);
        if name == source
            && let (Some(b), Some(a)) = (&before, &after)
            && a.step == Step::Copying
            && a.pages > b.pages
        {
            let now = r.w.now.get();
            assert!(a.retry_at >= now + PAGE_GAP_MIN_MS, "{a:?} at {now}");
            let alarm = r.w.actors[&source].borrow().alarm;
            assert!(alarm.is_some_and(|t| t > now), "{alarm:?} at {now}");
            // Between two pages: the kept half and the moving half both
            // answer.
            for key in [&kept, &moving] {
                let a = r.w.client(&source, key, put(n)).unwrap();
                assert_eq!(a.0, 200, "{}", String::from_utf8_lossy(&a.1));
            }
            last = n;
            paced += 1;
        }
        if r.w.quiescent() {
            break;
        }
    }
    assert!(paced >= 3, "{paced} paced pages");
    assert!(r.w.quiescent(), "the split did not end");
    assert_eq!(r.w.map().entries.len(), 2);
    for (key, at) in [(&kept, &source), (&moving, &r.w.map().entries[1].target)] {
        let a = r.w.client(at, key, KeyOp::Get).unwrap();
        assert_eq!(a.0, 200, "{}", String::from_utf8_lossy(&a.1));
        assert!(
            a.1.windows(format!("v{last}").len())
                .any(|w| w == format!("v{last}").as_bytes()),
            "{key:?}"
        );
    }
}

/// Section 6, the pace and `delta`: once the walk has ended, writes to the
/// moving range arrive faster than one page per gap drains them. A `delta`
/// that does not fit one page is sent without the gap, so it catches up and
/// the change fences; paced, it would never fit and the change would give
/// up after copying for nothing.
#[test]
fn a_delta_that_does_not_fit_a_page_catches_up_unpaced() {
    let mut r = Run::new(6, small());
    let source = split_half(&mut r);
    let walked = |r: &Run| {
        r.w.change_row(&source)
            .is_some_and(|c| c.step == Step::Copying && c.cursor == WALKED && c.have.is_some())
    };
    for _ in 0..2_000 {
        if walked(&r) {
            break;
        }
        let (t, name) = r.w.next_alarm().unwrap();
        r.w.now.set(r.w.now.get().max(t));
        r.w.fire(&name);
    }
    assert!(walked(&r), "the walk did not end");
    // Eight fresh keys of the moving range per millisecond (at most 20 per
    // step), from here on: a page carries three.
    let (mut last, mut fresh) = (r.w.now.get(), 0u64);
    let mut fenced = false;
    for _ in 0..150 {
        if r.w
            .change_row(&source)
            .is_none_or(|c| c.step != Step::Copying)
        {
            fenced = true;
            break;
        }
        let (t, name) = r.w.next_alarm().unwrap();
        let now = r.w.now.get().max(t);
        r.w.now.set(now);
        for _ in 0..((now - last) * 8).min(20) {
            let key = loop {
                fresh += 1;
                let k = format!("hot{fresh}").into_bytes();
                if directory::point(&k) >= HALF {
                    break k;
                }
            };
            let put = KeyOp::Put {
                value: b"x".to_vec(),
                options: PutOptions::default(),
            };
            let a = r.w.client(&source, &key, put).unwrap();
            assert_eq!(a.0, 200, "{}", String::from_utf8_lossy(&a.1));
        }
        last = now;
        r.w.fire(&name);
    }
    assert!(
        fenced,
        "never fenced: {:?}, delta {:?}",
        r.w.change_row(&source),
        r.w.ctx(&source, true)
            .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
    );
    r.finish("a delta that caught up");
}

#[test]
fn setup_shape_is_reached_through_splits() {
    let mut r = Run::new(2, small());
    for n in 2..=SHARDS {
        let (lo, at) = widest_cut(&r.w.map()).unwrap();
        r.start(lo, Kind::Split { at }).unwrap();
        assert!(r.go(5_000, 2));
        assert_eq!(r.w.map().entries.len() as u64, n);
    }
    settled(&r.w, &mut r.c, "setup");
    let names = Names::new("kv", "m");
    let want = shape_cuts(SHARDS).unwrap();
    for (e, n) in r.w.map().entries.iter().zip(0..) {
        let point = e.lo;
        assert_eq!(
            names.shard_number(&e.target).unwrap(),
            shape_shard(SHARDS, point).unwrap(),
            "entry {n}"
        );
    }
    assert_eq!(want.len() as u64, SHARDS - 1);
}

#[test]
fn one_change_at_a_time_and_a_late_begin_never_holds_the_lock() {
    let mut r = two(3);
    // Shard 0 starts a split; shard 1 asks too and is refused busy.
    let s0 = r.start(0, Kind::Split { at: 1 << 62 }).unwrap();
    r.w.fire(&s0);
    assert!(r.w.keeper_busy());
    r.start(
        HALF,
        Kind::Split {
            at: HALF + (1 << 62),
        },
    )
    .unwrap();
    // The first `begin` of shard 1 runs late; its retry is refused busy and
    // shard 1 forgets the change.
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |from, _, op, _| {
            if from == "kv/m.1" && op == "begin" {
                n += 1;
                if n == 1 {
                    return Fate::Late;
                }
            }
            Fate::Deliver
        }
    }));
    r.w.fire(&shard(1));
    r.w.now.set(r.w.now.get() + 2_000);
    r.w.fire(&shard(1));
    assert!(r.w.change_row(&shard(1)).is_none(), "refused busy");
    // Shard 0's change finishes; the late `begin` then arrives at a free
    // keeper and is answered as recorded: busy, no grant.
    r.w.f.borrow_mut().script = None;
    r.w.faults(false);
    let late = r.w.late.borrow_mut().pop().unwrap();
    assert!(r.go(5_000, 1));
    let a = r.w.deliver(&late.0, &late.1, &late.2, &late.3).unwrap();
    assert_eq!(a.0, 409, "{}", String::from_utf8_lossy(&a.1));
    assert!(!r.w.keeper_busy());
    settled(&r.w, &mut r.c, "late begin");
}

#[test]
fn cancel_before_the_seal_and_never_after() {
    // Cancelled while copying.
    let mut r = Run::new(4, small());
    let s = split_half(&mut r);
    r.w.fire(&s);
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("cancelled while copying");
    assert_eq!(r.w.map().entries.len(), 1);
    // Cancelled before the grant: recorded, done once the keeper answers.
    let mut r = Run::new(5, small());
    let s = split_half(&mut r);
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("cancelled before the grant");
    assert_eq!(r.w.map().entries.len(), 1);
    // After the seal it is refused, and the change completes.
    let mut r = Run::new(6, small());
    let s = split_half(&mut r);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| {
        if op == "commit" {
            Fate::LostBefore
        } else {
            Fate::Deliver
        }
    }));
    for _ in 0..20 {
        r.w.now.set(r.w.now.get() + 10);
        r.w.fire(&s);
        if r.w.change_row(&s).is_some_and(|c| c.step == Step::Sealed) {
            break;
        }
    }
    assert_eq!(r.w.change_row(&s).unwrap().step, Step::Sealed);
    let (status, why) = r.cancel(&s);
    assert_eq!(status, 409, "{why}");
    r.finish("not cancelled after the seal");
    assert_eq!(r.w.map().entries.len(), 2);
}

#[test]
fn a_directory_refusal_at_commit_undoes_a_sealed_change() {
    let mut r = Run::new(7, small());
    split_half(&mut r);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut done = false;
        move |_, _, op, _| {
            if op == "commit" && !done {
                done = true;
                return Fate::BumpThenDeliver;
            }
            Fate::Deliver
        }
    }));
    r.finish_with_faults();
    let map = r.w.map();
    assert_eq!(map.entries.len(), 1, "{map:?}");
    assert_eq!(map.entries[0].target, shard(0));
    // The undone change was not committed; a new one goes through.
    split_half(&mut r);
    r.finish("after the refusal");
    assert_eq!(r.w.map().entries.len(), 2);
}
impl Run {
    /// Runs with the faults as set, then finishes without them.
    fn finish_with_faults(&mut self) {
        let _ = self.go(400, 2);
        self.finish("faults");
    }
}

#[test]
fn a_late_seal_after_a_reopening_moves_nothing() {
    for late in [true, false] {
        let mut r = Run::new(8, small());
        let s = split_half(&mut r);
        r.w.faults(true);
        // The first last page is applied and its answer lost (or it runs
        // late); every call to the target then fails until the budget runs
        // out and the source reopens in the next round.
        let reached = std::rc::Rc::new(Cell::new(false));
        r.w.f.borrow_mut().script = Some(Box::new({
            let mut seen_last = false;
            let mut blocked = 0;
            let reached = reached.clone();
            move |_, to, op, body| {
                if op == "page" && !seen_last && Page::decode(body).is_ok_and(|p| p.last > 0) {
                    seen_last = true;
                    reached.set(true);
                    return if late { Fate::Late } else { Fate::LostAfter };
                }
                if seen_last && to == "kv/m.1" && blocked < 6 {
                    blocked += 1;
                    return Fate::LostBefore;
                }
                Fate::Deliver
            }
        }));
        let mut reopened = false;
        for _ in 0..200 {
            reopened |= r.w.change_row(&s).is_some_and(|c| c.reopenings > 0);
            if r.go(1, 2) {
                break;
            }
        }
        assert!(reached.get(), "a last page was lost or late");
        assert!(reopened, "the source reopened");
        r.finish(&format!("late seal (late={late})"));
        assert_eq!(r.w.map().entries.len(), 2);
    }
}

/// Every interleaving the crash table lists, for one change: the given
/// actor killed at its `k`-th storage call or call, for every `k`, with
/// unflushed commits lost (`upload` 0) or surviving (`upload` 1).
fn sweep(kind: &str, who: &str, upload: f64) {
    let mut runs = 0;
    // Every kill, or with a gate the part of them that a run of its size takes.
    let (parts, part) = part_of(1);
    for k in (1u64..).filter(|k| *k as usize % parts == part) {
        let mut r = match kind {
            // One seed for every `k`: runs differ only by the kill.
            "split" => Run::new(100, small()),
            _ => two(100),
        };
        match kind {
            "split" => drop(split_half(&mut r)),
            "merge-left" => drop(r.start(
                HALF,
                Kind::Merge {
                    keep: directory::Keep::Left,
                },
            )),
            _ => drop(r.start(
                0,
                Kind::Merge {
                    keep: directory::Keep::Right,
                },
            )),
        }
        {
            let mut f = r.w.f.borrow_mut();
            f.on = true;
            f.ops.clear();
            f.kill_at = Some((who.into(), k));
            f.p.upload = upload;
        }
        let _ = r.go(3_000, 1);
        let killed = r.w.f.borrow().kills > 0;
        r.finish(&format!("{kind}: {who} killed at {k}, upload {upload}"));
        runs += 1;
        if !killed {
            break;
        }
    }
    assert!(runs > 10, "{kind} {who}: {runs} runs");
}
#[test]
fn split_kills_of_the_source() {
    sweep("split", "kv/m.0", 0.0);
    sweep("split", "kv/m.0", 1.0);
}
#[test]
fn split_kills_of_the_target() {
    sweep("split", "kv/m.1", 0.0);
    sweep("split", "kv/m.1", 1.0);
}
#[test]
fn split_kills_of_the_keeper() {
    sweep("split", KEEPER, 0.0);
    sweep("split", KEEPER, 1.0);
}
#[test]
fn merge_kills_of_the_source() {
    sweep("merge-left", "kv/m.1", 0.0);
    sweep("merge-left", "kv/m.1", 1.0);
    sweep("merge-right", "kv/m.0", 0.0);
}
#[test]
fn merge_kills_of_the_target() {
    sweep("merge-left", "kv/m.0", 0.0);
    sweep("merge-left", "kv/m.0", 1.0);
    sweep("merge-right", "kv/m.1", 0.0);
}
#[test]
fn merge_kills_of_the_keeper() {
    sweep("merge-left", KEEPER, 0.0);
    sweep("merge-right", KEEPER, 1.0);
}

/// Seeds of random schedules: kills of any actor, lost and late calls and
/// answers, background uploads, flushes still uploading, lost alarms,
/// cancels, a foreign change of the map, splits and merges one after the
/// other. `WASMKEEP_SHARD_SEEDS` runs more.
#[test]
fn random_schedules() {
    let seeds: u64 = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(sized(200) as u64);
    let (mut kills, mut outcomes) = (0, BTreeMap::<String, u64>::new());
    let (mut pages, mut drops_more, mut heard) = (0, 0, 0);
    for seed in 0..seeds {
        let mut r = Run::new(10_000 + seed, small());
        let mut rng = Rng::new(seed);
        {
            let mut f = r.w.f.borrow_mut();
            f.p = Probs {
                kill: 0.004,
                lost_before: 0.05,
                lost_after: 0.05,
                late: 0.04,
                upload: [0.0, 0.3, 1.0][(seed % 3) as usize],
                uploading: 0.03,
                alarm_lost: 0.02,
                duplicate: 0.03,
            };
        }
        // Late calls stay pending from one change into the next.
        r.w.carry_late.set(true);
        for change in 0..4 {
            // `start` itself under faults.
            r.w.faults(true);
            let map = r.w.map();
            let started = if map.entries.len() > 1 && rng.chance(0.4) {
                let i = 1 + rng.below(map.entries.len() as u64 - 1) as usize;
                let keep = if rng.chance(0.5) {
                    directory::Keep::Left
                } else {
                    directory::Keep::Right
                };
                let lo = if keep == directory::Keep::Left {
                    map.entries[i].lo
                } else {
                    map.entries[i - 1].lo
                };
                r.start(lo, Kind::Merge { keep })
            } else {
                let (lo, at) = widest_cut(&map).unwrap();
                r.start(lo, Kind::Split { at })
            };
            let merge = started.is_ok() && r.w.map().entries.len() > 1 && {
                let rows = r.w.change_row(started.as_ref().unwrap());
                matches!(rows.and_then(|c| c.kind), Some(Kind::Merge { .. }))
            };
            let Ok(source) = started else {
                r.finish(&format!("seed {seed}, change {change} not started"));
                continue;
            };
            if rng.chance(0.1) {
                r.w.f.borrow_mut().script = Some(Box::new({
                    let mut done = false;
                    move |_, _, op, _| {
                        if op == "commit" && !done {
                            done = true;
                            return Fate::BumpThenDeliver;
                        }
                        Fate::Random
                    }
                }));
            }
            let cancel_at = rng.chance(0.2).then(|| rng.below(60) as usize);
            for i in 0..300 {
                if cancel_at == Some(i) {
                    let _ = r.cancel(&source);
                }
                if r.go(1, 2) {
                    break;
                }
            }
            r.finish(&format!("seed {seed}, change {change}"));
            let (_, body) = r.w.deliver(DRIVER, &source, "status", &[]).unwrap();
            let st = ShardStatus::decode(&body).unwrap();
            let what = st.outcomes.first().map_or("none".into(), |o| {
                o.2.split(':').next().unwrap_or_default().to_owned()
            });
            *outcomes
                .entry(format!("{}{what}", if merge { "merge " } else { "" }))
                .or_default() += 1;
        }
        // The late calls still pending arrive after the last change.
        r.w.carry_late.set(false);
        r.finish(&format!("seed {seed}, late calls drained"));
        kills += r.w.f.borrow().kills;
        // No restore: no copy is ever kept, no call refused for its caller.
        assert_eq!(r.w.refused.get(), 0, "seed {seed}: kept or stale");
        heard += r.w.heard.get();
        let calls = r.w.calls.borrow();
        pages += calls.get("page").copied().unwrap_or(0);
        drops_more += calls.get("drop more").copied().unwrap_or(0);
    }
    // The schedules reach what they are for.
    gated::coverage();
    let n = |k: &str| outcomes.get(k).copied().unwrap_or(0);
    assert!(pages > seeds * 20, "{pages} pages");
    assert!(drops_more > 0, "no drop left rows for a next call");
    assert!(heard > seeds * 20, "{heard} calls to a target that heard");
    assert!(kills >= seeds, "{kills} kills");
    assert!(n("done") >= seeds, "{outcomes:?}");
    assert!(n("merge done") >= seeds / 4, "{outcomes:?}");
    assert!(
        n("cancelled") + n("merge cancelled") >= seeds / 10,
        "{outcomes:?}"
    );
}

#[test]
fn a_stalled_change_is_reported_then_gives_up() {
    let config = Config {
        stall_after_ms: 1_000,
        give_up_after_ms: 5_000,
        ..small()
    };
    let mut r = Run::new(9, config);
    let s = split_half(&mut r);
    // No page of `delta` reaches the target: the copy never ends.
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, body| {
        if op == "page" && Page::decode(body).is_ok_and(|p| p.after == WALKED) {
            Fate::LostBefore
        } else {
            Fate::Deliver
        }
    }));
    let mut stalled = false;
    for _ in 0..400 {
        r.c.op(&r.w);
        let _ = r.go(1, 0);
        let (_, body) = r.w.deliver(DRIVER, &s, "status", &[]).unwrap();
        let st = ShardStatus::decode(&body).unwrap();
        stalled |= st.change.as_ref().is_some_and(|c| c.stalled);
        if st.change.is_none() {
            assert!(stalled, "reported stalled before giving up");
            assert!(st.outcomes[0].2 == "cancelled", "{:?}", st.outcomes);
            break;
        }
    }
    assert!(r.w.change_row(&s).is_none(), "gave up");
    r.finish("gave up");
    assert_eq!(r.w.map().entries.len(), 1);
}

#[test]
fn a_key_leaves_delta_only_on_the_answer_naming_its_page() {
    // After a reopening, `delta` pages flow while the next fence waits. One
    // of them runs late and lands just before the next page, which the
    // target then skips: the keys of the skipped page (written after the
    // late one was built) must stay in `delta`.
    let mut reached = 0;
    for seed in 0..12 {
        let mut r = Run::new(200 + seed, small());
        split_half(&mut r);
        r.w.faults(true);
        r.deliver_late = false;
        let phase = std::rc::Rc::new(Cell::new(0));
        r.w.f.borrow_mut().script = Some(Box::new({
            let phase = phase.clone();
            move |_, _, op, body| {
                let Some(page) = (op == "page").then(|| Page::decode(body).ok()).flatten() else {
                    return Fate::Deliver;
                };
                match phase.get() {
                    // Every last page is lost until the source reopens.
                    0 | 1 if page.last > 0 => {
                        phase.set(1);
                        Fate::LostBefore
                    }
                    1 if page.after == WALKED => {
                        phase.set(2);
                        Fate::Late
                    }
                    2 => {
                        phase.set(3);
                        Fate::LateFirst
                    }
                    _ => Fate::Deliver,
                }
            }
        }));
        for _ in 0..600 {
            r.c.op(&r.w);
            r.c.op(&r.w);
            if r.go(1, 2) {
                break;
            }
        }
        if phase.get() == 3 {
            reached += 1;
        }
        r.finish(&format!("late delta page, seed {seed}"));
    }
    assert!(reached >= 6, "the late page landed first in {reached} runs");
}

#[test]
fn a_lost_answer_ending_the_walk_still_counts_toward_giving_up() {
    // The page that ends the walk is applied and its answer lost: the source
    // learns the end from `progress`. No last page ever arrives after that.
    let config = Config {
        stall_after_ms: 1_000,
        give_up_after_ms: 5_000,
        ..small()
    };
    let mut r = Run::new(12, config);
    let s = split_half(&mut r);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut lost_end = false;
        move |_, _, op, body| {
            let Some(p) = (op == "page").then(|| Page::decode(body).ok()).flatten() else {
                return Fate::Deliver;
            };
            if p.end == WALKED && p.after != WALKED && !lost_end {
                lost_end = true;
                Fate::LostAfter
            } else if p.after == WALKED {
                Fate::LostBefore
            } else {
                Fate::Deliver
            }
        }
    }));
    let mut stalled = false;
    for _ in 0..600 {
        r.c.op(&r.w);
        let _ = r.go(1, 0);
        let (_, body) = r.w.deliver(DRIVER, &s, "status", &[]).unwrap();
        let st = ShardStatus::decode(&body).unwrap();
        stalled |= st.change.as_ref().is_some_and(|c| c.stalled);
        if st.change.is_none() {
            break;
        }
    }
    assert!(stalled, "reported stalled");
    assert!(r.w.change_row(&s).is_none(), "gave up");
    r.finish("gave up after a lost end of walk");
    assert_eq!(r.w.map().entries.len(), 1);
}

#[test]
fn a_grant_never_outlives_the_row_that_asked_for_it() {
    // `start` commits `asked` while its flush is still uploading; the alarm
    // asks the keeper; the answer is lost; the source dies and comes back
    // from its bucket. The keeper must not hold a grant nobody drives.
    let mut r = Run::new(13, small());
    r.w.faults(true);
    r.w.f.borrow_mut().p.uploading = 1.0;
    let started = r.start(0, Kind::Split { at: HALF });
    assert!(started.unwrap_err().contains("still uploading"));
    let s = shard(0);
    r.w.f.borrow_mut().p.uploading = 0.0;
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| {
        if op == "begin" {
            Fate::LostAfter
        } else {
            Fate::Deliver
        }
    }));
    r.w.fire(&s);
    r.w.kill(&s);
    r.finish("an orphan grant");
    assert_eq!(r.w.map().entries.len(), 2, "the change went through");
}

#[test]
fn nothing_leaves_the_source_that_the_bucket_does_not_hold() {
    // After a reopening, `delta` pages flow. A plain write of the moving
    // range goes out in one; then the source dies. Had the page left before
    // the flush, the target would keep a write the source lost.
    let mut reached = 0;
    for seed in 0..8 {
        let mut r = Run::new(300 + seed, small());
        let s = split_half(&mut r);
        r.w.faults(true);
        let reopened = std::rc::Rc::new(Cell::new(false));
        r.w.f.borrow_mut().script = Some(Box::new({
            let reopened = reopened.clone();
            move |_, _, op, body| match (op == "page").then(|| Page::decode(body).ok()).flatten() {
                Some(p) if p.last > 0 && !reopened.get() => Fate::LostBefore,
                _ => Fate::Deliver,
            }
        }));
        for _ in 0..200 {
            if r.w.change_row(&s).is_some_and(|c| c.reopenings > 0) {
                reopened.set(true);
                break;
            }
            let _ = r.go(1, 1);
        }
        if !reopened.get() {
            r.finish("no reopening");
            continue;
        }
        // A plain write of the moving range, acknowledged, not flushed.
        // One not in `delta` yet: its entry is as new as the write.
        let in_delta =
            r.w.ctx(&s, true)
                .query("SELECT key FROM wasmkeep_shard_delta", &[])
                .unwrap();
        let fresh = r.c.keys.iter().find(|k| {
            directory::point(k) >= HALF
                && !in_delta
                    .iter()
                    .any(|row| row[0] == Value::Blob((*k).clone()))
        });
        let Some(key) = fresh.cloned() else {
            r.finish("every key in delta");
            continue;
        };
        let value = format!("plain{seed}").into_bytes();
        let put = KeyOp::Put {
            value: value.clone(),
            options: PutOptions {
                durable: false,
                ..PutOptions::default()
            },
        };
        if r.w.gated(&s) {
            r.c.send(&r.w, s.clone(), key.clone(), put);
            assert!(!r.c.pending.is_empty());
        } else {
            let a = r.w.client(&s, &key, put).unwrap();
            if a.0 != 200 {
                r.finish("refused");
                continue;
            }
            r.c.known
                .get_mut(&key)
                .unwrap()
                .not_yet_durable(&r.w, &s, Some(value));
        }
        let pages = r.w.calls.borrow().get("page").copied().unwrap_or(0);
        // The source's next step, once the copy's pace allows it (section 6).
        if let Some(c) = r.w.change_row(&s) {
            r.w.now.set(r.w.now.get().max(c.retry_at));
        }
        r.w.fire(&s);
        if r.w.calls.borrow().get("page").copied().unwrap_or(0) > pages {
            reached += 1;
        }
        r.w.kill(&s);
        r.c.collect(&r.w);
        // Its hold is released as its next alarm would, then it serves what
        // its bucket holds: that is what stays.
        let now = r.w.now.get();
        assert!(change::released(&mut r.w.ctx(&s, true), now));
        if let Ok((st, body)) = r.w.client(&s, &key, KeyOp::Get)
            && parse_refusal(st, &body).is_none()
        {
            let v = (st == 200).then(|| crate::kv::decode_entry(&body).unwrap().value);
            r.c.known.get_mut(&key).unwrap().read(&r.w, &s, v, &key);
        }
        r.finish(&format!("plain write in a delta page, seed {seed}"));
    }
    assert!(
        reached >= 4,
        "a delta page went after the write in {reached} runs"
    );
}

#[test]
fn a_late_cancel_never_cancels_the_next_change() {
    let mut r = Run::new(14, small());
    let s = split_half(&mut r);
    r.w.fire(&s);
    let first = r.w.change_row(&s).unwrap();
    assert!(r.go(5_000, 1));
    // The next change on the same shard: a cancel naming the first, by its
    // request or its op, is refused; one naming this change is not.
    r.start(0, Kind::Split { at: 1 << 62 }).unwrap();
    r.w.fire(&s);
    let second = r.w.change_row(&s).unwrap();
    assert!(second.op.is_some() && second.op != first.op);
    for (op, request) in [(0, first.request.clone()), (first.op.unwrap(), vec![])] {
        let mut b = Writer::default();
        b.u64(op).bytes(&request);
        let (status, body) = r.w.deliver(DRIVER, &s, "cancel", &b.finish()).unwrap();
        assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    }
    assert_eq!(r.w.change_row(&s).unwrap().step, Step::Copying);
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("the second change cancelled");
    assert_eq!(r.w.map().entries.len(), 2);
}

/// Runs a split until its target holds the change in `step`; answers the
/// target, the `op` and its body.
fn has_change(copy: &Snapshot) -> bool {
    let q = "SELECT count(*) FROM wasmkeep_shard_change";
    restore(copy)
        .query_row(q, [], |r| r.get::<_, i64>(0))
        .unwrap_or(0)
        > 0
}
fn target_at(r: &mut Run, s: &str, step: Step) -> (String, Vec<u8>) {
    for _ in 0..2_000 {
        let t =
            r.w.change_row(s)
                .and_then(|c| c.peer.zip(c.op))
                .filter(|(t, _)| r.w.change_row(t).is_some_and(|c| c.step == step));
        if let Some((t, op)) = t {
            let mut b = Writer::default();
            b.u64(op);
            return (t, b.finish());
        }
        assert!(!r.go(1, 0), "the change ended first");
    }
    panic!("the target never reached {step:?}");
}

#[test]
fn a_retried_done_is_answered_only_once_the_end_is_in_the_bucket() {
    // The target commits `done` while its flush is still uploading, and the
    // source retries. Had the retry answered 200 at once, the source would
    // end the change; a target restored from its bucket would then hold its
    // `change` row again and refuse every later change of the shard.
    let mut r = Run::new(16, small());
    let s = split_half(&mut r);
    let (t, op) = target_at(&mut r, &s, Step::Open);
    r.w.faults(true);
    r.w.f.borrow_mut().p.uploading = 1.0;
    let first = r.w.deliver(&s, &t, "done", &op).unwrap();
    assert_eq!(first.0, 503, "{}", String::from_utf8_lossy(&first.1));
    assert!(r.w.change_row(&t).is_none(), "committed, not in the bucket");
    let retry = r.w.deliver(&s, &t, "done", &op).unwrap();
    assert_eq!(retry.0, 503, "a retry answered before the end landed");
    r.w.f.borrow_mut().p.uploading = 0.0;
    assert_eq!(r.w.deliver(&s, &t, "done", &op).unwrap().0, 200);
    r.w.kill(&t);
    assert!(r.w.change_row(&t).is_none(), "the restored target holds it");
    // The source did not send that `done`: it has not cleaned. It deletes
    // nothing on an end it did not ask for, and the change is over.
    r.w.faults(false);
    let rows = |w: &World| w.held_by(&s).into_keys().collect::<Vec<_>>();
    let before = rows(&r.w);
    for _ in 0..100 {
        r.w.now.set(r.w.now.get() + 5_000);
        r.w.fire(&s);
    }
    assert!(r.w.change_row(&s).is_none() && r.w.map().entries.len() == 2);
    assert_eq!(rows(&r.w), before);
}

#[test]
fn a_cancel_is_answered_only_once_it_is_in_the_bucket() {
    // Answered before, a shard that dies then would begin again from its bucket
    // with the change going on, and the operator would think it cancelled.
    for (seed, step) in [Step::Asked, Step::Copying, Step::Closed]
        .into_iter()
        .enumerate()
    {
        let mut r = Run::new(16 + seed as u64, small());
        let s = split_half(&mut r);
        // Its last page lost, the source stays closed.
        r.w.faults(true);
        r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, body| {
            if op == "page" && change::Page::decode(body).is_ok_and(|p| p.last > 0) {
                return Fate::LostBefore;
            }
            Fate::Deliver
        }));
        for _ in 0..2_000 {
            if r.w.change_row(&s).is_some_and(|c| c.step == step) {
                break;
            }
            let _ = r.go(1, 0);
        }
        let row = r.w.change_row(&s).unwrap();
        assert_eq!(row.step, step);
        let mut b = Writer::default();
        b.u64(0).bytes(&row.request);
        let ask = b.finish();
        r.w.f.borrow_mut().p.uploading = 1.0;
        for _ in 0..2 {
            assert_eq!(
                r.w.deliver(DRIVER, &s, "cancel", &ask).unwrap().0,
                503,
                "{step:?}"
            );
        }
        r.w.kill(&s);
        r.w.f.borrow_mut().p.uploading = 0.0;
        assert_eq!(
            r.w.deliver(DRIVER, &s, "cancel", &ask).unwrap().0,
            200,
            "{step:?}"
        );
        r.w.kill(&s);
        r.w.faults(false);
        let c = r.w.change_row(&s).unwrap();
        assert!(c.cancel || c.step == Step::Cancelling, "{step:?}: {c:?}");
        r.finish("cancelled");
        assert_eq!(r.w.map().entries.len(), 1, "{step:?}");
    }
}

#[test]
fn a_retried_drop_is_answered_only_once_the_end_is_in_the_bucket() {
    // The same for a cancelled change: the last `drop` commits while its
    // flush is still uploading; no retry ends it before the bucket has it.
    // Half of the uploads are still on their way: what the target has heard, or
    // the end of its change, or both.
    let (mut refused, mut only_here) = (0, 0);
    for seed in 17..37 {
        let mut r = Run::new(seed, small());
        let s = split_half(&mut r);
        let (t, op) = target_at(&mut r, &s, Step::Incoming);
        assert_eq!(r.cancel(&s).0, 200);
        r.w.faults(true);
        r.w.f.borrow_mut().p.uploading = 0.5;
        for _ in 0..40 {
            // Look while the reply can still be held. The caller cannot
            // use even a 503 until the end of the change has landed.
            let receipt =
                r.w.dispatch(&r.w.incarnation(&s), &s, &t, "drop", &op)
                    .unwrap();
            let local = has_change(&r.w.actors[&t].borrow().bucket) && r.w.change_row(&t).is_none();
            if local && r.w.gated(&t) {
                assert!(receipt.get().is_none());
            }
            let (st, body) = r.w.wait(&t, receipt).unwrap();
            let there = has_change(&r.w.actors[&t].borrow().bucket);
            let ended = st == 200 && body == [0, 0, 0, 0, 0, 0, 0, 1];
            assert!(
                !(ended && there),
                "a drop answered ended before the end landed"
            );
            refused += u32::from(st == 503);
            only_here += u32::from(st == 503 && local);
            if ended {
                break;
            }
        }
        r.w.f.borrow_mut().p.uploading = 0.0;
        let (st, body) = r.w.deliver(&s, &t, "drop", &op).unwrap();
        assert_eq!((st, body), (200, vec![0, 0, 0, 0, 0, 0, 0, 1]));
        r.w.kill(&t);
        assert!(r.w.change_row(&t).is_none(), "the restored target holds it");
        r.finish("a retried drop");
        assert_eq!(r.w.map().entries.len(), 1);
    }
    assert!(
        refused >= 2 && only_here > 0,
        "{refused} refused, {only_here} ended here alone"
    );
}

#[test]
fn a_source_names_the_target_only_when_asked_and_only_past_the_commit() {
    let mut r = Run::new(7, small());
    r.w.faults(false);
    split_half(&mut r);
    let moving = (0u64..)
        .map(|i| format!("key{i}").into_bytes())
        .find(|k| directory::point(k) >= HALF)
        .unwrap();
    let staying = (0u64..)
        .map(|i| format!("key{i}").into_bytes())
        .find(|k| directory::point(k) < HALF)
        .unwrap();
    let moved = Answer::Moved(9);
    let plain = refusal(moved).unwrap();
    let mut seen = false;
    let mut steps = Vec::new();
    for _ in 0..10_000 {
        let Some(row) = r.w.change_row(&shard(0)) else {
            break;
        };
        let p = directory::point(&moving);
        let hinted = node::refuse_in(&mut r.w.ctx(&shard(0), true), moved, p, true)
            .unwrap()
            .unwrap();
        if matches!(
            row.step,
            change::Step::Committed | change::Step::Cleaning | change::Step::Finishing
        ) {
            // Past the directory's change: the hint names the target.
            assert_eq!(
                parse_refusal(hinted.0, &hinted.1),
                Some((moved, Some(shard(1))))
            );
            seen = true;
        } else {
            assert_eq!(hinted, plain, "before the commit: no hint");
        }
        // Not asked, or a point the change does not move: the 0.15 bytes.
        let asked_not = node::refuse_in(&mut r.w.ctx(&shard(0), true), moved, p, false).unwrap();
        assert_eq!(asked_not, Some(plain.clone()));
        let elsewhere = node::refuse_in(
            &mut r.w.ctx(&shard(0), true),
            moved,
            directory::point(&staying),
            true,
        )
        .unwrap();
        assert_eq!(elsewhere, Some(plain.clone()));
        // Never a hint in a `closed`.
        let closed =
            node::refuse_in(&mut r.w.ctx(&shard(0), true), Answer::Closed(50), p, true).unwrap();
        assert_eq!(closed, refusal(Answer::Closed(50)));
        // A real request: until the source has cleaned the range, it is
        // `closed` there (no hint); a `moved` from it names the target while
        // its row knows it.
        let real =
            mapped::key_request_with(&mut r.w.ctx(&shard(0), true), &moving, KeyOp::Get, true)
                .unwrap();
        match parse_refusal(real.0, &real.1) {
            Some((Answer::Moved(_), hint)) => {
                steps.push(format!("{} moved", row.step.as_str()));
                assert_eq!(hint, Some(shard(1)), "{:?}", row.step);
            }
            Some((Answer::Closed(_), None)) => steps.push(format!("{} closed", row.step.as_str())),
            None => steps.push(format!("{} served", row.step.as_str())),
            other => panic!("{other:?}"),
        }
        let (t, name) = r.w.next_alarm().unwrap();
        r.w.now.set(r.w.now.get().max(t));
        r.w.fire(&name);
    }
    assert!(seen, "the change was never seen past its commit");
    // While it cleans, the source still holds the range `closed`: a `moved`
    // from it (with the hint) comes only once the range is gone and before
    // its change row is (`finishing`, between the alarm's steps only when
    // the flush or the last calls wait).
    steps.dedup();
    assert!(steps.contains(&"cleaning closed".to_owned()), "{steps:?}");
    // The change has ended: the source's rows no longer know the target.
    let after =
        mapped::key_request_with(&mut r.w.ctx(&shard(0), true), &moving, KeyOp::Get, true).unwrap();
    assert_eq!(parse_refusal(after.0, &after.1).map(|a| a.1), Some(None));
}

#[path = "model_restore.rs"]
mod restores;

#[path = "model_repair.rs"]
mod repairs;

#[path = "model_auto.rs"]
mod autos;

#[path = "model_incarnation.rs"]
mod restored_sources;

also_gated!(
    a_clean_split_then_merges_back_on_either_side,
    a_copying_source_waits_between_pages_and_serves_what_it_keeps,
    a_delta_that_does_not_fit_a_page_catches_up_unpaced,
    setup_shape_is_reached_through_splits,
    one_change_at_a_time_and_a_late_begin_never_holds_the_lock,
    cancel_before_the_seal_and_never_after,
    a_directory_refusal_at_commit_undoes_a_sealed_change,
    a_late_seal_after_a_reopening_moves_nothing,
    split_kills_of_the_source,
    split_kills_of_the_target,
    split_kills_of_the_keeper,
    merge_kills_of_the_source,
    merge_kills_of_the_target,
    merge_kills_of_the_keeper,
    random_schedules,
    a_stalled_change_is_reported_then_gives_up,
    a_key_leaves_delta_only_on_the_answer_naming_its_page,
    a_lost_answer_ending_the_walk_still_counts_toward_giving_up,
    a_grant_never_outlives_the_row_that_asked_for_it,
    nothing_leaves_the_source_that_the_bucket_does_not_hold,
    a_late_cancel_never_cancels_the_next_change,
    a_retried_done_is_answered_only_once_the_end_is_in_the_bucket,
    a_cancel_is_answered_only_once_it_is_in_the_bucket,
    a_retried_drop_is_answered_only_once_the_end_is_in_the_bucket,
    a_source_names_the_target_only_when_asked_and_only_past_the_commit,
);
