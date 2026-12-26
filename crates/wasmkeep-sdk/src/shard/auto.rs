//! A map that reshards itself, by size (ADR 0049, amendment of
//! 2026-12-18): the keeper's policy, read and decided in its alarm.
//!
//! An automatic change is an ordinary change the keeper asks of itself: it
//! sends `start` to the source, as `Admin::split` and `Admin::merge` do, and
//! everything after is section 5 unchanged. What is here is who decides,
//! when, and what stops the deciding:
//!
//! - [`Policy`] and its bounds; [`decide`] and [`next_counts`], pure;
//! - the pattern `shard.auto`: the policy's rows on the keeper, the marks
//!   of automatic changes on the keeper and on a source;
//! - the keeper's `auto` and `policy` routes and its alarm ([`alarm`]);
//! - the source's side: the reopen limit kept with the change, the mark
//!   sent after `begin`'s ask, the outcome sent after `end`'s `op`.
use super::change;
use super::node::{
    Db, Dir, Env, Store, blob, coalesce, corrupt, flush, i, int, opt_pt, pt, sql, text, transaction,
};
use super::serve::{Says, To, ask, lay, operator};
use super::*;
use crate::Value;

/// The least and greatest reading interval, and the least `split_above`,
/// that `Admin::auto` accepts (A2). The model test sets a policy below them
/// through [`set_policy`].
pub const MIN_INTERVAL_MS: u64 = 60_000;
pub const MAX_INTERVAL_MS: u64 = 3_600_000;
pub const MIN_SPLIT_ABOVE: u64 = 1 << 20;
/// How many readings in a row may miss a shard before the policy stops.
pub const MISSED_LIMIT: u64 = 3;
/// How many `start`s in a row a shard may refuse before the policy stops.
pub const REFUSED_LIMIT: u64 = 3;
/// How long past the source's give-up a grant may stay held before the
/// policy stops on it (`check`, line `grant`).
pub const GRANT_MARGIN_MS: u64 = 15 * 60_000;

/// The policy (A2). `min_shards` and `max_numbers` are resolved by the
/// keeper when it records the policy: 0 asks for the default (the map's
/// entry count then, and four times `max_shards`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub interval_ms: u64,
    pub split_above: u64,
    pub merge_below: u64,
    pub merge_after: u64,
    pub gap_ms: u64,
    pub max_shards: u64,
    pub min_shards: u64,
    pub reopen_limit: u64,
    pub max_numbers: u64,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            interval_ms: 300_000,
            split_above: 64 << 20,
            merge_below: 16 << 20,
            merge_after: 6,
            gap_ms: 600_000,
            max_shards: 64,
            min_shards: 0,
            reopen_limit: 3,
            max_numbers: 0,
        }
    }
}
impl Policy {
    fn put(&self, w: &mut Writer) {
        w.u64(self.interval_ms)
            .u64(self.split_above)
            .u64(self.merge_below)
            .u64(self.merge_after)
            .u64(self.gap_ms)
            .u64(self.max_shards)
            .u64(self.min_shards)
            .u64(self.reopen_limit)
            .u64(self.max_numbers);
    }
    fn get(r: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            interval_ms: r.u64()?,
            split_above: r.u64()?,
            merge_below: r.u64()?,
            merge_after: r.u64()?,
            gap_ms: r.u64()?,
            max_shards: r.u64()?,
            min_shards: r.u64()?,
            reopen_limit: r.u64()?,
            max_numbers: r.u64()?,
        })
    }
    /// The bounds that hold for any policy, whatever the floors (A2): no
    /// policy flaps when `merge_below` is at most half of `split_above`.
    pub fn check_shape(&self) -> Result<(), String> {
        if self.split_above == 0 || self.merge_below > self.split_above / 2 {
            return Err("merge_below must be at most half of split_above".into());
        }
        if self.merge_after == 0 || self.reopen_limit == 0 || self.interval_ms == 0 {
            return Err("merge_after, reopen_limit and interval must be above 0".into());
        }
        if self.gap_ms < self.interval_ms {
            return Err("gap must be at least one interval".into());
        }
        if self.max_shards == 0 || self.max_shards > directory::MAX_ENTRIES as u64 {
            return Err(format!(
                "max_shards must be 1 to {}",
                directory::MAX_ENTRIES
            ));
        }
        if self.min_shards > self.max_shards {
            return Err("min_shards must be at most max_shards".into());
        }
        if self.max_numbers != 0 && self.max_numbers < self.max_shards {
            return Err("max_numbers must be at least max_shards".into());
        }
        Ok(())
    }
    /// [`Policy::check_shape`] and the floors `Admin::auto` asks for.
    pub fn check(&self) -> Result<(), String> {
        self.check_shape()?;
        if !(MIN_INTERVAL_MS..=MAX_INTERVAL_MS).contains(&self.interval_ms) {
            return Err("interval must be 1 min to 1 h".into());
        }
        if self.split_above < MIN_SPLIT_ABOVE {
            return Err("split_above must be at least 1 MiB".into());
        }
        Ok(())
    }
}

/// `auto`'s request: a policy, or off.
pub(crate) fn encode_auto(policy: Option<&Policy>) -> Vec<u8> {
    let mut w = Writer::default();
    match policy {
        None => {
            w.u64(0);
        }
        Some(p) => {
            w.u64(1);
            p.put(&mut w);
        }
    }
    w.finish()
}
pub(crate) fn decode_auto(body: &[u8]) -> Result<Option<Policy>, Error> {
    let mut r = Reader::new(body);
    match r.u64().ok_or_else(invalid)? {
        0 => Ok(None),
        1 => Ok(Some(Policy::get(&mut r).ok_or_else(invalid)?)),
        _ => Err(invalid()),
    }
}

/// The policy's state (A4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoState {
    /// No policy, or `auto(off)`; also what a keeper before 0.17 is read as.
    Off,
    /// Readings run.
    On,
    /// Readings do not run until `Admin::auto` asks again.
    Stopped {
        /// `held`, `check`, `silent`, `one key`, `refused`, `too many
        /// shards`, `reopened`, `not committed` or `no size`.
        reason: String,
        /// What was found: the first line of the check, the change's
        /// outcome, the shard.
        line: String,
        at: u64,
    },
}
/// The keeper's `policy` answer: what `Admin::summary` reports as `auto`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoStatus {
    pub state: AutoState,
    /// The policy as recorded (resolved), if one was ever set.
    pub policy: Option<Policy>,
    /// When the last reading ran (0: never), and what it found: `idle`,
    /// `waiting`, `at max`, `missed`, or the change it started.
    pub last_at: u64,
    pub found: String,
}
impl AutoStatus {
    pub fn off() -> Self {
        Self {
            state: AutoState::Off,
            policy: None,
            last_at: 0,
            found: String::new(),
        }
    }
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        match &self.state {
            AutoState::Off => {
                w.u64(0).bytes(b"").bytes(b"").u64(0);
            }
            AutoState::On => {
                w.u64(1).bytes(b"").bytes(b"").u64(0);
            }
            AutoState::Stopped { reason, line, at } => {
                w.u64(2)
                    .bytes(reason.as_bytes())
                    .bytes(line.as_bytes())
                    .u64(*at);
            }
        }
        match &self.policy {
            None => {
                w.u64(0);
            }
            Some(p) => {
                w.u64(1);
                p.put(&mut w);
            }
        }
        w.u64(self.last_at).bytes(self.found.as_bytes());
        w.finish()
    }
    /// Reads the keeper's `policy` answer; bytes after the fields are
    /// ignored.
    pub fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        let s = |r: &mut Reader<'_>| {
            String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())
        };
        let state = r.u64().ok_or_else(invalid)?;
        let (reason, line, at) = (s(&mut r)?, s(&mut r)?, r.u64().ok_or_else(invalid)?);
        let state = match state {
            0 => AutoState::Off,
            1 => AutoState::On,
            2 => AutoState::Stopped { reason, line, at },
            _ => return Err(invalid()),
        };
        let policy = match r.u64().ok_or_else(invalid)? {
            0 => None,
            1 => Some(Policy::get(&mut r).ok_or_else(invalid)?),
            _ => return Err(invalid()),
        };
        Ok(Self {
            state,
            policy,
            last_at: r.u64().ok_or_else(invalid)?,
            found: s(&mut r)?,
        })
    }
}

// ---------------------------------------------------------------------
// The decision, pure (A3, step 5).

/// One entry of the map with the bytes its shard serves for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sized {
    pub lo: u64,
    pub hi: Option<u64>,
    pub shard: String,
    pub bytes: u64,
}
/// For how many readings in a row two neighbours stayed small together,
/// keyed by both entries' `lo` and shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairCount {
    pub left: u64,
    pub right: u64,
    pub left_shard: String,
    pub right_shard: String,
    pub readings: u64,
}
/// What a reading decides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Nothing to do.
    Idle,
    /// `gap` has not passed since the last change ended.
    Gap,
    /// A shard is above `split_above` and the map has `max_shards`
    /// entries: a state, not a stop.
    AtMax,
    /// Split the entry at `lo` of `shard`, at the middle of its bytes.
    Split {
        shard: String,
        lo: u64,
        hi: Option<u64>,
    },
    /// `shard` gives its entry at `lo` to its neighbour on `keep`'s side.
    Merge {
        shard: String,
        lo: u64,
        hi: Option<u64>,
        keep: directory::Keep,
    },
}
impl std::fmt::Display for Decision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Idle => write!(f, "idle"),
            Self::Gap => write!(f, "gap"),
            Self::AtMax => write!(f, "at max"),
            Self::Split { shard, lo, .. } => write!(f, "split {shard} {lo:x}"),
            Self::Merge {
                shard, lo, keep, ..
            } => write!(
                f,
                "merge {shard} {lo:x} {}",
                if *keep == directory::Keep::Left {
                    "left"
                } else {
                    "right"
                }
            ),
        }
    }
}
/// The counts after a reading: a pair of neighbours (two shards) whose
/// bytes together are under `merge_below` counts one more reading than it
/// did, any other pair is dropped. Counts kept for another pair of entries
/// or shards are not carried.
pub fn next_counts(prev: &[PairCount], entries: &[Sized], merge_below: u64) -> Vec<PairCount> {
    let mut out = Vec::new();
    for pair in entries.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if a.shard == b.shard || a.bytes.saturating_add(b.bytes) >= merge_below {
            continue;
        }
        let before = prev
            .iter()
            .find(|c| {
                c.left == a.lo
                    && c.right == b.lo
                    && c.left_shard == a.shard
                    && c.right_shard == b.shard
            })
            .map_or(0, |c| c.readings);
        out.push(PairCount {
            left: a.lo,
            right: b.lo,
            left_shard: a.shard.clone(),
            right_shard: b.shard.clone(),
            readings: before + 1,
        });
    }
    out
}
/// A3, step 5, as a pure function of the policy (resolved), the entries and
/// their bytes, the counts after this reading, the time, and when the last
/// change of the map ended. A split is preferred to a merge; at most one
/// change; nothing within `gap` of the last change's end.
pub fn decide(
    p: &Policy,
    entries: &[Sized],
    counts: &[PairCount],
    now: u64,
    last_end: Option<u64>,
) -> Decision {
    if last_end.is_some_and(|t| now < t.saturating_add(p.gap_ms)) {
        return Decision::Gap;
    }
    let n = entries.len() as u64;
    // The largest above `split_above`, the lowest `lo` among equals.
    let big = entries
        .iter()
        .filter(|e| e.bytes > p.split_above)
        .fold(None::<&Sized>, |best, e| match best {
            Some(b) if b.bytes >= e.bytes => Some(b),
            _ => Some(e),
        });
    if let Some(e) = big {
        if n >= p.max_shards {
            return Decision::AtMax;
        }
        return Decision::Split {
            shard: e.shard.clone(),
            lo: e.lo,
            hi: e.hi,
        };
    }
    if n <= p.min_shards {
        return Decision::Idle;
    }
    // The pair with the fewest bytes together among those small for
    // `merge_after` readings; the smaller gives its entry to the other.
    let mut best: Option<(u64, usize)> = None;
    for (i, pair) in entries.windows(2).enumerate() {
        let (a, b) = (&pair[0], &pair[1]);
        let ripe = counts.iter().any(|c| {
            c.left == a.lo
                && c.right == b.lo
                && c.left_shard == a.shard
                && c.right_shard == b.shard
                && c.readings >= p.merge_after
        });
        if !ripe {
            continue;
        }
        let sum = a.bytes.saturating_add(b.bytes);
        if best.is_none_or(|(s, _)| sum < s) {
            best = Some((sum, i));
        }
    }
    let Some((_, i)) = best else {
        return Decision::Idle;
    };
    let (a, b) = (&entries[i], &entries[i + 1]);
    if a.bytes <= b.bytes {
        Decision::Merge {
            shard: a.shard.clone(),
            lo: a.lo,
            hi: a.hi,
            keep: directory::Keep::Right,
        }
    } else {
        Decision::Merge {
            shard: b.shard.clone(),
            lo: b.lo,
            hi: b.hi,
            keep: directory::Keep::Left,
        }
    }
}
/// The point a split of `[lo, hi)` cuts at (A3), from the bytes per
/// occupied point in order: the smallest `at` above `lo` such that the
/// rows below it hold at least half of the bytes; if no row is left at or
/// above that `at`, the highest occupied point. `None` when every row is
/// at one point (or there is none): nothing can be split.
pub fn middle_of(points: &[(u64, u64)], lo: u64) -> Option<u64> {
    let (first, last) = (points.first()?.0, points.last()?.0);
    if first == last {
        return None;
    }
    let total: u128 = points.iter().map(|p| u128::from(p.1)).sum();
    let mut below: u128 = 0;
    for &(point, bytes) in points {
        below += u128::from(bytes);
        if below * 2 >= total {
            let at = point
                .checked_add(1)
                .filter(|at| *at <= last)
                .unwrap_or(last);
            return (at > lo).then_some(at);
        }
    }
    Some(last)
}

// ---------------------------------------------------------------------
// The rows (A8): a pattern of their own, version 1.

pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
    name: "shard.auto",
    version: 1,
    tables: &[
        crate::schema::Table {
            name: "wasmkeep_shard_policy",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_policy (id INTEGER PRIMARY KEY CHECK (id = 1), policy BLOB, state TEXT NOT NULL, reason TEXT NOT NULL, line TEXT NOT NULL, stopped_at INTEGER NOT NULL, last_at INTEGER NOT NULL, found TEXT NOT NULL, missed INTEGER NOT NULL, refused INTEGER NOT NULL, begun INTEGER, pending TEXT, counts BLOB NOT NULL, counts_version INTEGER NOT NULL, mark INTEGER NOT NULL)",
            columns: &[
                ("id", "INTEGER"),
                ("policy", "BLOB"),
                ("state", "TEXT"),
                ("reason", "TEXT"),
                ("line", "TEXT"),
                ("stopped_at", "INTEGER"),
                ("last_at", "INTEGER"),
                ("found", "TEXT"),
                ("missed", "INTEGER"),
                ("refused", "INTEGER"),
                ("begun", "INTEGER"),
                ("pending", "TEXT"),
                ("counts", "BLOB"),
                ("counts_version", "INTEGER"),
                ("mark", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_auto_ops",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_auto_ops (op INTEGER PRIMARY KEY, at INTEGER NOT NULL, mark INTEGER NOT NULL)",
            columns: &[("op", "INTEGER"), ("at", "INTEGER"), ("mark", "INTEGER")],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_auto_change",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_auto_change (request BLOB PRIMARY KEY, reopen_limit INTEGER NOT NULL, mark INTEGER NOT NULL, why TEXT)",
            columns: &[
                ("request", "BLOB"),
                ("reopen_limit", "INTEGER"),
                ("mark", "INTEGER"),
                ("why", "TEXT"),
            ],
        },
    ],
};
/// Automatic ops kept (the keeper's last changes are listed 64).
const OPS_KEPT: u64 = 256;

pub(crate) fn init(db: &mut dyn Db) -> Result<(), Error> {
    crate::schema::ensure(&mut crate::schema::ShardDb(db), &PATTERN).map_err(sql)?;
    for t in PATTERN.tables {
        db.exec(t.ddl, &[]).map_err(sql)?;
    }
    Ok(())
}

/// The keeper's row.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    policy: Option<Policy>,
    /// `off`, `on` or `stopped`.
    state: String,
    reason: String,
    line: String,
    stopped_at: u64,
    last_at: u64,
    found: String,
    missed: u64,
    refused: u64,
    /// A reading begun and not finished.
    begun: Option<u64>,
    /// The shard the last decision's `start` went to, until it is resolved.
    pending: Option<String>,
    counts: Vec<PairCount>,
    counts_version: u64,
    /// The last decision's mark: the next is above it, whatever the clock.
    mark: u64,
}
impl Default for Row {
    fn default() -> Self {
        Self {
            policy: None,
            state: "off".into(),
            reason: String::new(),
            line: String::new(),
            stopped_at: 0,
            last_at: 0,
            found: String::new(),
            missed: 0,
            refused: 0,
            begun: None,
            pending: None,
            counts: Vec::new(),
            counts_version: 0,
            mark: 0,
        }
    }
}
fn encode_counts(c: &[PairCount]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(c.len() as u64);
    for p in c {
        w.u64(p.left)
            .u64(p.right)
            .bytes(p.left_shard.as_bytes())
            .bytes(p.right_shard.as_bytes())
            .u64(p.readings);
    }
    w.finish()
}
fn decode_counts(b: &[u8]) -> Result<Vec<PairCount>, Error> {
    let mut r = Reader::new(b);
    let s = |r: &mut Reader<'_>| {
        String::from_utf8(r.bytes().ok_or_else(corrupt)?.to_vec()).map_err(|_| corrupt())
    };
    let n = r.u64().ok_or_else(corrupt)?;
    let mut out = Vec::new();
    for _ in 0..n.min(directory::MAX_ENTRIES as u64) {
        out.push(PairCount {
            left: r.u64().ok_or_else(corrupt)?,
            right: r.u64().ok_or_else(corrupt)?,
            left_shard: s(&mut r)?,
            right_shard: s(&mut r)?,
            readings: r.u64().ok_or_else(corrupt)?,
        });
    }
    Ok(out)
}
fn load(db: &mut dyn Db) -> Result<Row, Error> {
    let rows = db
        .query(
            "SELECT policy, state, reason, line, stopped_at, last_at, found, missed, refused, begun, pending, counts, counts_version, mark FROM wasmkeep_shard_policy WHERE id = 1",
            &[],
        )
        .map_err(sql)?;
    let Some(r) = rows.first() else {
        return Ok(Row::default());
    };
    let policy = match blob(r.first()) {
        None => None,
        Some(b) => Some(Policy::get(&mut Reader::new(&b)).ok_or_else(corrupt)?),
    };
    Ok(Row {
        policy,
        state: text(r.get(1)).ok_or_else(corrupt)?,
        reason: text(r.get(2)).unwrap_or_default(),
        line: text(r.get(3)).unwrap_or_default(),
        stopped_at: int(r.get(4)).unwrap_or(0),
        last_at: int(r.get(5)).unwrap_or(0),
        found: text(r.get(6)).unwrap_or_default(),
        missed: int(r.get(7)).unwrap_or(0),
        refused: int(r.get(8)).unwrap_or(0),
        begun: int(r.get(9)),
        pending: text(r.get(10)),
        counts: decode_counts(&blob(r.get(11)).unwrap_or_default())?,
        counts_version: int(r.get(12)).unwrap_or(0),
        mark: int(r.get(13)).unwrap_or(0),
    })
}
fn save(db: &mut dyn Db, row: &Row) -> Result<(), Error> {
    let policy = row.policy.map_or(Value::Null, |p| {
        let mut w = Writer::default();
        p.put(&mut w);
        Value::Blob(w.finish())
    });
    db.exec(
        "INSERT OR REPLACE INTO wasmkeep_shard_policy (id, policy, state, reason, line, stopped_at, last_at, found, missed, refused, begun, pending, counts, counts_version, mark) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        &[
            policy,
            Value::Text(row.state.clone()),
            Value::Text(row.reason.clone()),
            Value::Text(row.line.clone()),
            i(row.stopped_at),
            i(row.last_at),
            Value::Text(row.found.clone()),
            i(row.missed),
            i(row.refused),
            row.begun.map_or(Value::Null, i),
            row.pending.clone().map_or(Value::Null, Value::Text),
            Value::Blob(encode_counts(&row.counts)),
            i(row.counts_version),
            i(row.mark),
        ],
    )
    .map_err(sql)?;
    Ok(())
}
fn status_of(row: &Row) -> AutoStatus {
    AutoStatus {
        state: match row.state.as_str() {
            "on" => AutoState::On,
            "stopped" => AutoState::Stopped {
                reason: row.reason.clone(),
                line: row.line.clone(),
                at: row.stopped_at,
            },
            _ => AutoState::Off,
        },
        policy: row.policy,
        last_at: row.last_at,
        found: row.found.clone(),
    }
}
fn stop(row: &mut Row, reason: &str, line: &str, now: u64) {
    row.state = "stopped".into();
    row.reason = reason.into();
    row.line = line.into();
    row.stopped_at = now;
    row.begun = None;
    row.pending = None;
    row.counts.clear();
}

// ---------------------------------------------------------------------
// The keeper's side.

/// Whether a policy is on, and wants its alarm.
pub(crate) fn is_on<E: Env>(env: &mut E) -> Result<bool, Error> {
    Ok(load(env)?.state == "on")
}
/// A3's rule: any event of the keeper that finds the policy `on` and no
/// alarm pending sets the alarm to now, so a rollback across an alarm (a
/// keeper of 0.16 clears it) or a lost alarm never leaves it on with no
/// reading.
pub(crate) fn wake<E: Env>(env: &mut E) -> Result<(), Error> {
    if env.alarm().is_none() && load(env)?.state == "on" {
        let now = env.now_ms();
        env.set_alarm(Some(now));
    }
    Ok(())
}
/// The keeper's `policy` route.
pub(crate) fn policy<E: Env>(env: &mut E) -> Result<(u16, Vec<u8>), Error> {
    Ok((200, status_of(&load(env)?).encode()))
}
/// The keeper's `auto` route: the policy recorded durably and the alarm
/// set, or off. The policy's floors are `Admin`'s to check; here the
/// shape, and `max_numbers` against the keeper's next number.
pub(crate) fn auto<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let asked = decode_auto(body)?;
    let Some(k) = super::keeper::numbers(env)? else {
        return Ok((409, b"refused: the map is not set up\n".to_vec()));
    };
    let mut row = load(env)?;
    match asked {
        None => {
            row.state = "off".into();
            row.begun = None;
            row.pending = None;
            row.counts.clear();
            save(env, &row)?;
            env.set_alarm(None);
        }
        Some(mut p) => {
            if let Err(why) = p.check_shape() {
                return Ok((400, format!("{why}\n").into_bytes()));
            }
            if p.min_shards == 0 {
                let map = match dir.entries(&k.directory) {
                    Ok(map) => map,
                    Err(e) => {
                        return Ok((
                            503,
                            format!("the directory did not answer: {e}\n").into_bytes(),
                        ));
                    }
                };
                p.min_shards = (map.entries.len() as u64).min(p.max_shards);
            }
            if p.max_numbers == 0 {
                p.max_numbers = p.max_shards.saturating_mul(4);
            }
            if p.max_numbers < k.next_shard {
                return Ok((
                    400,
                    format!(
                        "max_numbers must be at least the keeper's next shard number, {}\n",
                        k.next_shard
                    )
                    .into_bytes(),
                ));
            }
            row = Row {
                policy: Some(p),
                state: "on".into(),
                last_at: row.last_at,
                found: row.found,
                ..Row::default()
            };
            save(env, &row)?;
            let now = env.now_ms();
            env.set_alarm(Some(now));
        }
    }
    if !flush(env)? {
        return Ok((503, b"not durable: still uploading\n".to_vec()));
    }
    Ok((200, status_of(&row).encode()))
}
/// The model test's way to a policy below the floors.
#[cfg(test)]
pub(crate) fn set_policy<E: Env>(env: &mut E, p: Policy) -> Result<(), Error> {
    p.check_shape().map_err(Error::Invalid)?;
    let row = Row {
        policy: Some(p),
        state: "on".into(),
        ..Row::default()
    };
    save(env, &row)?;
    let now = env.now_ms();
    env.set_alarm(Some(now));
    Ok(())
}
/// Replaces the policy and keeps the rest of the row (its state, the
/// reading begun, the pending decision, the counts), for tests.
#[cfg(test)]
pub(crate) fn replace_policy(db: &mut dyn Db, p: Policy) -> Result<(), Error> {
    let mut row = load(db)?;
    row.policy = Some(p);
    save(db, &row)
}
/// The keeper's policy state, for tests.
#[cfg(test)]
pub(crate) fn status_in(db: &mut dyn Db) -> Result<AutoStatus, Error> {
    Ok(status_of(&load(db)?))
}
/// The pending decision as kept: the source and the decision's mark.
fn pending_of(shard: &str, mark: u64) -> String {
    format!("{shard} {mark}")
}
/// The shard a pending decision was sent to.
fn pending_shard(pending: &str) -> &str {
    pending.split(' ').next().unwrap_or_default()
}
/// At `begin`, before anything else (A3, step 5): the keeper grants an
/// automatic change only for the decision it is waiting on, from that
/// source, while the policy is `on`. A `start` that outlived its reading
/// (the reading after it found no change row and decided again, or the
/// policy stopped or was turned off) is refused, and its source drops it.
pub(crate) fn stands_behind(db: &mut dyn Db, caller: &str, mark: u64) -> Result<bool, Error> {
    let row = load(db)?;
    Ok(row.state == "on" && row.pending.as_deref() == Some(pending_of(caller, mark).as_str()))
}
/// At `begin`: a source's mark after the ask says the change is automatic.
/// Recorded with the grant (`op`), and the pending decision is resolved
/// whatever the answer.
pub(crate) fn on_begin(
    db: &mut dyn Db,
    caller: &str,
    mark: Option<u64>,
    granted: Option<u64>,
    now: u64,
) -> Result<(), Error> {
    let Some(mark) = mark else {
        return Ok(());
    };
    if let Some(op) = granted {
        db.exec(
            "INSERT OR REPLACE INTO wasmkeep_shard_auto_ops (op, at, mark) VALUES (?1, ?2, ?3)",
            &[i(op), i(now), i(mark)],
        )
        .map_err(sql)?;
        db.exec(
            "DELETE FROM wasmkeep_shard_auto_ops WHERE op NOT IN (SELECT op FROM wasmkeep_shard_auto_ops ORDER BY op DESC LIMIT ?1)",
            &[i(OPS_KEPT)],
        )
        .map_err(sql)?;
    }
    let mut row = load(db)?;
    if row.pending.as_deref() == Some(pending_of(caller, mark).as_str()) {
        row.pending = None;
        if granted.is_some() {
            row.refused = 0;
        }
        save(db, &row)?;
    }
    Ok(())
}
/// Whether the keeper granted `op` to an automatic change.
pub(crate) fn is_auto(db: &mut dyn Db, op: u64) -> Result<bool, Error> {
    Ok(!db
        .query(
            "SELECT 1 FROM wasmkeep_shard_auto_ops WHERE op = ?1",
            &[i(op)],
        )
        .map_err(sql)?
        .is_empty())
}
/// At `end` (or a repair's `abandon`) of an automatic change: one that did
/// not commit stops the policy (A4). `committed` is the grant's own state;
/// `outcome` (the bytes after `end`'s `op`) only names it.
pub(crate) fn on_end(
    db: &mut dyn Db,
    op: u64,
    committed: bool,
    outcome: &str,
    now: u64,
) -> Result<(), Error> {
    if committed || !is_auto(db, op)? {
        return Ok(());
    }
    let mut row = load(db)?;
    if row.state != "on" {
        return Ok(());
    }
    let reason = if outcome == "reopened" {
        "reopened"
    } else {
        "not committed"
    };
    let what = if outcome.is_empty() { "ended" } else { outcome };
    stop(&mut row, reason, &format!("op {op} {what}"), now);
    save(db, &row)
}

/// What the alarm reads through: the directory, and a call to a shard.
pub(crate) struct Reading {
    pub(crate) map: Map,
    pub(crate) views: Vec<ShardView>,
}
/// The bytes the shard the map names serves for each entry. `None` when a
/// shard does not count them, or names no serving range there.
fn sized(names: &Names, map: &Map, views: &[ShardView]) -> Option<Vec<Sized>> {
    let mut out = Vec::new();
    for e in &map.entries {
        let v = views.get(names.shard_number(&e.target)? as usize)?;
        let r = v
            .ranges
            .iter()
            .find(|r| r.state == State::Serving && r.lo <= e.lo && r.hi.is_none_or(|h| e.lo < h))?;
        out.push(Sized {
            lo: e.lo,
            hi: e.hi,
            shard: e.target.clone(),
            bytes: r.bytes?,
        });
    }
    Some(out)
}
/// The first finding of A5 in a reading: a line `check` would report but
/// `silent`, an `aside` range, or a keeper put back (`rewound`).
fn finding(names: &Names, r: &Reading, keeper: &KeeperStatus, next_op: u64) -> Option<String> {
    let shards: Vec<Option<ShardView>> = r.views.iter().cloned().map(Some).collect();
    let highest = (r.views.len() as u64).checked_sub(1);
    let lines = analyze(names, highest, &shards, Some(keeper), Some(&r.map));
    if let Some(l) = lines
        .iter()
        .find(|l| (l.blocks() && !matches!(l, Line::Silent(_))) || matches!(l, Line::Aside { .. }))
    {
        return Some(l.to_string());
    }
    for (n, v) in r.views.iter().enumerate() {
        let op = v.change.as_ref().and_then(|c| c.op).unwrap_or(0);
        if v.seen >= next_op || op >= next_op {
            return Some(format!("rewound {n} {}", v.seen.max(op)));
        }
    }
    None
}
/// The keeper's alarm with a policy (A3): one reading, and at most one
/// `start`, as its last call. Returns when it wants the alarm next.
pub(crate) fn alarm<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    config: &super::node::Config,
) -> Result<Option<u64>, Error> {
    let mut row = load(env)?;
    if row.state != "on" {
        return Ok(None);
    }
    let Some(p) = row.policy else {
        return Ok(None);
    };
    let now = env.now_ms();
    let next = now.saturating_add(p.interval_ms);
    let me = env.me();
    let Ok(Role::Keeper { map: map_name }) = Role::parse(&me.name) else {
        return Ok(None);
    };
    let names = Names::new(&me.class, &map_name);
    // 1. The hold.
    if env
        .var(super::node::HOLD_VAR)
        .is_some_and(|v| super::node::hold_names(&v, &map_name))
    {
        stop(&mut row, "held", "", now);
        save(env, &row)?;
        return Ok(None);
    }
    let Some(k) = super::keeper::numbers(env)? else {
        return Ok(Some(next));
    };
    // 2. A grant held: no shard is read (A6); the counts start again. A
    // grant held past the source's give-up and a margin is one no source
    // drives (a keeper put back with a grant, a source lost): the policy
    // cannot see why, and stops rather than wait forever.
    if k.current.is_some() {
        if config.give_up_after_ms > 0
            && let Some(g) = super::keeper::status_of(env)?.current
            && now
                > g.begun
                    .saturating_add(config.give_up_after_ms)
                    .saturating_add(GRANT_MARGIN_MS)
        {
            stop(
                &mut row,
                "check",
                &format!("grant op {} held since {}", g.op, g.begun),
                now,
            );
            save(env, &row)?;
            return Ok(None);
        }
        row.counts.clear();
        row.found = "waiting".into();
        save(env, &row)?;
        return Ok(Some(next));
    }
    if k.next_shard > p.max_numbers {
        stop(
            &mut row,
            "too many shards",
            &format!("next shard {} above {}", k.next_shard, p.max_numbers),
            now,
        );
        save(env, &row)?;
        return Ok(None);
    }
    // A reading found begun and not finished, or one older than two
    // intervals: missed.
    if row.begun.is_some() {
        row.missed += 1;
        row.counts.clear();
    } else if row.last_at > 0 && now > row.last_at.saturating_add(p.interval_ms.saturating_mul(2)) {
        row.counts.clear();
    }
    if row.missed >= MISSED_LIMIT {
        stop(&mut row, "silent", "", now);
        save(env, &row)?;
        return Ok(None);
    }
    // 3. Read. Recorded as begun, and the alarm set for the next interval,
    // before the first call.
    row.begun = Some(now);
    save(env, &row)?;
    env.set_alarm(Some(next));
    let reading = match read(env, dir, &k.directory, &names, k.next_shard) {
        Err(why) => Err(why),
        Ok(r) => match super::keeper::status_with(env, dir)? {
            keeper if keeper.no_directory() => Err("the directory does not answer".to_owned()),
            keeper => Ok((r, keeper)),
        },
    };
    let now = env.now_ms();
    let mut row = load(env)?;
    row.begun = None;
    row.last_at = now;
    let (reading, keeper) = match reading {
        Ok(r) => r,
        Err(why) => {
            row.missed += 1;
            row.counts.clear();
            row.found = format!("missed: {why}");
            if row.missed >= MISSED_LIMIT {
                stop(&mut row, "silent", &why, now);
                save(env, &row)?;
                return Ok(None);
            }
            save(env, &row)?;
            return Ok(Some(next));
        }
    };
    row.missed = 0;
    // 4. Check what was read.
    if let Some(line) = finding(&names, &reading, &keeper, k.next_op) {
        stop(&mut row, "check", &line, now);
        save(env, &row)?;
        return Ok(None);
    }
    let Some(entries) = sized(&names, &reading.map, &reading.views) else {
        stop(&mut row, "no size", "a shard reports no size", now);
        save(env, &row)?;
        return Ok(None);
    };
    if reading.map.version != row.counts_version {
        row.counts.clear();
        row.counts_version = reading.map.version;
    }
    row.counts = next_counts(&row.counts, &entries, p.merge_below);
    // Nothing in flight: no change row anywhere, and the last decision
    // granted, refused, or gone from its shard.
    if let Some(s) = row.pending.clone() {
        let there = names
            .shard_number(pending_shard(&s))
            .and_then(|n| reading.views.get(n as usize))
            .is_some_and(|v| v.change.is_some());
        if !there {
            row.pending = None;
        }
    }
    if row.pending.is_some() || reading.views.iter().any(|v| v.change.is_some()) {
        row.found = "waiting".into();
        save(env, &row)?;
        return Ok(Some(next));
    }
    // 5. Decide.
    let last_end = keeper.changes.iter().filter_map(|g| g.ended).max();
    let decision = decide(&p, &entries, &row.counts, now, last_end);
    let (shard, ask) = match &decision {
        Decision::Idle | Decision::AtMax => {
            row.found = decision.to_string();
            save(env, &row)?;
            return Ok(Some(next));
        }
        Decision::Gap => {
            row.found = "waiting".into();
            save(env, &row)?;
            return Ok(Some(next));
        }
        // A split takes the keeper's next number: it would pass
        // `max_numbers`, so the readings that follow could not ask every
        // number. A merge takes none and goes on.
        Decision::Split { .. } if k.next_shard >= p.max_numbers => {
            stop(
                &mut row,
                "too many shards",
                &format!("next shard {} at {}", k.next_shard, p.max_numbers),
                now,
            );
            save(env, &row)?;
            return Ok(None);
        }
        Decision::Split { shard, lo, hi } => {
            let at = match env.call(shard, "middle", encode_middle(*lo, *hi)) {
                Ok((200, body)) => decode_middle(&body),
                // A shard without the route (an SDK before 0.17) or a store
                // that names no middle: it will not change by itself.
                Ok((s @ (404 | 501), b)) => {
                    row.refused += 1;
                    row.found = format!(
                        "refused: middle: {s} {}",
                        String::from_utf8_lossy(&b).trim()
                    );
                    if row.refused >= REFUSED_LIMIT {
                        let line = row.found.clone();
                        stop(&mut row, "refused", &line, now);
                        save(env, &row)?;
                        return Ok(None);
                    }
                    save(env, &row)?;
                    return Ok(Some(next));
                }
                Ok((s, b)) => Err(format!("{s} {}", String::from_utf8_lossy(&b).trim())),
                Err(e) => Err(e),
            };
            match at {
                Ok(Some(at)) if at > *lo && hi.is_none_or(|h| at < h) => (
                    shard.clone(),
                    change::Ask {
                        lo: *lo,
                        hi: *hi,
                        kind: change::Kind::Split { at },
                    },
                ),
                Ok(_) => {
                    stop(&mut row, "one key", &format!("{shard} {lo:x}"), now);
                    save(env, &row)?;
                    return Ok(None);
                }
                Err(why) => {
                    row.found = format!("missed: middle: {why}");
                    save(env, &row)?;
                    return Ok(Some(next));
                }
            }
        }
        Decision::Merge {
            shard,
            lo,
            hi,
            keep,
        } => (
            shard.clone(),
            change::Ask {
                lo: *lo,
                hi: *hi,
                kind: change::Kind::Merge { keep: *keep },
            },
        ),
    };
    // A6: the keeper takes one event at a time, so no grant lands while
    // this alarm reads the shards. The grant is read again just before
    // `start` all the same, as a cheap guard on that rule: a grant there,
    // and this decision is dropped (nothing is sent).
    if super::keeper::numbers(env)?.is_some_and(|k| k.current.is_some()) {
        row.found = "waiting".into();
        save(env, &row)?;
        return Ok(Some(next));
    }
    // 6. Recorded before it is sent; `start` is the last call. The mark
    // names this decision: the source sends it back with `begin`, and the
    // keeper grants only the decision still pending.
    // A counter kept in the row, combined with the clock: above the last
    // mark even when the clock stands still or goes back.
    let mark = now.max(row.mark.saturating_add(1)).max(1);
    row.mark = mark;
    row.pending = Some(pending_of(&shard, mark));
    row.found = decision.to_string();
    save(env, &row)?;
    let mut w = Writer::default();
    ask.encode(&mut w);
    w.u64(p.reopen_limit).u64(mark);
    let answer = env.call(&shard, "start", w.finish());
    let mut row = load(env)?;
    match answer {
        Ok((409, body)) => {
            row.pending = None;
            row.refused += 1;
            row.found = format!("refused: {}", String::from_utf8_lossy(&body).trim());
            if row.refused >= REFUSED_LIMIT {
                let line = row.found.clone();
                stop(&mut row, "refused", &line, now);
                save(env, &row)?;
                return Ok(None);
            }
        }
        // Started (or recorded and not yet durable); a lost answer is
        // resolved by the next reading.
        _ => row.refused = 0,
    }
    save(env, &row)?;
    Ok(Some(next))
}
fn read<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    directory: &str,
    names: &Names,
    next_shard: u64,
) -> Result<Reading, String> {
    let map = dir
        .entries(directory)
        .map_err(|e| format!("directory: {e}"))?;
    let mut views = Vec::new();
    // Abandoned at the first shard that does not answer.
    for n in 0..next_shard {
        let s = names.shard(n);
        match env.call(&s, "inspect", Vec::new()) {
            Ok((200, body)) => {
                views.push(ShardView::decode(&body).map_err(|e| format!("{s}: {e}"))?);
            }
            Ok((status, _)) => return Err(format!("{s}: {status}")),
            Err(e) => return Err(format!("{s}: {e}")),
        }
    }
    Ok(Reading { map, views })
}
fn put_hi(w: &mut Writer, hi: Option<u64>) {
    w.u64(u64::from(hi.is_some())).u64(hi.unwrap_or(0));
}
fn get_hi(r: &mut Reader<'_>, lo: u64) -> Option<Option<u64>> {
    match (r.u64()?, r.u64()?) {
        (0, 0) => Some(None),
        (1, hi) if hi > lo => Some(Some(hi)),
        _ => None,
    }
}
/// `middle`'s request: the entry `[lo, hi)`.
pub(crate) fn encode_middle(lo: u64, hi: Option<u64>) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(lo);
    put_hi(&mut w, hi);
    w.finish()
}
fn decode_middle(body: &[u8]) -> Result<Option<u64>, String> {
    let mut r = Reader::new(body);
    match (r.u64(), r.u64()) {
        (Some(0), _) => Ok(None),
        (Some(1), Some(at)) => Ok(Some(at)),
        _ => Err("malformed".into()),
    }
}

// ---------------------------------------------------------------------
// The shard's side.

/// The shard's `middle` route: the point that splits its entry `[lo, hi)`
/// at the middle of its bytes (A3), or `0` when nothing can be split.
pub(crate) fn middle<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let lo = r.u64().ok_or_else(invalid)?;
    let hi = get_hi(&mut r, lo).ok_or_else(invalid)?;
    let (ranges, _) = super::node::ranges_in(env)?;
    if !ranges
        .iter()
        .any(|x| x.state == State::Serving && x.lo == lo && x.hi == hi)
    {
        return Ok((
            409,
            b"refused: this shard does not serve that entry\n".to_vec(),
        ));
    }
    let Some(at) = store.middle(env, lo, hi)? else {
        return Ok((501, b"the store names no middle\n".to_vec()));
    };
    let mut w = Writer::default();
    match at {
        Some(at) => w.u64(1).u64(at),
        None => w.u64(0).u64(0),
    };
    Ok((200, w.finish()))
}
/// [`middle_of`] from what a store reads with three queries: the first and
/// last occupied points of `[lo, hi)`, and the first point at which the
/// bytes up to it reach half of them.
pub fn middle_from(first: u64, last: u64, half_at: u64, lo: u64) -> Option<u64> {
    if first == last {
        return None;
    }
    let at = half_at
        .checked_add(1)
        .filter(|at| *at <= last)
        .unwrap_or(last);
    (at > lo).then_some(at)
}

/// How an operator clears an `aside` range (#686 item 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AsideHow {
    /// Served again by this shard (the map names it for the range).
    Reopen,
    /// Its rows deleted (another shard serves all of it): the one deletion
    /// outside a change, the operator's. `rows` is the count `check`
    /// reported when you looked at the rows and exported them. If the range
    /// holds more by now, the drop is refused and nothing is deleted. If it
    /// holds fewer, the drop goes on: one that stopped half way leaves fewer,
    /// and the same call finishes it.
    /// `of`: the incarnation that `check` read them from: a shard put back since
    /// holds other rows, however many, and the drop is refused.
    Drop { rows: u64, of: String },
}
/// The shards that serve some of a range, as they were read: a drop rests on
/// them, and asks each of them again.
pub(crate) fn servers(
    report: &super::restore::Report,
    not: u64,
    lo: u64,
    hi: Option<u64>,
) -> Vec<(u64, String)> {
    let views = (0u64..).zip(&report.shards).filter(|(n, _)| *n != not);
    let serve = |v: &super::restore::ShardView| {
        v.ranges.iter().any(|r| {
            r.state == State::Serving && r.hi.is_none_or(|h| lo < h) && hi.is_none_or(|h| r.lo < h)
        })
    };
    views
        .filter_map(|(n, v)| Some((n, v.as_ref().filter(|v| serve(v))?)))
        .map(|(n, v)| (n, v.incarnation.clone().unwrap_or_default()))
        .collect()
}
/// Why a drop is refused: the range holds `now` rows, the operator saw
/// `seen`.
pub(crate) fn more_rows(now: u64, seen: u64) -> String {
    format!(
        "the range holds {now} rows, more than the {seen} given: \
         look at its rows and export them again, then give the new count"
    )
}
/// `highest`: the highest shard number, for a reopening that the map does not
/// name (0.19; before, nothing was sent and nothing asked).
pub(crate) fn encode_aside(
    lo: u64,
    hi: Option<u64>,
    how: &AsideHow,
    highest: u64,
    servers: &[(u64, String)],
) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(lo);
    put_hi(&mut w, hi);
    match how {
        AsideHow::Reopen => w.u64(0).u64(0).u64(highest),
        AsideHow::Drop { rows, of } => {
            w.u64(1).u64(*rows).bytes(of.as_bytes());
            w.u64(servers.len() as u64);
            for (n, of) in servers {
                w.u64(*n).bytes(of.as_bytes());
            }
            &mut w
        }
    };
    w.finish()
}
/// The shard's `aside` route, served only while the map is held: reopens
/// the `aside` range `[lo, hi)`, or deletes its rows (a page per call;
/// answers 1 once the range is gone, 0 while rows remain).
pub(crate) fn aside<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &super::node::Config,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let lo = r.u64().ok_or_else(invalid)?;
    let hi = get_hi(&mut r, lo).ok_or_else(invalid)?;
    let (how, rows) = (r.u64().ok_or_else(invalid)?, r.u64().ok_or_else(invalid)?);
    // After a drop's rows, whose they were (0.19); after a reopening, the
    // highest shard.
    let of = (how == 1).then(|| r.bytes()).flatten();
    let of = of.and_then(|b| String::from_utf8(b.to_vec()).ok());
    let mut servers = Vec::new();
    if how == 1 {
        for _ in 0..r.u64().unwrap_or(0) {
            let (n, of) = (r.u64().ok_or_else(invalid)?, r.bytes().ok_or_else(invalid)?);
            servers.push((n, of.to_vec()));
        }
    }
    let highest = r.u64();
    let own = env.incarnation();
    if how == 1 && own.is_some() && of != own {
        return Ok((
            409,
            format!("refused: {}\n", super::repair::PUT_BACK).into_bytes(),
        ));
    }
    if !super::node::held_in(env) {
        return Ok((
            409,
            b"refused: an aside range is cleared only while the map is held\n".to_vec(),
        ));
    }
    let (ranges, _) = super::node::ranges_in(env)?;
    if !ranges
        .iter()
        .any(|x| x.state == State::Aside && x.lo == lo && x.hi == hi)
    {
        return Ok((409, b"refused: no such aside range here\n".to_vec()));
    }
    let done = |w: u64| {
        let mut b = Writer::default();
        b.u64(w);
        b.finish()
    };
    match how {
        0 => {
            // Served again under the map this shard knows: at its version,
            // or at least 1, so that a copy never opened (version 0) no
            // longer reads as never opened once it serves (#850).
            let no = |status, why: &str| Ok((status, format!("{why}\n").into_bytes()));
            let word = match ask(env, lo, hi)? {
                Says::Mine(word) => word,
                Says::Unknown | Says::Pending { .. } => {
                    return no(503, "the keeper does not say whom the map names");
                }
                // The operator's explicit word, for lack of a complete copy
                // where the map says: no other shard may serve any of it.
                Says::Part(_) | Says::Others(_) => {
                    let Some(highest) = highest else {
                        return no(409, "refused: the map does not name this shard for it");
                    };
                    match operator(env, lo, hi, highest)? {
                        None => return no(503, "a shard does not answer"),
                        Some(Err(why)) => return no(409, &format!("refused: {why}")),
                        Some(Ok(word)) => word,
                    }
                }
            };
            let (_, known) = super::node::ranges_in(env)?;
            let now = env.now_ms();
            transaction(env, false, |db| {
                let to = To::Served {
                    by: &word,
                    held: false,
                };
                lay(db, lo, hi, to, known.max(word.version))?;
                // Another shard can have served these keys since.
                super::life::past_the_clock(db, now)?;
                coalesce(db)
            })?;
        }
        1 => {
            // Whoever serves the range is still the one that was read: put back
            // since, it may lack what is deleted here.
            if own.is_some() {
                let (names, _) = super::change::names_of(env)?;
                for (n, of) in &servers {
                    let Ok((200, body)) = env.call(&names.shard(*n), "inspect", Vec::new()) else {
                        return Ok((503, format!("shard {n} does not answer\n").into_bytes()));
                    };
                    let now = super::restore::ShardView::decode(&body)?.incarnation;
                    // One of an SDK before 0.19 says neither time who it is.
                    if now.unwrap_or_default().as_bytes() != of {
                        return Ok((409, format!("refused: shard {n} serves the range, and was put back since it was read\n").into_bytes()));
                    }
                }
            }
            let have = store.size(env, lo, hi)?.map(|s| s.0);
            // Counted again before each page: the rows are the ones the
            // operator saw, or fewer that an earlier call of this drop left.
            let why = match have {
                None => Some("the store does not count the range's rows".into()),
                Some(n) if n > rows => Some(more_rows(n, rows)),
                Some(_) => None,
            };
            if let Some(why) = why {
                return Ok((409, format!("refused: {why}\n").into_bytes()));
            }
            let batch = config.clean_rows.max(1);
            if store.delete_range(env, lo, hi, batch)? == batch {
                if !flush(env)? {
                    return Ok((503, b"not durable: still uploading\n".to_vec()));
                }
                return Ok((200, done(0)));
            }
            env.exec(
                "DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1 AND hi IS ?2 AND state = 'aside'",
                &[pt(lo), opt_pt(hi)],
            )
            .map_err(sql)?;
        }
        _ => return Err(invalid()),
    }
    if !flush(env)? {
        return Ok((503, b"not durable: still uploading\n".to_vec()));
    }
    Ok((200, done(1)))
}
/// At `start`: the limit after the ask's fields marks the change automatic.
/// Kept keyed by the change's request, in the transaction of its row.
pub(crate) fn mark_start(
    db: &mut dyn Db,
    request: &[u8],
    limit: u64,
    mark: u64,
) -> Result<(), Error> {
    db.exec("DELETE FROM wasmkeep_shard_auto_change", &[])
        .map_err(sql)?;
    db.exec(
        "INSERT INTO wasmkeep_shard_auto_change (request, reopen_limit, mark) VALUES (?1, ?2, ?3)",
        &[Value::Blob(request.to_vec()), i(limit), i(mark)],
    )
    .map_err(sql)?;
    Ok(())
}
/// The reopen limit of the change asked as `request`, if it is automatic.
/// A row for another request (left by a rollback) is never read.
pub(crate) fn limit_of(db: &mut dyn Db, request: &[u8]) -> Result<Option<u64>, Error> {
    let rows = db
        .query(
            "SELECT reopen_limit FROM wasmkeep_shard_auto_change WHERE request = ?1",
            &[Value::Blob(request.to_vec())],
        )
        .map_err(sql)?;
    Ok(int(rows.first().and_then(|r| r.first())))
}
/// The keeper's mark of the change asked as `request`, sent back with
/// `begin`.
pub(crate) fn mark_of(db: &mut dyn Db, request: &[u8]) -> Result<Option<u64>, Error> {
    let rows = db
        .query(
            "SELECT mark FROM wasmkeep_shard_auto_change WHERE request = ?1",
            &[Value::Blob(request.to_vec())],
        )
        .map_err(sql)?;
    Ok(int(rows.first().and_then(|r| r.first())))
}
/// Why an automatic change ended without committing, for `end`.
pub(crate) fn set_why(db: &mut dyn Db, request: &[u8], why: &str) -> Result<(), Error> {
    db.exec(
        "UPDATE wasmkeep_shard_auto_change SET why = ?2 WHERE request = ?1 AND why IS NULL",
        &[Value::Blob(request.to_vec()), Value::Text(why.into())],
    )
    .map_err(sql)?;
    Ok(())
}
pub(crate) fn why_of(db: &mut dyn Db, request: &[u8]) -> Result<Option<String>, Error> {
    let rows = db
        .query(
            "SELECT why FROM wasmkeep_shard_auto_change WHERE request = ?1",
            &[Value::Blob(request.to_vec())],
        )
        .map_err(sql)?;
    Ok(rows.first().and_then(|r| text(r.first())))
}
/// Once the change's row is gone.
pub(crate) fn forget(db: &mut dyn Db, request: &[u8]) -> Result<(), Error> {
    db.exec(
        "DELETE FROM wasmkeep_shard_auto_change WHERE request = ?1",
        &[Value::Blob(request.to_vec())],
    )
    .map_err(sql)?;
    Ok(())
}
