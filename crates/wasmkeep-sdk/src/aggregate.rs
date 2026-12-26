//! Aggregation trees (ADR 0047), preview in 0.11. Deploy [`Node`] twice,
//! as internal `leaf` and `sum` classes, beside a directory class. Prefer
//! batched writes. Only alarms call upward; request handlers never call.
//!
//! Reads are eventual. Plain adds can be lost with unreplicated writes;
//! sealed batches are replayable. Retrying an add can count it twice; the
//! client itself tries the next leaf once only when the first never ran
//! the add (its queue or its series were full). Saturation is per merge
//! (signed saturation is not associative). The wire, `wasmkeep-aggregate/v1/`,
//! is frozen from 0.16: see `aggregate/wire-vectors.txt`.
use crate::directory::{self, Map};
use crate::wire::{self, Reader, Writer};

const PREFIX: &str = "/wasmkeep-aggregate/v1/";
#[cfg(any(feature = "actor", test))]
const MAX_SERIES: usize = 16_384;
/// The most series a decoder accepts in one batch (the wire's bound).
#[cfg(any(feature = "actor", test))]
const BATCH_SIZE: usize = 1024;
/// The most series a node seals into one batch (#728): one batch is what a
/// parent applies in one event. A 0.16.1 QuickJS root applies 128 new
/// series in about 34 M fuel; the seal's own cost bounds it at the child.
#[cfg(any(feature = "actor", test))]
const SEAL_SIZE: usize = 128;
#[cfg(any(feature = "actor", test))]
const OUTBOX_SIZE: usize = 4;
/// Batches one alarm seals at most: on QuickJS a seal costs about 0.5 M
/// fuel a series (#728); the same in every SDK. An alarm whose answers
/// freed room in the outbox seals again at once.
#[cfg(any(feature = "actor", test))]
const SEALS_PER_ALARM: usize = 1;
/// Apply calls one alarm makes at most: one per batch, and one to learn
/// what the parent holds.
#[cfg(any(feature = "actor", test))]
const MAX_CALLS: usize = OUTBOX_SIZE + 1;
/// A child whose numbers skip this many or more was put back and goes on from the
/// clock, in microseconds: a restore takes at least 31 s.
#[cfg(any(feature = "actor", test))]
const PUT_BACK: u64 = 1 << 20;
/// Flush intervals without a confirmation after which a sender with
/// batches waiting is stalled.
#[cfg(any(feature = "actor", test))]
const STALLED_FLUSHES: u64 = 10;

/// A series' add count and signed sum. Each saturates independently.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Total {
    pub count: u64,
    pub sum: i64,
}
/// Node classes and flush interval. All participants must use the same classes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub leaf_class: String,
    pub sum_class: String,
    pub directory_class: String,
    /// Default 2,000; valid range 200 through 60,000 milliseconds.
    pub flush_every_ms: u64,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            leaf_class: "leaf".into(),
            sum_class: "sum".into(),
            directory_class: "directory".into(),
            flush_every_ms: 2000,
        }
    }
}
impl Config {
    pub fn new() -> Self {
        Self::default()
    }
    fn validate(&self) -> Result<(), Error> {
        for class in [&self.leaf_class, &self.sum_class, &self.directory_class] {
            if !name_ok(class, 48) {
                return Err(invalid());
            }
        }
        if self.leaf_class == self.sum_class
            || self.leaf_class == self.directory_class
            || self.sum_class == self.directory_class
            || !(200..=60_000).contains(&self.flush_every_ms)
        {
            return Err(invalid());
        }
        Ok(())
    }
    fn leaf(&self, tree: &str, n: usize) -> String {
        format!("{}/{tree}.{n}", self.leaf_class)
    }
    fn root(&self, tree: &str) -> String {
        format!("{}/{tree}", self.sum_class)
    }
    fn directory(&self, tree: &str) -> directory::Client {
        directory::Client::new(format!("{}/agg:{tree}", self.directory_class))
    }
}
/// Routing affects load distribution, not correctness. Prefer a power of two.
#[derive(Debug, Clone)]
pub enum Route {
    Leaves(usize),
    Snapshot(Map),
    /// Adds one directory lookup to every add.
    Directory,
}
/// Errors returned by the node or its client.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The node holds as many series as it can. The text of this one and of the
    /// next two is the node's, or empty.
    Full(String),
    Forbidden(String),
    /// A `setup` to fewer leaves than the tree has.
    Conflict(String),
    Invalid(String),
    Storage(String),
    Call(String),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full(m) if m.is_empty() => f.write_str("full"),
            Self::Forbidden(m) if m.is_empty() => f.write_str("forbidden"),
            Self::Conflict(m) if m.is_empty() => f.write_str("conflict"),
            Self::Full(m)
            | Self::Forbidden(m)
            | Self::Conflict(m)
            | Self::Invalid(m)
            | Self::Storage(m)
            | Self::Call(m) => f.write_str(m),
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
        Self::Call(e.to_string())
    }
}
fn invalid() -> Error {
    Error::Invalid("invalid aggregation request or reply".into())
}
fn name_ok(s: &str, max: usize) -> bool {
    !s.is_empty()
        && s.len() <= max
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}
fn series_ok(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control)
}
fn number(r: &mut Reader<'_>) -> Result<u64, Error> {
    r.u64().ok_or_else(invalid)
}
fn text(r: &mut Reader<'_>) -> Result<String, Error> {
    String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())
}
/// The end of the fields a `v1` decoder knows. The bytes after them are a
/// later version's optional fields and are ignored (ADR 0047, section 8): a
/// decoder never reads them as items or as other fields. A body cut short
/// has already failed in the field it ended in.
fn end(_: &Reader<'_>) {}
fn total(r: &mut Reader<'_>) -> Result<Total, Error> {
    Ok(Total {
        count: number(r)?,
        sum: number(r)? as i64,
    })
}
#[cfg(any(feature = "actor", test))]
fn put_total(w: &mut Writer, t: Total) {
    w.u64(t.count).u64(t.sum as u64);
}

/// Local node counters; the root's counters describe its own applies.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    pub children: u64,
    pub batches_applied: u64,
    pub repeats_skipped: u64,
    pub gaps: u64,
    pub batches_missed: u64,
    pub saturations: u64,
    pub unconfirmed: u64,
    pub series: u64,
    pub wanted: u64,
    /// Last directory size observed by the root's alarm.
    pub reached: u64,
}
impl Stats {
    #[cfg(any(feature = "actor", test))]
    fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        for v in [
            self.children,
            self.batches_applied,
            self.repeats_skipped,
            self.gaps,
            self.batches_missed,
            self.saturations,
            self.unconfirmed,
            self.series,
            self.wanted,
            self.reached,
        ] {
            w.u64(v);
        }
        w.finish()
    }
    fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        let s = Self {
            children: number(&mut r)?,
            batches_applied: number(&mut r)?,
            repeats_skipped: number(&mut r)?,
            gaps: number(&mut r)?,
            batches_missed: number(&mut r)?,
            saturations: number(&mut r)?,
            unconfirmed: number(&mut r)?,
            series: number(&mut r)?,
            wanted: number(&mut r)?,
            reached: number(&mut r)?,
        };
        end(&r);
        Ok(s)
    }
}
/// A sender's progress, kept after the stats in the meta row's blob (a
/// reader of 0.16.0 stops at the stats): its apply calls that failed in a
/// row, when the parent last confirmed a batch of it (or its first batch
/// was sealed), and when it last logged that it is stalled (times in ms; 0
/// is never); and the last series it sealed, where the next seal starts.
#[cfg(any(feature = "actor", test))]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Progress {
    pub failed_sends: u64,
    pub progress_at: u64,
    pub warned_at: u64,
    pub cursor: String,
}
#[cfg(any(feature = "actor", test))]
fn encode_meta(s: &Stats, p: &Progress) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(p.failed_sends)
        .u64(p.progress_at)
        .u64(p.warned_at)
        .bytes(p.cursor.as_bytes());
    let mut out = s.encode();
    out.extend(w.finish());
    out
}
#[cfg(any(feature = "actor", test))]
fn decode_meta(body: &[u8]) -> Result<(Stats, Progress), Error> {
    let stats = Stats::decode(body)?;
    // Absent in a row 0.16.0 wrote.
    let mut r = Reader::new(body.get(80..).unwrap_or_default());
    let mut next = || r.u64().unwrap_or(0);
    let (failed_sends, progress_at, warned_at) = (next(), next(), next());
    let cursor = r
        .bytes()
        .and_then(|b| String::from_utf8(b.to_vec()).ok())
        .unwrap_or_default();
    let progress = Progress {
        failed_sends,
        progress_at,
        warned_at,
        cursor,
    };
    Ok((stats, progress))
}
/// A page of series, followed by whether another page exists.
pub type Page = (Vec<(String, Total)>, bool);
/// Client usable by fronts (without the actor feature) and actors alike.
#[derive(Debug, Clone)]
pub struct Client {
    tree: String,
    config: Config,
    route: Route,
}
impl Client {
    pub fn new(tree: impl Into<String>) -> Self {
        Self {
            tree: tree.into(),
            config: Config::new(),
            route: Route::Leaves(1),
        }
    }
    pub fn with(mut self, config: Config) -> Self {
        self.config = config;
        self
    }
    pub fn route(mut self, route: Route) -> Self {
        self.route = route;
        self
    }
    fn validate(&self) -> Result<(), Error> {
        self.config.validate()?;
        if name_ok(&self.tree, 48) {
            Ok(())
        } else {
            Err(invalid())
        }
    }
    fn attempt(&self, address: &str, op: &str, body: Vec<u8>) -> (Result<Vec<u8>, Error>, bool) {
        if let Err(e) = self.validate() {
            return (Err(e), false);
        }
        let r = wire::call(address, "POST", format!("{PREFIX}{op}"), vec![], body);
        answered(address, r)
    }
    fn call(&self, address: &str, op: &str, body: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.attempt(address, op, body).0
    }
    /// The leaf `point` routes to, and where the next leaf's range starts
    /// in the map the route reads (0 after the last entry).
    fn leaf_at(&self, p: u64) -> Result<(String, u64), Error> {
        let (address, next) = match &self.route {
            Route::Leaves(n) => (self.config.leaf(&self.tree, leaf_for(p, *n)?), 0),
            Route::Snapshot(m) => {
                let e = m.lookup(p).ok_or_else(invalid)?;
                (e.target.clone(), e.hi.unwrap_or(0))
            }
            Route::Directory => {
                let e = self.config.directory(&self.tree).lookup(p)?.0;
                (e.target, e.hi.unwrap_or(0))
            }
        };
        // A snapshot must still name a leaf of this tree and these classes.
        let prefix = format!("{}/{}.", self.config.leaf_class, self.tree);
        parse_index(address.strip_prefix(&prefix).ok_or_else(invalid)?, 0, 4096)?;
        Ok((address, next))
    }
    /// The leaf an add tries once after `first` did not run it: the next
    /// leaf in the order of points, wrapping after the last; `None` when the
    /// tree has one leaf. Any leaf is the right leaf (ADR 0047, section 6).
    fn next_leaf(&self, p: u64, first: &str, next_point: u64) -> Result<Option<String>, Error> {
        let next = match &self.route {
            Route::Leaves(n) => self.config.leaf(&self.tree, (leaf_for(p, *n)? + 1) % n),
            _ => self.leaf_at(next_point)?.0,
        };
        Ok((next != first).then_some(next))
    }
    fn add_inner(&self, key: &[u8], amounts: &[(&str, i64)], durable: bool) -> Result<(), Error> {
        self.validate()?;
        if amounts.is_empty() || amounts.len() > 64 || amounts.iter().any(|(s, _)| !series_ok(s)) {
            return Err(invalid());
        }
        let p = directory::point(key);
        let (address, next_point) = self.leaf_at(p)?;
        let mut w = Writer::default();
        w.u64(amounts.len() as u64);
        for (s, v) in amounts {
            w.bytes(s.as_bytes()).u64(*v as u64);
        }
        let body = w.finish();
        let op = if durable { "add-durable" } else { "add" };
        match self.attempt(&address, op, body.clone()) {
            // The leaf never ran the add: the next one gets it, once. A
            // failure to find that leaf leaves the first answer.
            (Err(e), true) => match self.next_leaf(p, &address, next_point) {
                Ok(Some(next)) => self.call(&next, op, body).map(|_| ()),
                _ => Err(e),
            },
            (r, _) => r.map(|_| ()),
        }
    }
    pub fn add(&self, key: &[u8], amounts: &[(&str, i64)]) -> Result<(), Error> {
        self.add_inner(key, amounts, false)
    }
    pub fn add_durable(&self, key: &[u8], amounts: &[(&str, i64)]) -> Result<(), Error> {
        self.add_inner(key, amounts, true)
    }
    pub fn setup(&self, leaves: usize) -> Result<(), Error> {
        leaf_for(0, leaves)?;
        let mut w = Writer::default();
        w.u64(leaves as u64);
        self.call(&self.config.root(&self.tree), "setup", w.finish())?;
        Ok(())
    }
    pub fn read(&self, series: &[&str]) -> Result<Vec<Option<Total>>, Error> {
        if series.len() > 1024 || series.iter().any(|s| !series_ok(s)) {
            return Err(invalid());
        }
        let mut w = Writer::default();
        w.u64(series.len() as u64);
        for s in series {
            w.bytes(s.as_bytes());
        }
        let body = self.call(&self.config.root(&self.tree), "read", w.finish())?;
        decode_read_reply(&body, series.len())
    }
    pub fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Page, Error> {
        if prefix.len() > 128
            || prefix.chars().any(char::is_control)
            || after.is_some_and(|s| !series_ok(s))
            || !(1..=1024).contains(&limit)
        {
            return Err(invalid());
        }
        let mut w = Writer::default();
        w.bytes(prefix.as_bytes())
            .bytes(after.unwrap_or("").as_bytes())
            .u64(limit as u64);
        let body = self.call(&self.config.root(&self.tree), "list", w.finish())?;
        decode_list_reply(&body, limit)
    }
    pub fn stats(&self) -> Result<Stats, Error> {
        Stats::decode(&self.call(&self.config.root(&self.tree), "stats", vec![])?)
    }
}
/// [`outcome`] of what `wire::call` gave.
pub(crate) fn answered(
    address: &str,
    r: Result<crate::actors::Response, String>,
) -> (Result<Vec<u8>, Error>, bool) {
    let r = r.map(|r| {
        let unknown = wire::outcome_unknown(&r.headers);
        (r.status, unknown, r.body)
    });
    outcome(address, r)
}
/// A call's answer (`(status, whether the host says its outcome is unknown,
/// body)`) or failure (the text `wire::call` gives) as the client reports
/// it, and whether an add tries the next leaf after it: only when the leaf
/// never ran the add (its queue was full, here or on another node, or a
/// `503` that is not of unknown outcome: the leaf's series were full, or
/// the host refused before the event ran). A call that failed otherwise or
/// timed out may have been applied, so it is never retried.
fn outcome(
    address: &str,
    r: Result<(u16, bool, Vec<u8>), String>,
) -> (Result<Vec<u8>, Error>, bool) {
    match r {
        // The host's words for a full queue on this node (`actors.call`).
        Err(e) => {
            let overloaded = e == format!("call to {address} failed: callee overloaded");
            (Err(Error::Call(e)), overloaded)
        }
        Ok((200 | 204, _, body)) => (Ok(body), false),
        Ok((status, unknown, body)) => {
            let text = String::from_utf8_lossy(&body).trim().to_owned();
            match status {
                503 if unknown => (
                    Err(Error::Call(format!(
                        "aggregate answered 503 of unknown outcome: {text}"
                    ))),
                    false,
                ),
                400 if text.is_empty() => (Err(invalid()), false),
                400 => (Err(Error::Invalid(text)), false),
                403 => (Err(Error::Forbidden(text)), false),
                409 => (Err(Error::Conflict(text)), false),
                503 => (Err(Error::Full(text)), true),
                _ => (
                    Err(Error::Call(format!("aggregate answered {status}: {text}"))),
                    // 429: the queue of a leaf on another node was full; never
                    // when the host says the outcome is unknown.
                    status == 429 && !unknown,
                ),
            }
        }
    }
}
fn leaf_for(point: u64, n: usize) -> Result<usize, Error> {
    if !(1..=4096).contains(&n) {
        return Err(invalid());
    }
    Ok(((u128::from(point) * n as u128) >> 64) as usize)
}
fn parse_index(s: &str, min: usize, max: usize) -> Result<usize, Error> {
    let n: usize = s.parse().map_err(|_| invalid())?;
    if n < min || n >= max || n.to_string() != s {
        return Err(invalid());
    }
    Ok(n)
}
/// `read`'s answer for `asked` series: each present (`1`, then its total)
/// or absent (`0`).
fn decode_read_reply(body: &[u8], asked: usize) -> Result<Vec<Option<Total>>, Error> {
    let mut r = Reader::new(body);
    let mut out = Vec::new();
    for _ in 0..asked {
        out.push(match number(&mut r)? {
            0 => None,
            1 => Some(total(&mut r)?),
            _ => return Err(invalid()),
        });
    }
    end(&r);
    Ok(out)
}
/// `list`'s answer for a `limit`: whether more follow, then the series.
fn decode_list_reply(body: &[u8], limit: usize) -> Result<Page, Error> {
    let mut r = Reader::new(body);
    let more = match number(&mut r)? {
        0 => false,
        1 => true,
        _ => return Err(invalid()),
    };
    let n = number(&mut r)?;
    if n > limit as u64 {
        return Err(invalid());
    }
    let mut out = Vec::new();
    for _ in 0..n {
        out.push((text(&mut r)?, total(&mut r)?));
    }
    end(&r);
    Ok((out, more))
}
/// An `add`'s (or `add-durable`'s) amounts: 1 to 64.
#[cfg(any(feature = "actor", test))]
fn decode_add(body: &[u8]) -> Result<Vec<(String, i64)>, Error> {
    let mut r = Reader::new(body);
    let n = number(&mut r)?;
    if n == 0 || n > 64 {
        return Err(invalid());
    }
    let mut amounts = Vec::new();
    for _ in 0..n {
        amounts.push((text(&mut r)?, number(&mut r)? as i64));
    }
    end(&r);
    Ok(amounts)
}
/// `setup`'s leaf count, unchecked.
#[cfg(any(feature = "actor", test))]
fn decode_setup(body: &[u8]) -> Result<u64, Error> {
    let mut r = Reader::new(body);
    let n = number(&mut r)?;
    end(&r);
    Ok(n)
}
/// `read`'s series names: at most 1,024, each a valid series.
#[cfg(any(feature = "actor", test))]
fn decode_read(body: &[u8]) -> Result<Vec<String>, Error> {
    let mut r = Reader::new(body);
    let n = number(&mut r)?;
    if n > 1024 {
        return Err(invalid());
    }
    let mut names = Vec::new();
    for _ in 0..n {
        let name = text(&mut r)?;
        if !series_ok(&name) {
            return Err(invalid());
        }
        names.push(name);
    }
    end(&r);
    Ok(names)
}
/// `list`'s prefix, `after` (empty: from the start) and limit, checked.
#[cfg(any(feature = "actor", test))]
fn decode_list(body: &[u8]) -> Result<(String, String, u64), Error> {
    let mut r = Reader::new(body);
    let prefix = text(&mut r)?;
    let after = text(&mut r)?;
    let n = number(&mut r)?;
    end(&r);
    if prefix.len() > 128
        || prefix.chars().any(char::is_control)
        || (!after.is_empty() && !series_ok(&after))
        || !(1..=1024).contains(&n)
    {
        return Err(invalid());
    }
    Ok((prefix, after, n))
}

#[cfg(any(feature = "actor", test))]
mod core {
    use super::*;
    use std::collections::BTreeMap;
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Role {
        Leaf(usize),
        Middle(usize),
        Root,
    }
    impl Role {
        pub(super) fn parse(c: &Config, class: &str, name: &str) -> Result<(String, Self), Error> {
            c.validate()?;
            let (tree, role) = if class == c.leaf_class {
                let (tree, n) = name.split_once('.').ok_or_else(invalid)?;
                (tree, Self::Leaf(parse_index(n, 0, 4096)?))
            } else if class == c.sum_class {
                if let Some((tree, n)) = name.split_once(".m") {
                    (tree, Self::Middle(parse_index(n, 1, 64)?))
                } else {
                    (name, Self::Root)
                }
            } else {
                return Err(invalid());
            };
            if !name_ok(tree, 48) {
                return Err(invalid());
            }
            Ok((tree.into(), role))
        }
        pub(super) fn parent(self, c: &Config, tree: &str) -> Option<String> {
            match self {
                Self::Root => None,
                Self::Leaf(n) if n >= 64 => Some(format!("{}/{tree}.m{}", c.sum_class, n / 64)),
                _ => Some(c.root(tree)),
            }
        }
        pub(super) fn accepts(self, c: &Config, tree: &str, tenant: &str, caller: &str) -> bool {
            let Some((t, rest)) = caller.split_once('/') else {
                return false;
            };
            let Some((class, name)) = rest.split_once('/') else {
                return false;
            };
            if t != tenant {
                return false;
            }
            let Ok((child_tree, role)) = Self::parse(c, class, name) else {
                return false;
            };
            child_tree == tree
                && match (self, role) {
                    (Self::Root, Self::Leaf(n)) => n < 64,
                    (Self::Root, Self::Middle(_)) => true,
                    (Self::Middle(j), Self::Leaf(n)) => n / 64 == j,
                    _ => false,
                }
        }
    }
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(super) struct Ack {
        pub have: u64,
        pub durable: u64,
    }
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(super) struct State {
        pub pending: BTreeMap<String, Total>,
        pub totals: BTreeMap<String, Total>,
        pub outbox: BTreeMap<u64, Vec<u8>>,
        pub children: BTreeMap<String, Ack>,
        pub next_seq: u64,
        pub confirm_wait: u64,
        pub stats: Stats,
        pub progress: Progress,
    }
    impl Default for State {
        fn default() -> Self {
            Self {
                pending: BTreeMap::new(),
                totals: BTreeMap::new(),
                outbox: BTreeMap::new(),
                children: BTreeMap::new(),
                next_seq: 1,
                confirm_wait: 0,
                stats: Stats::default(),
                progress: Progress::default(),
            }
        }
    }
    /// A child's batches by sequence, in order: those this node holds
    /// already (`None`, never decoded), and the others decoded, each once.
    pub(super) type Incoming = BTreeMap<u64, Option<BTreeMap<String, Total>>>;
    pub(super) fn merge(into: &mut Total, delta: Total, saturations: &mut u64) {
        if into.count.checked_add(delta.count).is_none() {
            *saturations = saturations.saturating_add(1);
        }
        if into.sum.checked_add(delta.sum).is_none() {
            *saturations = saturations.saturating_add(1);
        }
        into.count = into.count.saturating_add(delta.count);
        into.sum = into.sum.saturating_add(delta.sum);
    }
    pub(super) fn encode_batch(rows: &BTreeMap<String, Total>) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(rows.len() as u64);
        for (s, t) in rows {
            w.bytes(s.as_bytes());
            put_total(&mut w, *t);
        }
        w.finish()
    }
    pub(super) fn decode_batch(body: &[u8]) -> Result<BTreeMap<String, Total>, Error> {
        let mut r = Reader::new(body);
        let n = number(&mut r)?;
        if n == 0 || n > BATCH_SIZE as u64 {
            return Err(invalid());
        }
        let mut rows = BTreeMap::new();
        let mut last = String::new();
        for _ in 0..n {
            let s = text(&mut r)?;
            let t = total(&mut r)?;
            if !series_ok(&s) || s <= last || t.count == 0 {
                return Err(invalid());
            }
            last = s.clone();
            rows.insert(s, t);
        }
        end(&r);
        Ok(rows)
    }
    pub(super) fn encode_apply(outbox: &BTreeMap<u64, Vec<u8>>) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(outbox.len() as u64);
        for (s, b) in outbox {
            w.u64(*s).bytes(b);
        }
        w.finish()
    }
    /// An apply's batches by sequence, each decoded (and so checked).
    #[cfg(test)]
    pub(super) fn decode_apply(body: &[u8]) -> Result<BTreeMap<u64, Vec<u8>>, Error> {
        let out = split_apply(body)?;
        for b in out.values() {
            decode_batch(b)?;
        }
        Ok(out)
    }
    /// An apply's framing: its batches by sequence, in order, not decoded.
    /// A node decodes only the batches it has not applied, once each (#728).
    pub(super) fn split_apply(body: &[u8]) -> Result<BTreeMap<u64, Vec<u8>>, Error> {
        let mut r = Reader::new(body);
        let n = number(&mut r)?;
        if n == 0 || n > OUTBOX_SIZE as u64 {
            return Err(invalid());
        }
        let mut out = BTreeMap::new();
        let mut last = 0;
        for _ in 0..n {
            let s = number(&mut r)?;
            if s <= last || s > i64::MAX as u64 {
                return Err(invalid());
            }
            last = s;
            out.insert(s, r.bytes().ok_or_else(invalid)?.to_vec());
        }
        end(&r);
        Ok(out)
    }
    pub(super) fn decode_ack(body: &[u8]) -> Result<Ack, Error> {
        let mut r = Reader::new(body);
        let a = Ack {
            have: number(&mut r)?,
            durable: number(&mut r)?,
        };
        end(&r);
        if a.durable > a.have || a.have > i64::MAX as u64 {
            return Err(invalid());
        }
        Ok(a)
    }
    impl State {
        #[cfg(test)]
        pub(super) fn add(&mut self, amounts: &[(String, i64)]) -> Result<(), Error> {
            self.add_with(amounts, 0)
        }
        /// Adds to `pending`, which need hold only the series of `amounts`
        /// (a node loads those alone, #728): `others` is how many pending
        /// series it does not hold. Atomic: on any error the state is
        /// unchanged.
        pub(super) fn add_with(
            &mut self,
            amounts: &[(String, i64)],
            others: usize,
        ) -> Result<(), Error> {
            if amounts.is_empty()
                || amounts.len() > 64
                || amounts.iter().any(|(s, _)| !series_ok(s))
            {
                return Err(invalid());
            }
            let mut touched: BTreeMap<&str, Total> = BTreeMap::new();
            let mut sats = self.stats.saturations;
            for (s, v) in amounts {
                let t = touched
                    .entry(s)
                    .or_insert_with(|| self.pending.get(s).copied().unwrap_or_default());
                merge(t, Total { count: 1, sum: *v }, &mut sats);
            }
            let fresh = touched
                .keys()
                .filter(|s| !self.pending.contains_key(**s))
                .count();
            if others + self.pending.len() + fresh > MAX_SERIES {
                return Err(Error::Full(String::new()));
            }
            for (s, t) in touched {
                self.pending.insert(s.to_owned(), t);
            }
            self.stats.saturations = sats;
            Ok(())
        }
        /// Turns up to `SEAL_SIZE` pending series (the first in byte order)
        /// into the next batch. A node loads only the series it can seal,
        /// and one more to know some are left (#728).
        pub(super) fn seal(&mut self) -> Result<bool, Error> {
            if self.pending.is_empty() || self.outbox.len() >= OUTBOX_SIZE {
                return Ok(false);
            }
            if self.next_seq >= i64::MAX as u64 {
                return Err(Error::Full(String::new()));
            }
            // The next names after the cursor, wrapping to the first: from
            // the first name each time, the same names were sealed every
            // cycle and a name late in byte order waited for the adds to
            // stop (#728). The batch itself is in byte order.
            use std::ops::Bound::{Excluded, Included, Unbounded};
            let cursor = self.progress.cursor.as_str();
            let order: Vec<(String, Total)> = self
                .pending
                .range::<str, _>((Excluded(cursor), Unbounded))
                .chain(self.pending.range::<str, _>((Unbounded, Included(cursor))))
                .take(SEAL_SIZE)
                .map(|(s, t)| (s.clone(), *t))
                .collect();
            if let Some((last, _)) = order.last() {
                self.progress.cursor = last.clone();
            }
            let rows: BTreeMap<_, _> = order.into_iter().collect();
            self.outbox.insert(self.next_seq, encode_batch(&rows));
            self.next_seq += 1;
            for s in rows.keys() {
                self.pending.remove(s);
            }
            Ok(true)
        }
        /// Seals up to `SEALS_PER_ALARM` batches, while the outbox has room
        /// and something is pending, under one durable point; how many
        /// batches.
        pub(super) fn seal_all(&mut self) -> Result<usize, Error> {
            let mut n = 0;
            while n < SEALS_PER_ALARM && self.seal()? {
                n += 1;
            }
            Ok(n)
        }
        /// `child`'s batches, those it has not applied decoded (`Incoming`).
        pub(super) fn incoming(
            &self,
            child: &str,
            batches: &BTreeMap<u64, Vec<u8>>,
        ) -> Result<Incoming, Error> {
            let have = self.children.get(child).map_or(0, |a| a.have);
            batches
                .iter()
                .map(|(seq, body)| {
                    Ok((
                        *seq,
                        if *seq <= have {
                            None
                        } else {
                            Some(decode_batch(body)?)
                        },
                    ))
                })
                .collect()
        }
        // Caller validation is separate so no untrusted identity enters this state.
        #[cfg(test)]
        pub(super) fn apply(
            &mut self,
            child: &str,
            batches: &BTreeMap<u64, Vec<u8>>,
            root: bool,
        ) -> Result<Ack, Error> {
            self.apply_with(child, batches, root, 0)
        }
        /// A child's request. Atomic: on any error the state is unchanged.
        /// A batch the child sent before and this node applied is skipped
        /// without being decoded.
        #[cfg(test)]
        pub(super) fn apply_with(
            &mut self,
            child: &str,
            batches: &BTreeMap<u64, Vec<u8>>,
            root: bool,
            others: usize,
        ) -> Result<Ack, Error> {
            if batches.is_empty() || batches.len() > OUTBOX_SIZE {
                return Err(invalid());
            }
            let incoming = self.incoming(child, batches)?;
            self.apply_incoming(child, incoming, root, others)
        }
        /// `apply`, the batches decoded (`incoming`). On a middle, `pending`
        /// need hold only the series of those batches: `others` is how many
        /// pending series it does not hold.
        pub(super) fn apply_incoming(
            &mut self,
            child: &str,
            batches: Incoming,
            root: bool,
            others: usize,
        ) -> Result<Ack, Error> {
            let mut next = self.clone();
            let mut ack = next.children.get(child).copied().unwrap_or_default();
            for (seq, decoded) in batches {
                if seq <= ack.have {
                    next.stats.repeats_skipped = next.stats.repeats_skipped.saturating_add(1);
                    continue;
                }
                if seq > ack.have + 1 {
                    next.stats.gaps = next.stats.gaps.saturating_add(1);
                    // A child that was put back goes on from the clock, and nobody
                    // knows how many of its batches are missing.
                    let missed = seq - ack.have - 1;
                    if missed < PUT_BACK {
                        next.stats.batches_missed =
                            next.stats.batches_missed.saturating_add(missed);
                    }
                }
                let rows = if root {
                    &mut next.totals
                } else {
                    &mut next.pending
                };
                for (s, t) in decoded.ok_or_else(invalid)? {
                    merge(rows.entry(s).or_default(), t, &mut next.stats.saturations);
                }
                if !root && others + rows.len() > MAX_SERIES {
                    return Err(Error::Full(String::new()));
                }
                ack.have = seq;
                next.stats.batches_applied = next.stats.batches_applied.saturating_add(1);
            }
            next.children.insert(child.into(), ack);
            *self = next;
            Ok(ack)
        }
        pub(super) fn confirm_children(&mut self) {
            for ack in self.children.values_mut() {
                ack.durable = ack.have;
            }
        }
        /// A parent's answer: the batches at or below `durable` are deleted.
        /// When any is, the parent is confirming again, and the confirm wait
        /// starts over (under steady adds it otherwise climbed to 60 s, #728).
        pub(super) fn acknowledge(&mut self, ack: Ack, now: u64) {
            let before = self.outbox.len();
            self.outbox.retain(|s, _| *s > ack.durable);
            if self.outbox.len() < before {
                self.confirm_wait = 0;
                self.progress.progress_at = now;
            }
        }
        /// One alarm's sends: `next_apply`'s calls, at most `MAX_CALLS`,
        /// each `deliver`ed (its answer, or `None` when the call failed).
        /// Stops at the first failure: a later batch must never reach the
        /// parent before an earlier one. The sequences of each call made,
        /// and whether one failed.
        pub(super) fn send_batches(
            &mut self,
            mut deliver: impl FnMut(&BTreeMap<u64, Vec<u8>>) -> Option<Ack>,
            now: u64,
        ) -> (Vec<Vec<u64>>, bool) {
            let mut calls = Vec::new();
            let (mut held, mut failed) = (None, false);
            while calls.len() < MAX_CALLS {
                let Some(seqs) = next_apply(&self.outbox, held) else {
                    break;
                };
                let batches = seqs.iter().map(|s| (*s, self.outbox[s].clone())).collect();
                let last = seqs.last().copied().unwrap_or_default();
                calls.push(seqs);
                let Some(ack) = deliver(&batches) else {
                    failed = true;
                    break;
                };
                self.acknowledge(ack, now);
                // The parent holds what it was sent, or more; anything else
                // (a parent behind its own answer) waits for the next alarm.
                if ack.have < last {
                    break;
                }
                held = Some(ack.have);
            }
            if failed {
                self.progress.failed_sends = self.progress.failed_sends.saturating_add(1);
            } else if !calls.is_empty() {
                self.progress.failed_sends = 0;
            }
            (calls, failed)
        }
        /// Whether this sender's parent has stopped taking its batches: five
        /// sends in a row failed, or no batch was confirmed for
        /// `STALLED_FLUSHES` flush intervals while some waited (#728).
        pub(super) fn stalled(&self, c: &Config, now: u64) -> bool {
            let p = &self.progress;
            !self.outbox.is_empty()
                && (p.failed_sends >= 5
                    || (p.progress_at > 0
                        && now.saturating_sub(p.progress_at) >= STALLED_FLUSHES * c.flush_every_ms))
        }
        pub(super) fn stats(&self, root: bool) -> Stats {
            let mut s = self.stats.clone();
            s.children = self.children.len() as u64;
            s.series = if root {
                self.totals.len()
            } else {
                self.pending.len()
            } as u64;
            s.unconfirmed = self
                .children
                .values()
                .map(|a| a.have - a.durable)
                .max()
                .unwrap_or(0);
            s
        }
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Durable {
        Ready,
        Uploading,
        Stopped,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) struct FlushPlan {
        pub seal: bool,
        pub send: bool,
        pub retry: Option<u64>,
        pub stopped: bool,
    }
    pub(super) fn flush_plan(state: &State, parent: bool, outcome: Durable, now: u64) -> FlushPlan {
        let seal = parent && !state.pending.is_empty() && state.outbox.len() < OUTBOX_SIZE;
        FlushPlan {
            seal,
            send: parent && outcome == Durable::Ready && (seal || !state.outbox.is_empty()),
            retry: (outcome == Durable::Uploading).then_some(now.saturating_add(50)),
            stopped: outcome == Durable::Stopped,
        }
    }
    /// The alarm an `add` or `apply` sets, or `None` to leave `existing` as
    /// it is: the flush interval from now, pulling a later alarm (a confirm
    /// wait) in, never pushing an earlier one out (#728).
    pub(super) fn arm_at(existing: Option<u64>, now: u64, c: &Config) -> Option<u64> {
        let at = now.saturating_add(c.flush_every_ms);
        existing.is_none_or(|e| e > at).then_some(at)
    }
    pub(super) fn next_alarm(
        state: &mut State,
        c: &Config,
        now: u64,
        failed: bool,
        sealed: bool,
        freed: bool,
    ) -> Option<u64> {
        // Rows pending and room in the outbox, after a seal or an answer
        // that made room (`freed`): seal again at once. A full outbox waits
        // for its parent's confirmation (#728).
        let delay = if failed {
            c.flush_every_ms
        } else if state.stats.reached < state.stats.wanted
            || ((sealed || freed) && !state.pending.is_empty() && state.outbox.len() < OUTBOX_SIZE)
        {
            0
        } else if !state.pending.is_empty() {
            c.flush_every_ms
        } else if !state.outbox.is_empty() {
            // The wait backs off for an outbox that does not change; a
            // new batch starts it over, as a confirmation does (#728).
            let wait = if state.confirm_wait == 0 || sealed {
                c.flush_every_ms.saturating_mul(2).min(60_000)
            } else {
                state.confirm_wait
            };
            state.confirm_wait = wait.saturating_mul(2).min(60_000);
            return Some(now.saturating_add(wait));
        } else {
            state.confirm_wait = 0;
            return None;
        };
        state.confirm_wait = 0;
        Some(now.saturating_add(delay))
    }
    /// The sequences of the next apply call, or `None` for none. `held` is
    /// the `have` the parent last answered in this alarm (`None` before
    /// the first answer). The first call carries the oldest batch alone;
    /// each next one the outbox up to the first batch the parent does not
    /// hold. The batches before it are repeats the parent skips without
    /// decoding them, but a parent that lost them since (its node died and
    /// its plain commits with it) applies them again, in order, so no batch
    /// is ever skipped (#728).
    pub(super) fn next_apply(
        outbox: &BTreeMap<u64, Vec<u8>>,
        held: Option<u64>,
    ) -> Option<Vec<u64>> {
        let first = *outbox.keys().next()?;
        let Some(held) = held else {
            return Some(vec![first]);
        };
        let i = outbox.keys().position(|s| *s > held)?;
        Some(outbox.keys().take(i + 1).copied().collect())
    }
    pub(super) fn split(c: &Config, tree: &str, map: &Map) -> Result<directory::Change, Error> {
        if map.entries.is_empty() || map.entries.len() >= 4096 {
            return Err(invalid());
        }
        let e = map
            .entries
            .iter()
            .max_by(|a, b| {
                let width =
                    |e: &directory::Entry| e.hi.map_or(1u128 << 64, u128::from) - u128::from(e.lo);
                width(a).cmp(&width(b)).then_with(|| b.lo.cmp(&a.lo))
            })
            .ok_or_else(invalid)?;
        let hi = e.hi.map_or(1u128 << 64, u128::from);
        let at = ((u128::from(e.lo) + hi) / 2) as u64;
        let n = map.entries.len();
        Ok(directory::Change::Split {
            lo: e.lo,
            at,
            target: c.leaf(tree, n),
            meta: vec![],
            expect: map.version,
            op: format!("s{n}"),
        })
    }
}

/// Ready-made node using default classes and a two second interval.
#[cfg(feature = "actor")]
#[derive(Debug)]
pub struct Node;
#[cfg(feature = "actor")]
impl crate::Actor for Node {
    fn on_init() -> Result<(), String> {
        node::init().map_err(|e| e.to_string())
    }
    fn on_alarm() -> Result<(), String> {
        node::on_alarm(&Config::new()).map_err(|e| e.to_string())
    }
}
#[cfg(feature = "actor")]
impl crate::http::Guest for Node {
    fn handle(r: crate::http::IncomingRequest, o: crate::http::ResponseOutparam) {
        node::handle(&Config::new(), r, o)
    }
}

/// Functions for embedding a node in an application's actor class.
#[cfg(feature = "actor")]
pub mod node {
    use super::core::*;
    use super::*;
    use crate::{Value, alarms, params, storage};
    use std::collections::BTreeMap;

    const SERIES: &[(&str, &str)] = &[("series", "TEXT"), ("count", "INTEGER"), ("sum", "INTEGER")];
    /// A node's tables, in the form `wasmkeep_schema` names.
    pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
        name: "aggregate",
        version: 1,
        tables: &[
            crate::schema::Table {
                name: "wasmkeep_aggregate_pending",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_pending (series TEXT PRIMARY KEY,count INTEGER NOT NULL,sum INTEGER NOT NULL)",
                columns: SERIES,
            },
            crate::schema::Table {
                name: "wasmkeep_aggregate_totals",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_totals (series TEXT PRIMARY KEY,count INTEGER NOT NULL,sum INTEGER NOT NULL)",
                columns: SERIES,
            },
            crate::schema::Table {
                name: "wasmkeep_aggregate_outbox",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_outbox (seq INTEGER PRIMARY KEY,body BLOB NOT NULL)",
                columns: &[("seq", "INTEGER"), ("body", "BLOB")],
            },
            crate::schema::Table {
                name: "wasmkeep_aggregate_children",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_children (child TEXT PRIMARY KEY,have INTEGER NOT NULL,durable INTEGER NOT NULL)",
                columns: &[
                    ("child", "TEXT"),
                    ("have", "INTEGER"),
                    ("durable", "INTEGER"),
                ],
            },
            crate::schema::Table {
                name: "wasmkeep_aggregate_meta",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_meta (id INTEGER PRIMARY KEY CHECK(id=1),next_seq INTEGER NOT NULL,confirm_wait INTEGER NOT NULL,stats BLOB NOT NULL)",
                columns: &[
                    ("id", "INTEGER"),
                    ("next_seq", "INTEGER"),
                    ("confirm_wait", "INTEGER"),
                    ("stats", "BLOB"),
                ],
            },
        ],
    };
    /// Creates the tables. Fails when they are in a form this SDK does not
    /// read (`wasmkeep_schema`).
    pub fn init() -> Result<(), Error> {
        crate::schema::ensure(&mut crate::schema::Host, &PATTERN).map_err(Error::Storage)?;
        for t in PATTERN.tables {
            storage::exec(t.ddl, &[])?;
        }
        crate::life::init(&mut crate::schema::Host).map_err(Error::Storage)
    }
    /// Before a batch is numbered: a node that was put back goes on from the clock. Its
    /// parent has batches under the numbers that it gave since, and would skip new ones
    /// under the same numbers as repeats.
    pub(crate) fn counts_on(
        db: &mut impl crate::schema::Sql,
        own: Option<&str>,
        now_ms: u64,
    ) -> Result<(), String> {
        crate::life::counts_on(db, PATTERN.name, own, now_ms, |db, clock| {
            db.exec(
                "INSERT INTO wasmkeep_aggregate_meta (id,next_seq,confirm_wait,stats) VALUES (1,?1,0,?2) ON CONFLICT(id) DO UPDATE SET next_seq=max(next_seq,excluded.next_seq)",
                &params![clock, encode_meta(&Stats::default(), &Progress::default())],
            )
        })
    }
    fn corrupt() -> Error {
        Error::Storage("invalid aggregation state".into())
    }
    fn integer(rows: &crate::Rows, i: usize, key: &str) -> Result<i64, Error> {
        rows.get(i, key).and_then(Value::as_i64).ok_or_else(corrupt)
    }
    fn string(rows: &crate::Rows, i: usize, key: &str) -> Result<String, Error> {
        rows.get(i, key)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(corrupt)
    }
    fn bytes(rows: &crate::Rows, i: usize, key: &str) -> Result<Vec<u8>, Error> {
        rows.get(i, key)
            .and_then(Value::as_bytes)
            .map(<[u8]>::to_vec)
            .ok_or_else(corrupt)
    }
    /// Which pending series an event reads.
    enum Pending<'a> {
        None,
        /// These names' rows.
        Named(&'a [String]),
        /// The first in byte order, up to what a seal can take, and one
        /// more to know some are left.
        Seal,
    }
    /// What an event reads of its node's state; the meta row always. Each
    /// event loads only what it uses (#728): an add the series it adds, a
    /// seal the series it can seal. Root totals are unbounded: fetched by
    /// key or by a SQL-limited page only.
    fn load(pending: Pending<'_>, outbox: bool, children: bool) -> Result<State, Error> {
        let mut s = State::default();
        let rows = storage::query(
            "SELECT next_seq,confirm_wait,stats FROM wasmkeep_aggregate_meta WHERE id=1",
            &[],
        )?;
        if !rows.is_empty() {
            s.next_seq = integer(&rows, 0, "next_seq")? as u64;
            s.confirm_wait = integer(&rows, 0, "confirm_wait")? as u64;
            (s.stats, s.progress) = decode_meta(&bytes(&rows, 0, "stats")?)?;
        }
        if outbox {
            let rows = storage::query(
                "SELECT seq,body FROM wasmkeep_aggregate_outbox ORDER BY seq",
                &[],
            )?;
            for i in 0..rows.len() {
                s.outbox
                    .insert(integer(&rows, i, "seq")? as u64, bytes(&rows, i, "body")?);
            }
        }
        if children {
            let rows = storage::query(
                "SELECT child,have,durable FROM wasmkeep_aggregate_children",
                &[],
            )?;
            for i in 0..rows.len() {
                s.children.insert(
                    string(&rows, i, "child")?,
                    Ack {
                        have: integer(&rows, i, "have")? as u64,
                        durable: integer(&rows, i, "durable")? as u64,
                    },
                );
            }
        }
        s.pending = match pending {
            Pending::None => BTreeMap::new(),
            Pending::Named(names) => keyed("pending", names)?,
            Pending::Seal => {
                // The next names after the cursor, wrapping to the first.
                let want = OUTBOX_SIZE
                    .saturating_sub(s.outbox.len())
                    .min(SEALS_PER_ALARM)
                    * SEAL_SIZE
                    + 1;
                let cursor = s.progress.cursor.clone();
                let mut rows = row_totals(storage::query(
                    "SELECT series,count,sum FROM wasmkeep_aggregate_pending WHERE series>?1 ORDER BY series LIMIT ?2",
                    &params![cursor.clone(), want as i64],
                )?)?;
                if rows.len() < want {
                    rows.extend(row_totals(storage::query(
                        "SELECT series,count,sum FROM wasmkeep_aggregate_pending WHERE series<=?1 ORDER BY series LIMIT ?2",
                        &params![cursor, (want - rows.len()) as i64],
                    )?)?);
                }
                rows
            }
        };
        Ok(s)
    }
    /// How many pending series this node holds that `held` does not.
    fn others(held: &BTreeMap<String, Total>) -> Result<usize, Error> {
        let rows = storage::query("SELECT COUNT(*) AS n FROM wasmkeep_aggregate_pending", &[])?;
        Ok((integer(&rows, 0, "n")? as usize).saturating_sub(held.len()))
    }
    fn row_totals(rows: crate::Rows) -> Result<BTreeMap<String, Total>, Error> {
        (0..rows.len())
            .map(|i| {
                Ok((
                    string(&rows, i, "series")?,
                    Total {
                        count: integer(&rows, i, "count")? as u64,
                        sum: integer(&rows, i, "sum")?,
                    },
                ))
            })
            .collect()
    }
    /// The rows of `table` (`pending` or `totals`) of these names.
    fn keyed(table: &str, names: &[String]) -> Result<BTreeMap<String, Total>, Error> {
        let mut totals = BTreeMap::new();
        // Bound both the result size and the number of SQL bind parameters.
        for chunk in names.chunks(64) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
            totals.extend(row_totals(storage::query(
                &format!("SELECT series,count,sum FROM wasmkeep_aggregate_{table} WHERE series IN ({placeholders})"),
                &params,
            )?)?);
        }
        Ok(totals)
    }
    fn load_totals(names: &[String]) -> Result<BTreeMap<String, Total>, Error> {
        keyed("totals", names)
    }
    // Counts use all 64 bits of SQLite's integer, decoded as u64. Arithmetic
    // happens in the pure core, never SQLite's signed/REAL arithmetic.
    fn save_rows(
        table: &str,
        before: &BTreeMap<String, Total>,
        after: &BTreeMap<String, Total>,
    ) -> Result<(), Error> {
        for k in before.keys().filter(|k| !after.contains_key(*k)) {
            storage::exec(
                &format!("DELETE FROM wasmkeep_aggregate_{table} WHERE series=?1"),
                &params![k.clone()],
            )?;
        }
        let changed: Vec<_> = after
            .iter()
            .filter(|(k, t)| before.get(*k) != Some(*t))
            .collect();
        // One statement for up to 64 rows rather than a host call per
        // series (#728).
        for chunk in changed.chunks(64) {
            let rows = vec!["(?,?,?)"; chunk.len()].join(",");
            let mut values = Vec::with_capacity(chunk.len() * 3);
            for (k, t) in chunk {
                values.extend([
                    Value::Text((*k).clone()),
                    Value::Integer(t.count as i64),
                    Value::Integer(t.sum),
                ]);
            }
            storage::exec(
                &format!(
                    "INSERT INTO wasmkeep_aggregate_{table} (series,count,sum) VALUES {rows} ON CONFLICT(series) DO UPDATE SET count=excluded.count,sum=excluded.sum"
                ),
                &values,
            )?;
        }
        Ok(())
    }
    fn save(before: &State, after: &State) -> Result<(), Error> {
        save_rows("pending", &before.pending, &after.pending)?;
        save_rows("totals", &before.totals, &after.totals)?;
        for seq in before
            .outbox
            .keys()
            .filter(|s| !after.outbox.contains_key(s))
        {
            storage::exec(
                "DELETE FROM wasmkeep_aggregate_outbox WHERE seq=?1",
                &params![*seq as i64],
            )?;
        }
        // A sealed batch never changes: a row is written once, when it appears.
        for (seq, body) in after
            .outbox
            .iter()
            .filter(|(s, _)| !before.outbox.contains_key(s))
        {
            storage::exec(
                "INSERT INTO wasmkeep_aggregate_outbox (seq,body) VALUES (?1,?2)",
                &params![*seq as i64, body.clone()],
            )?;
        }
        for (child, ack) in after
            .children
            .iter()
            .filter(|(c, a)| before.children.get(*c) != Some(*a))
        {
            storage::exec(
                "INSERT INTO wasmkeep_aggregate_children (child,have,durable) VALUES (?1,?2,?3) ON CONFLICT(child) DO UPDATE SET have=excluded.have,durable=excluded.durable",
                &params![child.clone(), ack.have as i64, ack.durable as i64],
            )?;
        }
        storage::exec(
            "INSERT INTO wasmkeep_aggregate_meta (id,next_seq,confirm_wait,stats) VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE SET next_seq=excluded.next_seq,confirm_wait=excluded.confirm_wait,stats=excluded.stats",
            &params![
                after.next_seq as i64,
                after.confirm_wait as i64,
                encode_meta(&after.stats, &after.progress)
            ],
        )?;
        Ok(())
    }
    fn persist(before: &State, after: &State, durable: bool) -> Result<(), Error> {
        storage::exec("BEGIN", &[])?;
        let result = save(before, after).and_then(|()| {
            if durable {
                storage::exec_durable("COMMIT", &[])
            } else {
                storage::exec("COMMIT", &[])
            }
            .map(|_| ())
            .map_err(Error::from)
        });
        if result.is_err() {
            let _ = storage::exec("ROLLBACK", &[]);
        }
        result
    }
    fn arm(c: &Config) {
        if let Some(at) = arm_at(alarms::get_alarm(), crate::now_ms(), c) {
            alarms::set_alarm(at);
        }
    }
    fn serve(
        c: &Config,
        role: Role,
        tree: &str,
        tenant: &str,
        caller: &str,
        op: &str,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), Error> {
        if op == "apply" && !role.accepts(c, tree, tenant, caller) {
            return Err(Error::Forbidden(String::new()));
        }
        match op {
            "add" | "add-durable" if matches!(role, Role::Leaf(_)) => {
                // Only the series this add touches (#728), as a root reads
                // its totals.
                let amounts = decode_add(body)?;
                let names: Vec<String> = amounts
                    .iter()
                    .map(|(s, _)| s.clone())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let before = load(Pending::Named(&names), false, false)?;
                let mut s = before.clone();
                let fresh = names.iter().any(|n| !before.pending.contains_key(n));
                let rest = if fresh { others(&before.pending)? } else { 0 };
                s.add_with(&amounts, rest)?;
                arm(c);
                persist(&before, &s, op == "add-durable")?;
                Ok((204, vec![]))
            }
            "apply" if !matches!(role, Role::Leaf(_)) => {
                let batches = split_apply(body)?;
                let mut before = load(Pending::None, false, true)?;
                // Each batch this node has not applied is decoded once; the
                // others not at all.
                let incoming = before.incoming(caller, &batches)?;
                let names: Vec<String> = incoming
                    .values()
                    .flatten()
                    .flat_map(|rows| rows.keys().cloned())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let mut rest = 0;
                if role == Role::Root {
                    before.totals = load_totals(&names)?;
                } else {
                    before.pending = keyed("pending", &names)?;
                    if !names.is_empty() {
                        rest = others(&before.pending)?;
                    }
                }
                let mut s = before.clone();
                let ack = s.apply_incoming(caller, incoming, role == Role::Root, rest)?;
                arm(c);
                persist(&before, &s, false)?;
                let mut w = Writer::default();
                w.u64(ack.have).u64(ack.durable);
                Ok((200, w.finish()))
            }
            _ => serve_root(role, op, body),
        }
    }
    fn serve_root(role: Role, op: &str, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
        let before = load(Pending::None, false, op == "stats")?;
        let mut s = before.clone();
        match op {
            "setup" if role == Role::Root => {
                let n = decode_setup(body)?;
                if !(1..=4096).contains(&n) {
                    return Err(invalid());
                }
                if n < s.stats.wanted.max(s.stats.reached) {
                    return Err(Error::Conflict(String::new()));
                }
                s.stats.wanted = n;
                alarms::set_alarm(crate::now_ms());
                persist(&before, &s, true)?;
                Ok((200, vec![]))
            }
            "read" if role == Role::Root => {
                let names = decode_read(body)?;
                let totals = load_totals(&names)?;
                let mut w = Writer::default();
                for name in names {
                    match totals.get(&name) {
                        Some(t) => {
                            w.u64(1);
                            put_total(&mut w, *t);
                        }
                        None => {
                            w.u64(0);
                        }
                    }
                }
                Ok((200, w.finish()))
            }
            "list" if role == Role::Root => {
                let (prefix, after, n) = decode_list(body)?;
                // BINARY order matches Rust string order; substr treats %, _
                // and non-ASCII prefixes literally, unlike LIKE.
                let rows = row_totals(storage::query(
                    "SELECT series,count,sum FROM wasmkeep_aggregate_totals WHERE series>=?1 AND series>?2 AND substr(series,1,length(?1))=?1 ORDER BY series LIMIT ?3",
                    &params![prefix, after, n as i64 + 1],
                )?)?;
                let more = rows.len() > n as usize;
                let rows: Vec<_> = rows.into_iter().take(n as usize).collect();
                let mut w = Writer::default();
                w.u64(u64::from(more)).u64(rows.len() as u64);
                for (name, t) in rows {
                    w.bytes(name.as_bytes());
                    put_total(&mut w, t);
                }
                Ok((200, w.finish()))
            }
            "stats" if role == Role::Root => {
                // A stats request has no fields: any body is a later
                // version's, and ignored.
                let mut stats = s.stats(true);
                let rows =
                    storage::query("SELECT COUNT(*) AS n FROM wasmkeep_aggregate_totals", &[])?;
                stats.series = integer(&rows, 0, "n")? as u64;
                Ok((200, stats.encode()))
            }
            _ => Err(invalid()),
        }
    }
    /// Serves only local database operations. Requires a trusted inside caller.
    pub fn handle(
        c: &Config,
        request: crate::http::IncomingRequest,
        out: crate::http::ResponseOutparam,
    ) {
        let result = (|| {
            let a = crate::actors::self_address();
            let (tree, role) = Role::parse(c, &a.class, &a.name)?;
            let caller = wire::caller(&request)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::Forbidden(String::new()))?;
            if !matches!(request.method(), crate::http::Method::Post) {
                return Err(invalid());
            }
            let path = request.path_with_query().unwrap_or_default();
            let op = path.strip_prefix(PREFIX).ok_or_else(invalid)?;
            let body = crate::http::read_body(&request, 1024 * 1024).ok_or_else(invalid)?;
            serve(c, role, &tree, &a.tenant, &caller, op, &body)
        })();
        let (status, body) = match result {
            Ok(v) => v,
            Err(e) => {
                let status = match e {
                    Error::Full(_) => {
                        alarms::set_alarm(crate::now_ms());
                        503
                    }
                    Error::Forbidden(_) => 403,
                    Error::Conflict(_) => 409,
                    Error::Invalid(_) => 400,
                    _ => 500,
                };
                (status, e.to_string().into_bytes())
            }
        };
        crate::http::respond(out, status, "application/octet-stream", &body);
    }
    fn shape(c: &Config, tree: &str, s: &mut State) -> Result<(), Error> {
        if s.stats.reached >= s.stats.wanted {
            return Ok(());
        }
        let directory = c.directory(tree);
        let map = match directory.entries() {
            Ok(m) => m,
            Err(directory::Error::NotFound(_)) => directory.create(&c.leaf(tree, 0), &[])?,
            Err(e) => return Err(e.into()),
        };
        s.stats.reached = map.entries.len() as u64;
        if s.stats.reached < s.stats.wanted {
            let map = directory.change(&split(c, tree, &map)?)?;
            s.stats.reached = map.entries.len() as u64;
        }
        Ok(())
    }
    /// Establishes durability before any upward send. A timed-out durable point
    /// retries in 50 ms; other storage errors propagate to the host alarm retry.
    pub fn on_alarm(c: &Config) -> Result<(), Error> {
        alarm(c, || Ok(()))
    }
    /// Integration-test interruption immediately after a successful durable
    /// point, before child confirmation or any upward call. Not enabled by default.
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn on_alarm_with_durable_hook(
        c: &Config,
        hook: impl FnOnce() -> Result<(), Error>,
    ) -> Result<(), Error> {
        alarm(c, hook)
    }
    /// Logs, at most once a minute, that `parent` has stopped taking this
    /// node's batches (`stalled`). Nothing is lost meanwhile: the batches
    /// stay in the outbox and the adds in pending.
    fn warn_if_stalled(c: &Config, parent: &str, s: &mut State, now: u64) {
        if !s.stalled(c, now) || now.saturating_sub(s.progress.warned_at) < 60_000 {
            return;
        }
        s.progress.warned_at = now;
        let since = if s.progress.progress_at > 0 {
            format!(
                "{} s",
                now.saturating_sub(s.progress.progress_at).div_ceil(1000)
            )
        } else {
            "a while".into()
        };
        eprintln!(
            "aggregate: {parent} has confirmed no batch of this node for {since} ({} waiting, {} sends failed in a row); a parent over its CPU budget shows in wasmkeep_cpu_budget_exceeded_total",
            s.outbox.len(),
            s.progress.failed_sends
        );
    }
    fn alarm(c: &Config, after_durable: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
        let a = crate::actors::self_address();
        let (tree, role) = Role::parse(c, &a.class, &a.name)?;
        let parent = role.parent(c, &tree);
        if parent.is_some() {
            let own = crate::life::own();
            counts_on(&mut crate::schema::Host, own.as_deref(), crate::now_ms())
                .map_err(Error::Storage)?;
        }
        let before = load(Pending::Seal, true, true)?;
        let mut s = before.clone();
        let plan = flush_plan(&s, parent.is_some(), Durable::Ready, crate::now_ms());
        if (plan.seal && s.outbox.is_empty())
            || (!s.outbox.is_empty() && s.progress.progress_at == 0)
        {
            // The wait for a confirmation starts with the first batch, or
            // now for batches a 0.16.0 node left (it kept no time).
            s.progress.progress_at = crate::now_ms();
        }
        // One batch of at most 128 series under one durable point (#728).
        let sealed = if plan.seal { s.seal_all()? > 0 } else { false };
        let point = if sealed {
            persist(&before, &s, true)
        } else {
            storage::flush().map_err(Error::from)
        };
        let outcome = match &point {
            Ok(()) => Durable::Ready,
            Err(Error::Storage(m)) if m.contains("not durable: still uploading") => {
                Durable::Uploading
            }
            Err(_) => Durable::Stopped,
        };
        let plan = flush_plan(&s, parent.is_some(), outcome, crate::now_ms());
        if let Some(at) = plan.retry {
            alarms::set_alarm(at);
            return Ok(());
        }
        if plan.stopped {
            return point;
        }
        after_durable()?;
        // No event can run between the durable point and this plain update.
        let durable_state = s.clone();
        s.confirm_children();
        persist(&durable_state, &s, false)?;
        let before_send = s.clone();
        let mut failed = false;
        if role == Role::Root
            && let Err(e) = shape(c, &tree, &mut s)
        {
            eprintln!("aggregate: setup of {tree} failed: {e}");
            failed = true;
        }
        let waiting = s.outbox.len();
        if let Some(parent) = &parent {
            if plan.send {
                // One new batch per apply call, oldest first, so one apply
                // costs the parent one batch at most (#728).
                let (_, send_failed) = s.send_batches(
                    |batches| {
                        let r = wire::call(
                            parent,
                            "POST",
                            format!("{PREFIX}apply"),
                            vec![],
                            encode_apply(batches),
                        )
                        .ok()?;
                        (r.status == 200).then(|| decode_ack(&r.body).ok())?
                    },
                    crate::now_ms(),
                );
                failed |= send_failed;
            }
            warn_if_stalled(c, parent, &mut s, crate::now_ms());
        }
        let freed = s.outbox.len() < waiting;
        if let Some(at) = next_alarm(&mut s, c, crate::now_ms(), failed, sealed, freed) {
            alarms::set_alarm(at);
        }
        persist(&before_send, &s, false)?;
        Ok(())
    }
}
/// The tree's split rule, for the shard module's tests (ADR 0049 shares it).
#[cfg(test)]
pub(crate) fn core_split_for_tests(
    c: &Config,
    tree: &str,
    map: &Map,
) -> Result<directory::Change, Error> {
    core::split(c, tree, map)
}
#[cfg(test)]
#[path = "aggregate/tests.rs"]
mod tests;
