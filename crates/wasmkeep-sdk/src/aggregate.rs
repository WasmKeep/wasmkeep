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
#[cfg(any(feature = "actor", test))]
const BATCH_SIZE: usize = 1024;
#[cfg(any(feature = "actor", test))]
const OUTBOX_SIZE: usize = 4;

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
pub enum Error {
    Full,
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
        let r = wire::call(address, "POST", format!("{PREFIX}{op}"), vec![], body).map(|r| {
            let unknown = outcome_unknown(&r.headers);
            (r.status, unknown, r.body)
        });
        outcome(address, r)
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
/// The header on a host's answer for a request that may have run although
/// the answer is not the actor's (`unknown`).
const OUTCOME: &str = "x-wasmkeep-outcome";
/// Whether an answer's headers mark its outcome unknown: any
/// `x-wasmkeep-outcome` header (in any case) whose value is `unknown`,
/// wherever it is among them.
fn outcome_unknown(headers: &[(String, String)]) -> bool {
    headers
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case(OUTCOME) && v == "unknown")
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
        Ok((status, unknown, body)) => match status {
            200 | 204 => (Ok(body), false),
            503 if unknown => (
                Err(Error::Call(format!(
                    "aggregate answered 503 of unknown outcome: {}",
                    String::from_utf8_lossy(&body)
                ))),
                false,
            ),
            400 => (Err(invalid()), false),
            403 => (Err(Error::Forbidden), false),
            409 => (Err(Error::Conflict), false),
            503 => (Err(Error::Full), true),
            _ => (
                Err(Error::Call(format!(
                    "aggregate answered {status}: {}",
                    String::from_utf8_lossy(&body)
                ))),
                // 429: the queue of a leaf on another node was full; never
                // when the host says the outcome is unknown.
                status == 429 && !unknown,
            ),
        },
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
            }
        }
    }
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
    pub(super) fn decode_apply(body: &[u8]) -> Result<BTreeMap<u64, Vec<u8>>, Error> {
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
            let b = r.bytes().ok_or_else(invalid)?.to_vec();
            decode_batch(&b)?;
            out.insert(s, b);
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
        pub(super) fn add(&mut self, amounts: &[(String, i64)]) -> Result<(), Error> {
            if amounts.is_empty()
                || amounts.len() > 64
                || amounts.iter().any(|(s, _)| !series_ok(s))
            {
                return Err(invalid());
            }
            let mut next = self.pending.clone();
            let mut sats = self.stats.saturations;
            for (s, v) in amounts {
                merge(
                    next.entry(s.clone()).or_default(),
                    Total { count: 1, sum: *v },
                    &mut sats,
                );
            }
            if next.len() > MAX_SERIES {
                return Err(Error::Full);
            }
            self.pending = next;
            self.stats.saturations = sats;
            Ok(())
        }
        pub(super) fn seal(&mut self) -> Result<bool, Error> {
            if self.pending.is_empty() || self.outbox.len() >= OUTBOX_SIZE {
                return Ok(false);
            }
            if self.next_seq >= i64::MAX as u64 {
                return Err(Error::Full);
            }
            let rows: BTreeMap<_, _> = self
                .pending
                .iter()
                .take(BATCH_SIZE)
                .map(|(s, t)| (s.clone(), *t))
                .collect();
            self.outbox.insert(self.next_seq, encode_batch(&rows));
            self.next_seq += 1;
            for s in rows.keys() {
                self.pending.remove(s);
            }
            Ok(true)
        }
        // Caller validation is separate so no untrusted identity enters this state.
        pub(super) fn apply(
            &mut self,
            child: &str,
            batches: &BTreeMap<u64, Vec<u8>>,
            root: bool,
        ) -> Result<Ack, Error> {
            // Validate even skipped batches and keep the entire request atomic on full.
            decode_apply(&encode_apply(batches))?;
            let mut next = self.clone();
            let mut ack = next.children.get(child).copied().unwrap_or_default();
            for (seq, body) in batches {
                if *seq <= ack.have {
                    next.stats.repeats_skipped = next.stats.repeats_skipped.saturating_add(1);
                    continue;
                }
                if *seq > ack.have + 1 {
                    next.stats.gaps = next.stats.gaps.saturating_add(1);
                    next.stats.batches_missed =
                        next.stats.batches_missed.saturating_add(seq - ack.have - 1);
                }
                let rows = if root {
                    &mut next.totals
                } else {
                    &mut next.pending
                };
                for (s, t) in decode_batch(body)? {
                    merge(rows.entry(s).or_default(), t, &mut next.stats.saturations);
                }
                if !root && rows.len() > MAX_SERIES {
                    return Err(Error::Full);
                }
                ack.have = *seq;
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
        pub(super) fn acknowledge(&mut self, ack: Ack) {
            self.outbox.retain(|s, _| *s > ack.durable);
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
    ) -> Option<u64> {
        let delay =
            if state.stats.reached < state.stats.wanted || (sealed && !state.pending.is_empty()) {
                0
            } else if !state.pending.is_empty() || failed {
                c.flush_every_ms
            } else if !state.outbox.is_empty() {
                let wait = if state.confirm_wait == 0 {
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
        Ok(())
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
    fn load() -> Result<State, Error> {
        // Pending is capped by MAX_SERIES. Root totals are unbounded and must
        // only be fetched by key or by a SQL-limited page, never by this loader.
        let mut s = State {
            pending: row_totals(storage::query(
                "SELECT series,count,sum FROM wasmkeep_aggregate_pending",
                &[],
            )?)?,
            ..State::default()
        };
        let rows = storage::query(
            "SELECT seq,body FROM wasmkeep_aggregate_outbox ORDER BY seq",
            &[],
        )?;
        for i in 0..rows.len() {
            s.outbox
                .insert(integer(&rows, i, "seq")? as u64, bytes(&rows, i, "body")?);
        }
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
        let rows = storage::query(
            "SELECT next_seq,confirm_wait,stats FROM wasmkeep_aggregate_meta WHERE id=1",
            &[],
        )?;
        if !rows.is_empty() {
            s.next_seq = integer(&rows, 0, "next_seq")? as u64;
            s.confirm_wait = integer(&rows, 0, "confirm_wait")? as u64;
            s.stats = Stats::decode(&bytes(&rows, 0, "stats")?)?;
        }
        Ok(s)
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
    fn load_totals(names: &[String]) -> Result<BTreeMap<String, Total>, Error> {
        let mut totals = BTreeMap::new();
        // Bound both the result size and the number of SQL bind parameters.
        for chunk in names.chunks(64) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
            totals.extend(row_totals(storage::query(
                &format!("SELECT series,count,sum FROM wasmkeep_aggregate_totals WHERE series IN ({placeholders})"),
                &params,
            )?)?);
        }
        Ok(totals)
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
        for (k, t) in after.iter().filter(|(k, t)| before.get(*k) != Some(*t)) {
            storage::exec(
                &format!(
                    "INSERT INTO wasmkeep_aggregate_{table} (series,count,sum) VALUES (?1,?2,?3) ON CONFLICT(series) DO UPDATE SET count=excluded.count,sum=excluded.sum"
                ),
                &params![k.clone(), t.count as i64, t.sum],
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
        for (seq, body) in after
            .outbox
            .iter()
            .filter(|(s, b)| before.outbox.get(s) != Some(*b))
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
                after.stats.encode()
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
            return Err(Error::Forbidden);
        }
        let before = load()?;
        let mut s = before.clone();
        match op {
            "add" | "add-durable" if matches!(role, Role::Leaf(_)) => {
                s.add(&decode_add(body)?)?;
                arm(c);
                persist(&before, &s, op == "add-durable")?;
                Ok((204, vec![]))
            }
            "apply" if !matches!(role, Role::Leaf(_)) => {
                let batches = decode_apply(body)?;
                let mut before = before;
                if role == Role::Root {
                    let have = s.children.get(caller).map_or(0, |a| a.have);
                    let mut names = std::collections::BTreeSet::new();
                    for (_, body) in batches.iter().filter(|(seq, _)| **seq > have) {
                        names.extend(decode_batch(body)?.into_keys());
                    }
                    before.totals = load_totals(&names.into_iter().collect::<Vec<_>>())?;
                    s.totals = before.totals.clone();
                }
                let ack = s.apply(caller, &batches, role == Role::Root)?;
                arm(c);
                persist(&before, &s, false)?;
                let mut w = Writer::default();
                w.u64(ack.have).u64(ack.durable);
                Ok((200, w.finish()))
            }
            "setup" if role == Role::Root => {
                let n = decode_setup(body)?;
                if !(1..=4096).contains(&n) {
                    return Err(invalid());
                }
                if n < s.stats.wanted.max(s.stats.reached) {
                    return Err(Error::Conflict);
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
                .ok_or(Error::Forbidden)?;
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
                    Error::Full => {
                        alarms::set_alarm(crate::now_ms());
                        503
                    }
                    Error::Forbidden => 403,
                    Error::Conflict => 409,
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
            Err(directory::Error::NotFound) => directory.create(&c.leaf(tree, 0), &[])?,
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
    fn alarm(c: &Config, after_durable: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
        let a = crate::actors::self_address();
        let (tree, role) = Role::parse(c, &a.class, &a.name)?;
        let parent = role.parent(c, &tree);
        let before = load()?;
        let mut s = before.clone();
        let plan = flush_plan(&s, parent.is_some(), Durable::Ready, crate::now_ms());
        let sealed = if plan.seal { s.seal()? } else { false };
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
        if role == Role::Root {
            failed = shape(c, &tree, &mut s).is_err();
        }
        if plan.send
            && let Some(parent) = parent
        {
            let result = wire::call(
                &parent,
                "POST",
                format!("{PREFIX}apply"),
                vec![],
                encode_apply(&s.outbox),
            );
            match result {
                Ok(r) if r.status == 200 => match decode_ack(&r.body) {
                    Ok(ack) => s.acknowledge(ack),
                    Err(_) => failed = true,
                },
                _ => failed = true,
            }
        }
        if let Some(at) = next_alarm(&mut s, c, crate::now_ms(), failed, sealed) {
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
