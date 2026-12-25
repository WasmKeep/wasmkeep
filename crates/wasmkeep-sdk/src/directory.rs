//! One range map per actor (ADR 0040). Deploy [`Directory`] as an internal
//! class, or delegate your class's init/handle to [`handler`]. The directory
//! never calls another actor; [`Client`] is for its callers.
//!
//! Bounds are unsigned 64-bit points; `hi = None` means 2^64. Versions fit
//! SQLite's positive signed integer range. Only the creator may mutate a map.
//! The latest split/merge op id is retained: owners keep one pending operation
//! and retry it before submitting the next. Reusing an older id is not a replay.
//!
//! With each change the directory notes that it runs: its op id, the range that
//! it gave and between which two targets, in the change's own transaction. The
//! owner has the note taken out once the change has ended ([`Client::settle`])
//! and reads it with the map ([`Client::named`]). An owner put back by a restore
//! can so tell a change that runs from one that is over (ADR 0058).
use crate::wire::{self, Reader, Writer};
#[cfg(feature = "actor")]
use crate::{Value, params, storage};

/// Maximum number of ranges in a map.
pub const MAX_ENTRIES: usize = 4096;
/// Maximum owner metadata per entry, in bytes.
pub const MAX_META: usize = 1024;
const PREFIX: &str = "/wasmkeep-directory/v1/";
#[cfg(feature = "actor")]
const MAX_BODY: usize = 16 * 1024 * 1024;

/// A half-open range. `None` is the exclusive upper bound 2^64.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub lo: u64,
    pub hi: Option<u64>,
    pub target: String,
    pub version: u64,
    pub meta: Vec<u8>,
}
/// A consistent map snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Map {
    pub version: u64,
    pub entries: Vec<Entry>,
}
impl Map {
    /// Finds a point in this snapshot, without contacting the directory.
    pub fn lookup(&self, point: u64) -> Option<&Entry> {
        self.entries
            .iter()
            .find(|e| e.lo <= point && e.hi.is_none_or(|hi| point < hi))
    }
}
/// A change that the map holds and that its owner has not ended: the range that
/// it gave, `[lo, hi)`, from which target to which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Open {
    pub op: String,
    pub lo: u64,
    pub hi: Option<u64>,
    pub source: String,
    pub target: String,
}
/// What the directory notes of the map's last change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Note {
    /// No change runs.
    Ended,
    /// This one does.
    Open(Open),
    /// The last one, `op`, was made by code that writes no note: nothing says
    /// whether it runs.
    Unknown { op: String },
}
/// The answer to [`Client::named`], from one event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Named {
    pub map: Map,
    pub note: Note,
    /// The incarnation that the directory runs as
    /// (`WASMKEEP_HOST_INCARNATION`); `None` if its node does not say.
    pub incarnation: Option<String>,
}
/// Which adjacent entry supplies the merged target and metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    Left,
    Right,
}
/// A conditional, replayable map change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Split {
        lo: u64,
        at: u64,
        target: String,
        meta: Vec<u8>,
        expect: u64,
        op: String,
    },
    Merge {
        lo: u64,
        keep: Keep,
        expect: u64,
        op: String,
    },
}
impl Change {
    #[cfg(any(feature = "actor", test))]
    fn condition(&self) -> (u64, &str) {
        match self {
            Self::Split { expect, op, .. } | Self::Merge { expect, op, .. } => (*expect, op),
        }
    }
}
/// A directory refusal. A conflict includes the current map version.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// No map (or no such call in an SDK before it): the directory's text.
    NotFound(String),
    /// Not the owner of the map: the directory's text.
    Forbidden(String),
    /// Another version than the one asked for: the map's.
    Conflict(u64),
    Invalid(String),
    Storage(String),
    Call(String),
}
impl Error {
    /// What a directory says in the body of its refusal.
    #[cfg(feature = "actor")]
    fn said(&self) -> &str {
        match self {
            Self::Conflict(_) => "version conflict",
            Self::NotFound(m)
            | Self::Forbidden(m)
            | Self::Invalid(m)
            | Self::Storage(m)
            | Self::Call(m) => m,
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(m) => write!(f, "directory 404: {m}"),
            Self::Forbidden(m) => write!(f, "directory 403: {m}"),
            Self::Conflict(_) => write!(f, "directory 409: {REFUSED}"),
            Self::Invalid(m) => write!(f, "directory 400: {m}"),
            Self::Storage(m) | Self::Call(m) => f.write_str(m),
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
/// A refusal without a text.
const REFUSED: &str = "directory refused request";
#[cfg(any(feature = "actor", test))]
pub(crate) fn not_found() -> Error {
    Error::NotFound("no such map".into())
}
#[cfg(any(feature = "actor", test))]
fn forbidden() -> Error {
    Error::Forbidden("not the owner".into())
}
fn invalid() -> Error {
    Error::Invalid("invalid directory request or reply".into())
}
/// The map's next version.
#[cfg(any(feature = "actor", test))]
fn after(version: u64) -> Result<u64, Error> {
    let next = version.checked_add(1);
    next.filter(|v| *v <= i64::MAX as u64).ok_or_else(invalid)
}
fn target_meta(target: &str, meta: &[u8]) -> Result<(), Error> {
    let Some((class, name)) = target.split_once('/') else {
        return Err(invalid());
    };
    if class.is_empty()
        || name.is_empty()
        || target.len() > 1024
        || target.chars().any(char::is_control)
        || meta.len() > MAX_META
    {
        return Err(invalid());
    }
    Ok(())
}
/// FNV-1a over bytes, followed by fmix64. Shared with the TypeScript SDK.
pub fn point(key: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in key {
        h = (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}
#[cfg(any(feature = "actor", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct State {
    pub(crate) owner: String,
    pub(crate) map: Map,
    pub(crate) last_op: Option<String>,
    pub(crate) last_result: Option<Vec<u8>>,
    /// The change that has not ended, written with the change itself.
    pub(crate) open: Option<Open>,
    /// The last change whose note was written. If it is not `last_op`, code
    /// that writes no note made that one, and `open` says nothing of it.
    pub(crate) noted: Option<String>,
}
#[cfg(any(feature = "actor", test))]
impl State {
    pub(crate) fn create(owner: &str, target: &str, meta: &[u8]) -> Result<Self, Error> {
        target_meta(target, meta)?;
        Ok(Self {
            owner: owner.into(),
            map: Map {
                version: 1,
                entries: vec![Entry {
                    lo: 0,
                    hi: None,
                    target: target.into(),
                    version: 1,
                    meta: meta.into(),
                }],
            },
            last_op: None,
            last_result: None,
            open: None,
            noted: None,
        })
    }
    fn of(&self, caller: &str) -> Result<(), Error> {
        if caller == self.owner {
            Ok(())
        } else {
            Err(forbidden())
        }
    }
    /// What is noted of the last change. Its owner's to ask.
    pub(crate) fn note(&self, caller: &str) -> Result<Note, Error> {
        self.of(caller)?;
        Ok(match (&self.last_op, &self.open) {
            (Some(op), _) if self.noted.as_ref() != Some(op) => Note::Unknown { op: op.clone() },
            (_, Some(open)) => Note::Open(open.clone()),
            (_, None) => Note::Ended,
        })
    }
    /// Writes the note of the last change, if that is `op`: it runs as `open`
    /// says, or it has ended. Of any other change: nothing.
    pub(crate) fn noting(
        &self,
        caller: &str,
        op: &str,
        open: Option<&Open>,
    ) -> Result<Self, Error> {
        self.of(caller)?;
        let mut next = self.clone();
        if self.last_op.as_deref() == Some(op) {
            next.noted.clone_from(&self.last_op);
            next.open = open.cloned();
        }
        Ok(next)
    }
    /// Takes the note of `op` out: it has ended. Another change's note stays.
    pub(crate) fn settled(&self, caller: &str, op: &str) -> Result<Self, Error> {
        self.of(caller)?;
        let mut next = self.clone();
        next.open = next.open.filter(|o| o.op != op);
        Ok(next)
    }
    /// Shuts out the change `op`, which was asked at version `expect`: `true` if it
    /// was made before. Otherwise the map has another version from here on, with the
    /// same entries, so that change meets a conflict however late it comes. One
    /// answer to both: asked first, it could be made before it is shut out.
    pub(crate) fn fenced(
        &self,
        caller: &str,
        op: &str,
        expect: u64,
    ) -> Result<(Self, bool), Error> {
        self.of(caller)?;
        let mut next = self.clone();
        let made = self.last_op.as_deref() == Some(op);
        if !made && self.map.version == expect {
            next.map.version = after(expect)?;
        }
        Ok((next, made))
    }
    pub(crate) fn change(&self, caller: &str, change: &Change) -> Result<Self, Error> {
        if caller != self.owner {
            return Err(forbidden());
        }
        let (expect, op) = change.condition();
        if op.is_empty() || op.len() > 1024 {
            return Err(invalid());
        }
        if self.last_op.as_deref() == Some(op) {
            return Ok(self.clone());
        }
        if expect != self.map.version {
            return Err(Error::Conflict(self.map.version));
        }
        let version = after(self.map.version)?;
        let mut next = self.clone();
        let entries = &mut next.map.entries;
        // The range given, and from which target to which.
        let (lo, hi, source, given) = match change {
            Change::Split {
                lo,
                at,
                target,
                meta,
                ..
            } => {
                target_meta(target, meta)?;
                if entries.len() >= MAX_ENTRIES {
                    return Err(invalid());
                }
                let i = entries
                    .iter()
                    .position(|e| e.lo == *lo)
                    .ok_or_else(invalid)?;
                if at <= lo || entries[i].hi.is_some_and(|hi| *at >= hi) {
                    return Err(invalid());
                }
                let hi = entries[i].hi;
                let source = entries[i].target.clone();
                entries[i].hi = Some(*at);
                entries[i].version = version;
                entries.insert(
                    i + 1,
                    Entry {
                        lo: *at,
                        hi,
                        target: target.clone(),
                        meta: meta.clone(),
                        version,
                    },
                );
                (*at, hi, source, target.clone())
            }
            Change::Merge { lo, keep, .. } => {
                let i = entries
                    .iter()
                    .position(|e| e.lo == *lo)
                    .filter(|i| *i > 0)
                    .ok_or_else(invalid)?;
                let right = entries.remove(i);
                let left = &mut entries[i - 1];
                left.hi = right.hi;
                left.version = version;
                match keep {
                    Keep::Left => (right.lo, right.hi, right.target, left.target.clone()),
                    Keep::Right => {
                        left.meta = right.meta;
                        let source = std::mem::replace(&mut left.target, right.target.clone());
                        (left.lo, Some(right.lo), source, right.target)
                    }
                }
            }
        };
        next.map.version = version;
        next.last_op = Some(op.into());
        next.noted = Some(op.into());
        next.open = Some(Open {
            op: op.into(),
            lo,
            hi,
            source,
            target: given,
        });
        next.last_result = Some(encode_map(&next.map));
        Ok(next)
    }
}
#[cfg(any(feature = "actor", test))]
fn encode_entry(w: &mut Writer, e: &Entry) {
    w.u64(e.lo)
        .u64(u64::from(e.hi.is_some()))
        .u64(e.hi.unwrap_or(0))
        .bytes(e.target.as_bytes())
        .u64(e.version)
        .bytes(&e.meta);
}
pub(crate) fn decode_entry(r: &mut Reader<'_>) -> Option<Entry> {
    let lo = r.u64()?;
    let has_hi = r.u64()?;
    let hi = r.u64()?;
    let hi = match (has_hi, hi) {
        (0, 0) => None,
        (1, v) if v > lo => Some(v),
        _ => return None,
    };
    let target = String::from_utf8(r.bytes()?.to_vec()).ok()?;
    let version = r.u64()?;
    let meta = r.bytes()?.to_vec();
    target_meta(&target, &meta).ok()?;
    Some(Entry {
        lo,
        hi,
        target,
        version,
        meta,
    })
}
#[cfg(any(feature = "actor", test))]
fn encode_map(map: &Map) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(map.version).u64(map.entries.len() as u64);
    for e in &map.entries {
        encode_entry(&mut w, e);
    }
    w.finish()
}
fn decode_map(body: &[u8]) -> Option<Map> {
    let mut r = Reader::new(body);
    let map = read_map(&mut r)?;
    r.is_empty().then_some(map)
}
fn read_map(r: &mut Reader<'_>) -> Option<Map> {
    let version = r.u64()?;
    let count = r.u64()?;
    if count == 0 || count > MAX_ENTRIES as u64 || version == 0 || version > i64::MAX as u64 {
        return None;
    }
    let mut entries = Vec::new();
    for _ in 0..count {
        entries.push(decode_entry(r)?);
    }
    if entries[0].lo != 0
        || entries.last()?.hi.is_some()
        || entries
            .iter()
            .any(|e| e.version == 0 || e.version > version)
        || entries.windows(2).any(|p| p[0].hi != Some(p[1].lo))
    {
        return None;
    }
    Some(Map { version, entries })
}
/// `lo`, `hi` (0: the last point), the source and the target.
fn encode_open(w: &mut Writer, o: &Open) {
    w.u64(o.lo)
        .u64(o.hi.unwrap_or(0))
        .bytes(o.source.as_bytes())
        .bytes(o.target.as_bytes());
}
fn decode_open(op: String, r: &mut Reader<'_>) -> Option<Open> {
    let lo = r.u64()?;
    let hi = Some(r.u64()?).filter(|hi| *hi != 0);
    let source = String::from_utf8(r.bytes()?.to_vec()).ok()?;
    let target = String::from_utf8(r.bytes()?.to_vec()).ok()?;
    target_meta(&source, &[]).ok()?;
    target_meta(&target, &[]).ok()?;
    (!op.is_empty() && op.len() <= 1024 && hi.is_none_or(|hi| lo < hi)).then_some(Open {
        op,
        lo,
        hi,
        source,
        target,
    })
}
/// The body of `note`: the op id, then nothing if it has ended.
fn encode_note(op: &str, open: Option<&Open>) -> Vec<u8> {
    let mut w = Writer::default();
    w.bytes(op.as_bytes());
    if let Some(open) = open {
        encode_open(&mut w, open);
    }
    w.finish()
}
fn encode_fence(op: &str, expect: u64) -> Vec<u8> {
    let mut w = Writer::default();
    w.bytes(op.as_bytes()).u64(expect);
    w.finish()
}
#[cfg(any(feature = "actor", test))]
fn decode_fence(body: &[u8]) -> Result<(String, u64), Error> {
    let mut r = Reader::new(body);
    let op = r.bytes().and_then(|b| std::str::from_utf8(b).ok());
    let op = op
        .filter(|op| !op.is_empty())
        .ok_or_else(invalid)?
        .to_owned();
    let expect = r.u64().filter(|_| r.is_empty()).ok_or_else(invalid)?;
    Ok((op, expect))
}
#[cfg(any(feature = "actor", test))]
fn decode_note(body: &[u8]) -> Result<(String, Option<Open>), Error> {
    let mut r = Reader::new(body);
    let op = text(&mut r)?;
    let open = if r.is_empty() {
        None
    } else {
        Some(decode_open(op.clone(), &mut r).ok_or_else(invalid)?)
    };
    if op.is_empty() || !r.is_empty() {
        return Err(invalid());
    }
    Ok((op, open))
}
/// The map as `entries` answers it; then 1, no change runs; 2, the op id of the
/// one that does and what it gave; or 3 and an op id: not known; then the
/// directory's incarnation, empty if its node does not say.
#[cfg(any(feature = "actor", test))]
fn encode_named(n: &Named) -> Vec<u8> {
    let mut w = Writer(encode_map(&n.map));
    match &n.note {
        Note::Ended => {
            w.u64(1);
        }
        Note::Open(open) => {
            w.u64(2).bytes(open.op.as_bytes());
            encode_open(&mut w, open);
        }
        Note::Unknown { op } => {
            w.u64(3).bytes(op.as_bytes());
        }
    }
    w.bytes(n.incarnation.as_deref().unwrap_or_default().as_bytes());
    w.finish()
}
fn decode_named(body: &[u8]) -> Option<Named> {
    let text = |r: &mut Reader<'_>| String::from_utf8(r.bytes()?.to_vec()).ok();
    let mut r = Reader::new(body);
    let map = read_map(&mut r)?;
    let note = match r.u64()? {
        1 => Note::Ended,
        2 => {
            let op = text(&mut r)?;
            Note::Open(decode_open(op, &mut r)?)
        }
        3 => Note::Unknown { op: text(&mut r)? },
        _ => return None,
    };
    let incarnation = Some(text(&mut r)?).filter(|i| !i.is_empty());
    r.is_empty().then_some(Named {
        map,
        note,
        incarnation,
    })
}
fn encode_change(c: &Change) -> (&'static str, Vec<u8>) {
    let mut w = Writer::default();
    let operation = match c {
        Change::Split {
            lo,
            at,
            target,
            meta,
            expect,
            op,
        } => {
            w.u64(*lo)
                .u64(*at)
                .bytes(target.as_bytes())
                .bytes(meta)
                .u64(*expect)
                .bytes(op.as_bytes());
            "split"
        }
        Change::Merge {
            lo,
            keep,
            expect,
            op,
        } => {
            w.u64(*lo)
                .u64(u64::from(*keep == Keep::Right))
                .u64(*expect)
                .bytes(op.as_bytes());
            "merge"
        }
    };
    (operation, w.finish())
}
#[cfg(any(feature = "actor", test))]
fn text(r: &mut Reader<'_>) -> Result<String, Error> {
    String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())
}
fn number(r: &mut Reader<'_>) -> Result<u64, Error> {
    r.u64().ok_or_else(invalid)
}
#[cfg(any(feature = "actor", test))]
fn decode_change(operation: &str, r: &mut Reader<'_>) -> Result<Change, Error> {
    let lo = number(r)?;
    Ok(if operation == "split" {
        Change::Split {
            lo,
            at: number(r)?,
            target: text(r)?,
            meta: r.bytes().ok_or_else(invalid)?.to_vec(),
            expect: number(r)?,
            op: text(r)?,
        }
    } else {
        let keep = match number(r)? {
            0 => Keep::Left,
            1 => Keep::Right,
            _ => return Err(invalid()),
        };
        Change::Merge {
            lo,
            keep,
            expect: number(r)?,
            op: text(r)?,
        }
    })
}
/// Reaches a directory actor by `class/name`; no lookup caching.
#[derive(Debug, Clone)]
pub struct Client {
    address: String,
}
/// A directory's answer: its body, or its refusal.
pub(crate) fn answered(r: crate::actors::Response) -> Result<Vec<u8>, Error> {
    let said = || match String::from_utf8_lossy(&r.body).trim() {
        "" => REFUSED.to_owned(),
        text => text.to_owned(),
    };
    match r.status {
        200 => Ok(r.body),
        400 => Err(Error::Invalid(said())),
        403 => Err(Error::Forbidden(said())),
        404 => Err(Error::NotFound(said())),
        409 => Err(Error::Conflict(
            Reader::new(&r.body).u64().ok_or_else(invalid)?,
        )),
        _ => Err(Error::Call(format!(
            "directory answered {}: {}",
            r.status,
            String::from_utf8_lossy(&r.body)
        ))),
    }
}
impl Client {
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
        }
    }
    fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, Error> {
        let r = wire::call_known(&self.address, "POST", format!("{PREFIX}{op}"), vec![], body)
            .map_err(Error::Call)?;
        answered(r)
    }
    /// Creates the map durably, or returns its current map if already owned.
    pub fn create(&self, target: &str, meta: &[u8]) -> Result<Map, Error> {
        target_meta(target, meta)?;
        let mut w = Writer::default();
        w.bytes(target.as_bytes()).bytes(meta);
        decode_map(&self.call("create", w.finish())?).ok_or_else(invalid)
    }
    pub fn entries(&self) -> Result<Map, Error> {
        decode_map(&self.call("entries", vec![])?).ok_or_else(invalid)
    }
    /// Returns the range and the map version from one event.
    pub fn lookup(&self, point: u64) -> Result<(Entry, u64), Error> {
        let mut w = Writer::default();
        w.u64(point);
        let body = self.call("lookup", w.finish())?;
        let mut r = Reader::new(&body);
        let version = number(&mut r)?;
        let entry = decode_entry(&mut r).ok_or_else(invalid)?;
        if !r.is_empty() {
            return Err(invalid());
        }
        Ok((entry, version))
    }
    /// Splits or merges in one durable transaction. Retry unknown outcomes
    /// with the same op id before issuing any subsequent change.
    pub fn change(&self, change: &Change) -> Result<Map, Error> {
        let (op, body) = encode_change(change);
        decode_map(&self.call(op, body)?).ok_or_else(invalid)
    }
    /// The map, what is noted of its last change, and the incarnation that the
    /// directory runs as. The owner's to ask. A directory built with an SDK
    /// before 0.19 answers [`Error::NotFound`], as one without a map does.
    pub fn named(&self) -> Result<Named, Error> {
        decode_named(&self.call("named", vec![])?).ok_or_else(invalid)
    }
    /// Notes of the last change, if it is `op`, that it runs as `open` says, or
    /// (`None`) that it has ended: for a change that code without the note
    /// made. The owner's to say; repeated, or for another change, nothing.
    pub fn note(&self, op: &str, open: Option<&Open>) -> Result<(), Error> {
        self.call("note", encode_note(op, open))?;
        Ok(())
    }
    /// Takes the note of `op` out: that change has ended. The owner's to say;
    /// repeated, or for another change, nothing. The map's version stays.
    pub fn settle(&self, op: &str) -> Result<(), Error> {
        self.call("settle", encode_note(op, None))?;
        Ok(())
    }
    /// Shuts out a change that its owner ends without knowing whether it was made:
    /// `op`, asked at the map's version `expect`. Answers whether it was made
    /// before, and the map's version now. If not, it never is, however late it
    /// comes: the version has moved on, and nothing else has.
    ///
    /// # Errors
    /// [`Error::NotFound`]: no map, or an SDK before 0.19 in the directory.
    pub fn fence(&self, op: &str, expect: u64) -> Result<(bool, u64), Error> {
        let answer = self.call("fence", encode_fence(op, expect))?;
        let mut r = Reader::new(&answer);
        match (r.u64(), r.u64(), r.is_empty()) {
            (Some(made @ (0 | 1)), Some(version), true) => Ok((made == 1, version)),
            _ => Err(invalid()),
        }
    }
    /// The owner hands the map to `owner`; repeated, it changes nothing.
    pub fn transfer(&self, owner: &str) -> Result<(), Error> {
        let mut w = Writer::default();
        w.bytes(owner.as_bytes());
        self.call("transfer", w.finish())?;
        Ok(())
    }
    pub fn delete(&self, expect: u64) -> Result<(), Error> {
        let mut w = Writer::default();
        w.u64(expect);
        self.call("delete", w.finish())?;
        Ok(())
    }
}
/// Ready-made directory class: `wasmkeep_sdk::export!(Directory)`.
#[cfg(feature = "actor")]
#[derive(Debug)]
pub struct Directory;
#[cfg(feature = "actor")]
impl crate::Actor for Directory {
    fn on_init() -> Result<(), String> {
        handler::init().map_err(|e| e.to_string())
    }
}
#[cfg(feature = "actor")]
impl crate::http::Guest for Directory {
    fn handle(request: crate::http::IncomingRequest, out: crate::http::ResponseOutparam) {
        handler::handle(request, out);
    }
}
/// Handler functions for an application's own directory class.
#[cfg(feature = "actor")]
pub mod handler {
    use super::*;
    /// The two tables, in the form `wasmkeep_schema` names.
    pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
        name: "directory",
        version: 1,
        tables: &[
            crate::schema::Table {
                name: "wasmkeep_directory_map",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_directory_map (id INTEGER PRIMARY KEY CHECK(id=1), owner TEXT NOT NULL, version INTEGER NOT NULL, last_op TEXT, last_result BLOB)",
                columns: &[
                    ("id", "INTEGER"),
                    ("owner", "TEXT"),
                    ("version", "INTEGER"),
                    ("last_op", "TEXT"),
                    ("last_result", "BLOB"),
                ],
            },
            crate::schema::Table {
                name: "wasmkeep_directory_entries",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_directory_entries (lo BLOB PRIMARY KEY CHECK(length(lo)=8), target TEXT NOT NULL, version INTEGER NOT NULL, meta BLOB NOT NULL)",
                columns: &[
                    ("lo", "BLOB"),
                    ("target", "TEXT"),
                    ("version", "INTEGER"),
                    ("meta", "BLOB"),
                ],
            },
        ],
    };
    /// The note of the last change (ADR 0058), apart from the map's own form:
    /// an SDK before 0.19 opens a map that has it, and leaves it as it is.
    pub(crate) const NOTE_PATTERN: crate::schema::Pattern = crate::schema::Pattern {
        name: "directory.note",
        version: 1,
        tables: &[crate::schema::Table {
            name: "wasmkeep_directory_note",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_directory_note (id INTEGER PRIMARY KEY CHECK(id=1), noted TEXT NOT NULL, op TEXT, lo BLOB, hi BLOB, source TEXT, target TEXT)",
            columns: &[
                ("id", "INTEGER"),
                ("noted", "TEXT"),
                ("op", "TEXT"),
                ("lo", "BLOB"),
                ("hi", "BLOB"),
                ("source", "TEXT"),
                ("target", "TEXT"),
            ],
        }],
    };
    /// Initializes the tables. There is no map until an inside caller
    /// creates it. Fails when they are in a form this SDK does not read
    /// (`wasmkeep_schema`).
    pub fn init() -> Result<(), Error> {
        for pattern in [&PATTERN, &NOTE_PATTERN] {
            crate::schema::ensure(&mut crate::schema::Host, pattern).map_err(Error::Storage)?;
            for t in pattern.tables {
                storage::exec(t.ddl, &[])?;
            }
        }
        Ok(())
    }
    /// The change that runs, and the last one noted.
    fn load_note() -> Result<(Option<Open>, Option<String>), Error> {
        let rows = storage::query(
            "SELECT noted, op, lo, hi, source, target FROM wasmkeep_directory_note WHERE id=1",
            &[],
        )?;
        let corrupt = || Error::Storage("invalid directory note".into());
        let text = |column: &str| {
            rows.get(0, column)
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        let point = |column: &str| {
            rows.get(0, column)
                .and_then(Value::as_bytes)
                .map(|b| b.try_into().map(u64::from_be_bytes).map_err(|_| corrupt()))
                .transpose()
        };
        if rows.is_empty() {
            return Ok((None, None));
        }
        let open = match text("op") {
            None => None,
            Some(op) => Some(Open {
                op,
                lo: point("lo")?.ok_or_else(corrupt)?,
                hi: point("hi")?,
                source: text("source").ok_or_else(corrupt)?,
                target: text("target").ok_or_else(corrupt)?,
            }),
        };
        Ok((open, Some(text("noted").ok_or_else(corrupt)?)))
    }
    fn save_note(before: Option<&State>, after: &State) -> Result<(), Error> {
        let Some(noted) = &after.noted else {
            return Ok(());
        };
        if before.is_some_and(|b| b.noted == after.noted && b.open == after.open) {
            return Ok(());
        }
        let open = after.open.as_ref();
        storage::exec(
            "INSERT OR REPLACE INTO wasmkeep_directory_note (id,noted,op,lo,hi,source,target) VALUES (1,?1,?2,?3,?4,?5,?6)",
            &params![
                noted.clone(),
                open.map(|o| o.op.clone()),
                open.map(|o| o.lo.to_be_bytes().to_vec()),
                open.and_then(|o| o.hi).map(|hi| hi.to_be_bytes().to_vec()),
                open.map(|o| o.source.clone()),
                open.map(|o| o.target.clone())
            ],
        )?;
        Ok(())
    }
    fn load() -> Result<State, Error> {
        let rows = storage::query(
            "SELECT owner, version, last_op, last_result FROM wasmkeep_directory_map WHERE id=1",
            &[],
        )?;
        if rows.is_empty() {
            return Err(not_found());
        }
        let corrupt = || Error::Storage("invalid directory state".into());
        let owner = rows
            .get(0, "owner")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?
            .to_owned();
        let version = rows
            .get(0, "version")
            .and_then(Value::as_i64)
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(corrupt)?;
        let last_op = rows
            .get(0, "last_op")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let last_result = rows
            .get(0, "last_result")
            .and_then(Value::as_bytes)
            .map(<[u8]>::to_vec);
        let rows = storage::query(
            "SELECT lo,target,version,meta FROM wasmkeep_directory_entries ORDER BY lo",
            &[],
        )?;
        let mut entries = Vec::new();
        for i in 0..rows.len() {
            let lo = u64::from_be_bytes(
                rows.get(i, "lo")
                    .and_then(Value::as_bytes)
                    .ok_or_else(corrupt)?
                    .try_into()
                    .map_err(|_| corrupt())?,
            );
            entries.push(Entry {
                lo,
                hi: None,
                target: rows
                    .get(i, "target")
                    .and_then(Value::as_str)
                    .ok_or_else(corrupt)?
                    .into(),
                version: rows
                    .get(i, "version")
                    .and_then(Value::as_i64)
                    .and_then(|v| u64::try_from(v).ok())
                    .ok_or_else(corrupt)?,
                meta: rows
                    .get(i, "meta")
                    .and_then(Value::as_bytes)
                    .ok_or_else(corrupt)?
                    .into(),
            });
        }
        for i in 1..entries.len() {
            entries[i - 1].hi = Some(entries[i].lo);
        }
        let (open, noted) = load_note()?;
        Ok(State {
            owner,
            map: Map { version, entries },
            last_op,
            last_result,
            open,
            noted,
        })
    }
    // Persist only changed boundaries, not the whole map. All checks and
    // writes are inside the same transaction and actor event.
    fn save(before: Option<&State>, after: &State) -> Result<(), Error> {
        if let Some(before) = before {
            for e in &before.map.entries {
                if after
                    .map
                    .entries
                    .binary_search_by_key(&e.lo, |n| n.lo)
                    .is_err()
                {
                    storage::exec(
                        "DELETE FROM wasmkeep_directory_entries WHERE lo=?1",
                        &params![e.lo.to_be_bytes().to_vec()],
                    )?;
                }
            }
        }
        for e in &after.map.entries {
            if before.is_some_and(|b| {
                b.map
                    .entries
                    .binary_search_by_key(&e.lo, |old| old.lo)
                    .is_ok_and(|i| b.map.entries[i].version == e.version)
            }) {
                continue;
            }
            storage::exec(
                "INSERT INTO wasmkeep_directory_entries (lo,target,version,meta) VALUES (?1,?2,?3,?4) ON CONFLICT(lo) DO UPDATE SET target=excluded.target,version=excluded.version,meta=excluded.meta",
                &params![
                    e.lo.to_be_bytes().to_vec(),
                    e.target.clone(),
                    i64::try_from(e.version).map_err(|_| invalid())?,
                    e.meta.clone()
                ],
            )?;
        }
        storage::exec(
            "INSERT INTO wasmkeep_directory_map (id,owner,version,last_op,last_result) VALUES (1,?1,?2,?3,?4) ON CONFLICT(id) DO UPDATE SET version=excluded.version,last_op=excluded.last_op,last_result=excluded.last_result",
            &params![
                after.owner.clone(),
                i64::try_from(after.map.version).map_err(|_| invalid())?,
                after.last_op.clone(),
                after.last_result.clone()
            ],
        )?;
        save_note(before, after)
    }
    fn transaction(f: impl FnOnce() -> Result<Vec<u8>, Error>) -> Result<Vec<u8>, Error> {
        storage::exec("BEGIN", &[])?;
        let result = f().and_then(|body| {
            storage::exec_durable("COMMIT", &[])?;
            Ok(body)
        });
        if result.is_err() {
            let _ = storage::exec("ROLLBACK", &[]);
        }
        result
    }
    fn serve(caller: &str, operation: &str, body: &[u8]) -> Result<Vec<u8>, Error> {
        let mut r = Reader::new(body);
        match operation {
            "create" => {
                let target = text(&mut r)?;
                let meta = r.bytes().ok_or_else(invalid)?;
                if !r.is_empty() {
                    return Err(invalid());
                }
                transaction(|| match load() {
                    Ok(current) if current.owner == caller => Ok(encode_map(&current.map)),
                    Ok(current) => Err(Error::Conflict(current.map.version)),
                    Err(Error::NotFound(_)) => {
                        let next = State::create(caller, &target, meta)?;
                        save(None, &next)?;
                        Ok(encode_map(&next.map))
                    }
                    Err(e) => Err(e),
                })
            }
            "split" | "merge" => {
                let change = decode_change(operation, &mut r)?;
                if !r.is_empty() {
                    return Err(invalid());
                }
                transaction(|| {
                    let before = load()?;
                    let after = before.change(caller, &change)?;
                    if after != before {
                        save(Some(&before), &after)?;
                    }
                    after.last_result.ok_or_else(invalid)
                })
            }
            "transfer" => {
                // The owner names its successor (ADR 0040, section 13); the
                // map's version is unchanged. Repeated: already done.
                let owner = text(&mut r)?;
                if !r.is_empty() {
                    return Err(invalid());
                }
                transaction(|| {
                    let state = load()?;
                    if state.owner != owner {
                        if state.owner != caller {
                            return Err(forbidden());
                        }
                        storage::exec(
                            "UPDATE wasmkeep_directory_map SET owner=?1 WHERE id=1",
                            &params![owner.clone()],
                        )?;
                    }
                    Ok(vec![])
                })
            }
            "entries" => {
                if !r.is_empty() {
                    return Err(invalid());
                }
                Ok(encode_map(&load()?.map))
            }
            "lookup" => {
                let point = number(&mut r)?;
                if !r.is_empty() {
                    return Err(invalid());
                }
                let state = load()?;
                let e = state.map.lookup(point).ok_or_else(invalid)?;
                let mut w = Writer::default();
                w.u64(state.map.version);
                encode_entry(&mut w, e);
                Ok(w.finish())
            }
            "named" => {
                if !r.is_empty() {
                    return Err(invalid());
                }
                let state = load()?;
                let note = state.note(caller)?;
                // Shards serve on this answer: nothing in it that the bucket
                // does not hold yet, and that this actor could come back
                // without.
                storage::flush()?;
                Ok(encode_named(&Named {
                    map: state.map,
                    note,
                    incarnation: crate::env::get("WASMKEEP_HOST_INCARNATION"),
                }))
            }
            // Committed durably though nothing changes: an earlier try may have
            // changed it and not reached the bucket.
            "note" | "settle" => {
                let (op, open) = decode_note(body)?;
                if operation == "settle" && open.is_some() {
                    return Err(invalid());
                }
                transaction(|| {
                    let before = load()?;
                    let after = if operation == "note" {
                        before.noting(caller, &op, open.as_ref())?
                    } else {
                        before.settled(caller, &op)?
                    };
                    save_note(Some(&before), &after)?;
                    Ok(vec![])
                })
            }
            "fence" => {
                let (op, expect) = decode_fence(body)?;
                transaction(|| {
                    let before = load()?;
                    let (after, made) = before.fenced(caller, &op, expect)?;
                    save(Some(&before), &after)?;
                    let mut w = Writer::default();
                    w.u64(u64::from(made)).u64(after.map.version);
                    Ok(w.finish())
                })
            }
            "delete" => {
                let expect = number(&mut r)?;
                if !r.is_empty() {
                    return Err(invalid());
                }
                let state = load()?;
                if state.owner != caller {
                    return Err(forbidden());
                }
                if expect != state.map.version {
                    return Err(Error::Conflict(state.map.version));
                }
                storage::delete_self_durable()?;
                Ok(vec![])
            }
            _ => Err(not_found()),
        }
    }
    /// Serves the v1 binary protocol. The trusted host caller header is
    /// required even for reads; never add outward calls to this handler.
    pub fn handle(request: crate::http::IncomingRequest, out: crate::http::ResponseOutparam) {
        let result = (|| {
            let caller = wire::caller(&request)
                .filter(|c| !c.is_empty())
                .ok_or_else(forbidden)?;
            if !matches!(request.method(), crate::http::Method::Post) {
                return Err(invalid());
            }
            let path = request.path_with_query().unwrap_or_default();
            let operation = path.strip_prefix(PREFIX).ok_or_else(not_found)?;
            let body = crate::http::read_body(&request, MAX_BODY).ok_or_else(invalid)?;
            serve(&caller, operation, &body)
        })();
        let (status, body) = match result {
            Ok(b) => (200, b),
            Err(Error::Conflict(v)) => {
                let mut w = Writer::default();
                w.u64(v);
                (409, w.finish())
            }
            Err(e) => {
                let status = match e {
                    Error::Forbidden(_) => 403,
                    Error::NotFound(_) => 404,
                    Error::Invalid(_) => 400,
                    _ => 500,
                };
                (status, e.said().as_bytes().to_vec())
            }
        };
        crate::http::respond(out, status, "application/octet-stream", &body);
    }
}
#[cfg(test)]
#[path = "directory/tests.rs"]
mod tests;
