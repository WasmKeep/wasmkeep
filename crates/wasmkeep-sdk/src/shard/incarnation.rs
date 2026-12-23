//! Whose copy a target holds (ADR 0049, amendment of 2026-12-22): the
//! incarnation of the source that began it, the latest one heard, and what
//! follows for each call. Pure, specified by `incarnation-vectors.txt`.
use super::*;

/// An actor's incarnation, as the host says it in
/// `x-wasmkeep-caller-incarnation`: `<scope>.<n>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incarnation {
    pub scope: String,
    pub n: u64,
}
impl Incarnation {
    /// `None` for a text that is not one (never read as another).
    pub fn parse(s: &str) -> Option<Self> {
        let (scope, digits) = s.split_once('.')?;
        let hex = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
        let n = digits.parse::<u64>().ok()?;
        (scope.len() == 16 && scope.bytes().all(hex) && n.to_string() == digits).then(|| Self {
            scope: scope.to_owned(),
            n,
        })
    }
}
impl std::fmt::Display for Incarnation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.scope, self.n)
    }
}

/// What the host said of the two actors of a call. A missing one is not
/// known, never the first: it sets, raises and fails nothing.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct Incarnations {
    pub caller: Option<Incarnation>,
}
impl Incarnations {
    /// From the value of `x-wasmkeep-caller-incarnation`, if the request
    /// had one.
    pub fn of_caller(value: Option<&str>) -> Self {
        Self {
            caller: value.and_then(Incarnation::parse),
        }
    }
}

/// How a caller's incarnation stands to the latest heard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heard {
    /// Refused: the caller was restored since it sent this.
    Stale,
    /// Nothing to record: the same, or not known.
    Same,
    /// Recorded: the first heard, or a newer one.
    Raised,
}

/// What a target keeps of its copy's source, in its change row's `request`
/// (which only a source uses otherwise).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CopyMark {
    /// The incarnation the copy belongs to.
    pub began: Option<Incarnation>,
    /// The latest one heard.
    pub heard: Option<Incarnation>,
    /// Another incarnation than `began` was heard. Recorded, not worked out
    /// from the two: scopes have no order, so a late call of the first one
    /// can bring `heard` back to it.
    pub kept: bool,
    /// A cleanup deleted rows of the copy and has not ended.
    pub emptying: bool,
    /// Drawn each time another incarnation is heard while the copy is kept
    /// (empty: not kept): what a source must bring back to empty it.
    pub token: Vec<u8>,
}
/// The value's tag: a target before 0.18 left the column empty.
const TAG: &[u8] = b"wk-copy:";
/// The version after the tag. A later one that this version cannot read
/// safely takes another number; fields it can ignore go after the token.
const VERSION: u64 = 1;
const KEPT: u64 = 1;
const EMPTYING: u64 = 2;
impl CopyMark {
    /// Hears a call from `caller`; `token` draws the next token.
    pub fn hear(
        &mut self,
        caller: Option<&Incarnation>,
        token: impl FnOnce() -> [u8; 16],
    ) -> Heard {
        let Some(caller) = caller else {
            return Heard::Same;
        };
        match &self.heard {
            None => self.began = Some(caller.clone()),
            Some(h) if h == caller => return Heard::Same,
            // Two scopes have no order: taken as newer, which at worst
            // keeps a copy.
            Some(h) if h.scope == caller.scope && caller.n < h.n => return Heard::Stale,
            Some(_) => self.kept = true,
        }
        if self.kept {
            self.token = token().to_vec();
        }
        self.heard = Some(caller.clone());
        Heard::Raised
    }
    /// The copy was emptied: what comes next belongs to the source last
    /// heard.
    pub fn emptied(&mut self) {
        *self = Self {
            began: self.heard.clone(),
            heard: self.heard.take(),
            ..Self::default()
        };
    }
    /// The bytes stored: none at all when there is nothing to say, as a
    /// target before 0.18 leaves them.
    pub fn encode(&self) -> Vec<u8> {
        if *self == Self::default() {
            return Vec::new();
        }
        let text = |i: &Option<Incarnation>| i.as_ref().map_or(String::new(), ToString::to_string);
        let mut w = Writer::default();
        w.u64(VERSION)
            .u64(u64::from(self.kept) * KEPT + u64::from(self.emptying) * EMPTYING)
            .bytes(text(&self.began).as_bytes())
            .bytes(text(&self.heard).as_bytes())
            .bytes(&self.token);
        [TAG, &w.finish()].concat()
    }
    /// A value with no tag says nothing. One with the tag that does not
    /// read, or of another version, is an error: taken as nothing, the copy
    /// could be deleted. Bytes after the token are a later field's.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let Some(rest) = bytes.strip_prefix(TAG) else {
            return Ok(Self::default());
        };
        let mut r = Reader::new(rest);
        if r.u64() != Some(VERSION) {
            return Err(invalid());
        }
        let flags = r.u64().ok_or_else(invalid)?;
        let mut one = || match r.bytes().and_then(|b| std::str::from_utf8(b).ok()) {
            Some("") => Ok(None),
            Some(s) => Incarnation::parse(s).map(Some).ok_or_else(invalid),
            None => Err(invalid()),
        };
        let (began, heard) = (one()?, one()?);
        let token = r.bytes().ok_or_else(invalid)?.to_vec();
        let kept = flags & KEPT != 0;
        // A kept copy with no token would be emptied by any `reset`.
        if kept && token.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            began,
            heard,
            token,
            kept,
            emptying: flags & EMPTYING != 0,
        })
    }
}

/// The refusals of a target, as sent (a line feed follows). A source reads
/// the first word of `kept`, and the token of the one to a `reset`.
pub(crate) const STALE: &str = "stale: an older incarnation of the source";
pub(crate) const KEPT_COPY: &str = "kept: the copy is of another incarnation of its source";
pub(crate) const EMPTYING_COPY: &str = "emptying: a cleanup of this copy has begun";
/// A `503`: retried, and carried out once the target is not held.
pub(crate) const HELD: &str =
    "held: a held shard deletes nothing for a source whose call does not say it is held too";
/// The refusal of a `reset` of a kept copy: `kept <32 hex digits>: ...`.
pub(crate) fn kept_with(token: &[u8]) -> String {
    format!("kept {}{}", wire::hex(token), &KEPT_COPY[4..])
}
/// The token in such a refusal.
pub(crate) fn kept_token(body: &[u8]) -> Option<Vec<u8>> {
    let (hex, rest) = body.strip_prefix(b"kept ")?.split_at_checked(32)?;
    if !rest.starts_with(b":") {
        return None;
    }
    wire::unhex(std::str::from_utf8(hex).ok()?)
}
/// Whether a `409`'s body says that the target keeps its copy.
pub(crate) fn is_kept(body: &[u8]) -> bool {
    body.starts_with(b"kept:") || kept_token(body).is_some()
}

/// The body of a `reset`: the `op`, the source's new round, then only when
/// there is something to say (a target before 0.18 ignores them) the token
/// of the target's last refusal (empty: none) and 1 if the source is held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reset {
    pub op: u64,
    pub round: u64,
    pub token: Vec<u8>,
    pub held: bool,
}
impl Reset {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.op).u64(self.round);
        if self.held || !self.token.is_empty() {
            w.bytes(&self.token);
        }
        if self.held {
            w.u64(1);
        }
        w.finish()
    }
    /// A source before 0.17 sends no round (0), one before 0.18 neither
    /// token nor mark.
    pub(crate) fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        Ok(Self {
            op: r.u64().ok_or_else(invalid)?,
            round: r.u64().unwrap_or(0),
            token: r.bytes().unwrap_or_default().to_vec(),
            held: r.u64() == Some(1),
        })
    }
}
/// The body of a `drop`: the `op`, and 1 after it if the source is held.
pub(crate) fn encode_drop(op: u64, held: bool) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(op);
    if held {
        w.u64(1);
    }
    w.finish()
}
pub(crate) fn decode_drop(body: &[u8]) -> Result<(u64, bool), Error> {
    let mut r = Reader::new(body);
    Ok((r.u64().ok_or_else(invalid)?, r.u64() == Some(1)))
}
