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
    /// The called actor's own.
    pub callee: Option<Incarnation>,
}
impl Incarnations {
    /// From the value of `x-wasmkeep-caller-incarnation`, if the request
    /// had one.
    pub fn of_caller(value: Option<&str>) -> Self {
        Self {
            caller: value.and_then(Incarnation::parse),
            callee: None,
        }
    }
    /// And that of `x-wasmkeep-incarnation`, the called actor's own: a
    /// shard that was itself put back by a restore knows it by this one.
    #[must_use]
    pub fn and_callee(mut self, value: Option<&str>) -> Self {
        self.callee = value.and_then(Incarnation::parse);
        self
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
    /// What a source must bring back to empty the copy: drawn when the
    /// copy begins, each time it is emptied, each time another incarnation
    /// is heard while it is kept, and each time this shard finds itself put
    /// back. So a `reset` from before any of these names another.
    pub token: Vec<u8>,
    /// This shard's own incarnation when it last looked.
    pub own: Option<Incarnation>,
    /// This shard was put back since the copy began: the source may have
    /// gone on from a later copy, so this one takes no page.
    pub put_back: bool,
}
/// The value's tag: a target before 0.18 left the column empty.
const TAG: &[u8] = b"wk-copy:";
/// The version after the tag. A later one that this version cannot read
/// safely takes another number; fields it can ignore go after the token.
const VERSION: u64 = 1;
const KEPT: u64 = 1;
const EMPTYING: u64 = 2;
const PUT_BACK: u64 = 4;
impl CopyMark {
    /// Compares this shard's incarnation, as the host says it now, with the
    /// one the copy was last touched in. Whether that is to be recorded,
    /// before any answer. One that is not known changes nothing; a copy
    /// that names none (a shard before 0.18 began it) is taken as put back,
    /// which at worst costs one more copy.
    pub fn look(&mut self, callee: Option<&Incarnation>, token: impl FnOnce() -> [u8; 16]) -> bool {
        let Some(callee) = callee.filter(|c| self.own.as_ref() != Some(c)) else {
            return false;
        };
        self.own = Some(callee.clone());
        self.put_back = true;
        self.token = token().to_vec();
        true
    }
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
    pub fn emptied(&mut self, token: [u8; 16]) {
        *self = Self {
            began: self.heard.clone(),
            heard: self.heard.take(),
            token: token.to_vec(),
            own: self.own.take(),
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
            .u64(
                u64::from(self.kept) * KEPT
                    + u64::from(self.emptying) * EMPTYING
                    + u64::from(self.put_back) * PUT_BACK,
            )
            .bytes(text(&self.began).as_bytes())
            .bytes(text(&self.heard).as_bytes())
            .bytes(&self.token);
        if self.own.is_some() {
            w.bytes(text(&self.own).as_bytes());
        }
        [TAG, &w.finish()].concat()
    }
    /// A value with no tag says nothing. One with the tag that does not
    /// read, or of another version, is an error: taken as nothing, the copy
    /// could be deleted. What follows the token and does not read as this
    /// shard's incarnation is one that is not known.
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
        let own = r.bytes().and_then(|b| std::str::from_utf8(b).ok());
        Ok(Self {
            own: own.and_then(Incarnation::parse),
            put_back: flags & PUT_BACK != 0,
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

/// The refusal of a `reset` that names another copy than this one, though it
/// is not kept: `token <32 hex digits>: ...`. Its source says it again.
pub(crate) fn token_with(token: &[u8]) -> String {
    format!("token {}: say it again with this one", wire::hex(token))
}
/// The token in either refusal of a `reset`.
pub(crate) fn asked_token(body: &[u8]) -> Option<Vec<u8>> {
    kept_token(body).or_else(|| {
        let (hex, rest) = body.strip_prefix(b"token ")?.split_at_checked(32)?;
        let hex = std::str::from_utf8(hex).ok()?;
        rest.starts_with(b":").then(|| wire::unhex(hex))?
    })
}

/// The body of a `reset`: the `op`, the source's new round, then the token
/// of the target's last refusal (empty: none; a target before 0.18 ignores
/// what follows the round) and 1 if the source is held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reset {
    pub op: u64,
    pub round: u64,
    /// `None`: a source before 0.18, which knows none and would never say
    /// one.
    pub token: Option<Vec<u8>>,
    pub held: bool,
}
impl Reset {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.op).u64(self.round);
        if let Some(token) = &self.token {
            w.bytes(token);
            if self.held {
                w.u64(1);
            }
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
            token: r.bytes().map(<[u8]>::to_vec),
            held: r.u64() == Some(1),
        })
    }
}
/// The body of a `drop`: the `op`, then 1 if the source is held, else 0. A
/// source before 0.18 sends the `op` alone (`held` is then `None`), and
/// reads any answer longer than the one it knows as "not done yet".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Dropped {
    pub op: u64,
    pub held: Option<bool>,
}
impl Dropped {
    pub(crate) fn encode(self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.op);
        if let Some(held) = self.held {
            w.u64(u64::from(held));
        }
        w.finish()
    }
    pub(crate) fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        Ok(Self {
            op: r.u64().ok_or_else(invalid)?,
            held: r.u64().map(|v| v == 1),
        })
    }
    /// The answer: 1, nothing of the change is left; and 1 after it, to a
    /// source from 0.18, if the change had ended there before this call.
    pub(crate) fn done(self, before: bool) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(1);
        if before && self.held.is_some() {
            w.u64(1);
        }
        w.finish()
    }
}
