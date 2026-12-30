//! The recorded head of an ownership record, `wasmkeep-owner 2`
//! ([ADR 0035], section 1): the acknowledged database position a releasing
//! owner froze, the ownership generation in which that requirement was
//! established (`set-at`), whether it is complete, and the idle origin
//! that idle expiry keeps across refused cycles.
//!
//! This module is the codec and its validation only. The record itself
//! ([`crate::node_lease::OwnerRecord`]) carries a [`RecordedHead`] when it
//! was stored in version 2; a version 1 record carries none, which is no
//! evidence of anything. Until an app enables the format (section 5), this
//! binary reads both versions and writes only version 1, and refuses to
//! write over a version 2 record ([`crate::node_lease::AcquireError::FormatMismatch`]).
//!
//! Version 3 (`wasmkeep-owner 3`, [ADR 0046]'s amendment "a takeover
//! that is itself interrupted") is version 2 plus two lines: the
//! `witness` of the tenure and a `tail` an earlier generation left on a
//! witness. It is written only for a record that carries one of them,
//! and only once the app may write it ([`crate::upgrade::gate`] on its
//! row); every other record stays version 1 or 2, byte for byte.
//!
//! [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

/// The header of a version 2 ownership record.
pub const OWNER_HEADER_V2: &str = "wasmkeep-owner 2";

/// The header of a version 3 ownership record: version 2 with a witness
/// or a tail.
pub const OWNER_HEADER_V3: &str = "wasmkeep-owner 3";

/// The id of a witness's store: drawn when its directory is created, so
/// a node that came back under the same name with an empty disk has
/// another one (ADR 0046, "The store id"). 32 lowercase hex digits in a
/// record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoreId(pub [u8; 16]);

impl StoreId {
    fn encode(self, out: &mut String) {
        use std::fmt::Write as _;
        for b in self.0 {
            let _ = write!(out, "{b:02x}");
        }
    }

    fn decode(s: &str) -> Option<Self> {
        if s.len() != 32
            || !s
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return None;
        }
        let mut out = [0u8; 16];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Self(out))
    }
}

/// A node id in a `witness` or `tail` line: a valid node id
/// ([`crate::membership::validate_node_id`]: 1 to 64 of `a-z`, `0-9` and
/// `-`) other than `-`, which spells "none". Held inline, so that the
/// fields that carry one stay `Copy` as version 2's are.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeName {
    len: u8,
    bytes: [u8; 64],
}

impl NodeName {
    /// `id` as a node name; `None` if it is not one.
    pub fn new(id: &str) -> Option<Self> {
        if id == "-" || crate::membership::validate_node_id(id).is_err() {
            return None;
        }
        let mut bytes = [0u8; 64];
        bytes.get_mut(..id.len())?.copy_from_slice(id.as_bytes());
        Some(Self {
            len: u8::try_from(id.len()).ok()?,
            bytes,
        })
    }

    /// The node id.
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..usize::from(self.len)]).unwrap_or_default()
    }
}

impl std::fmt::Debug for NodeName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

impl std::fmt::Display for NodeName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The witness of a tenure: the node that holds its acknowledged writes
/// the bucket may not have yet, and the id of that node's store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Witness {
    /// The witness's node id.
    pub node: NodeName,
    /// Its store's id.
    pub store: StoreId,
}

/// A witness that may still hold acknowledged writes of an earlier
/// generation: it is resolved (sealed at `generation`, its writes
/// uploaded) before a hold restores (ADR 0046, rule 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Tail {
    /// The witness's node id.
    pub node: NodeName,
    /// Its store's id.
    pub store: StoreId,
    /// The generation whose writes it may hold.
    pub generation: u64,
}

/// An acknowledged database position, or its absence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Position {
    /// No recorded position: no evidence (`set-at 0`, always a lower bound).
    Unknown,
    /// The explicit pre-history position (never an empty listing).
    Empty,
    /// A position in the actor's history.
    Known {
        /// The generation of the history object at that position.
        generation: u64,
        /// Its transaction id (nonzero).
        txid: u64,
        /// The LTX database checksum after it.
        checksum: u64,
    },
}

/// Whether a recorded head covers every acknowledgement of its holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completeness {
    /// A released record whose releasing owner had stopped acknowledging.
    Complete,
    /// A held record preserving a complete predecessor requirement, whose
    /// hold has not been allowed to upload new history.
    CompleteInherited,
    /// The holder may have acknowledged beyond this head.
    LowerBound,
}

impl Completeness {
    fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::CompleteInherited => "complete-inherited",
            Self::LowerBound => "lower-bound",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "complete" => Some(Self::Complete),
            "complete-inherited" => Some(Self::CompleteInherited),
            "lower-bound" => Some(Self::LowerBound),
            _ => None,
        }
    }
}

/// The fields of an ownership record after its holder and generation:
/// version 2's four, and version 3's witness and tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedHead {
    /// The required position.
    pub head: Position,
    /// The ownership generation in which this requirement was established
    /// (not the generation of its history object); acquisition copies it.
    pub set_at: u64,
    /// Whether it covers every acknowledgement.
    pub completeness: Completeness,
    /// An idle origin carried from an earlier release (Unix ms); `None`:
    /// the object's own last-modified time.
    pub idle_since_ms: Option<u64>,
    /// Beside a tail whose tenure ended with writes on the witness only: the last head that
    /// the bucket confirmed to that tenure, or the one it began from (ADR 0068, section 4).
    /// It is what is left of [`Self::head`], and of its stamp, if the witness is given up.
    /// Only in an app that goes by its records, as the next one.
    pub in_bucket: Option<Position>,
    /// The generation whose writes an operator gave up last (`actor accept-loss`, ADR 0068):
    /// the bucket may never have held what a store has of it. Carried by every record after
    /// that one, until the next accepted loss. Only in an app that goes by its records: an
    /// older version cannot read it.
    pub loss_accepted: Option<u64>,
    /// Version 3: the witness of the holder's tenure. Only on a held
    /// record, never beside a tail, and never the holder's own node.
    pub witness: Option<Witness>,
    /// Version 3: a witness that may hold acknowledged writes of an
    /// earlier generation (or, on a released record, of its own). Never
    /// beside a witness.
    pub tail: Option<Tail>,
}

impl RecordedHead {
    /// No evidence: what a record converted from version 1 starts with.
    pub const UNKNOWN: Self = Self {
        head: Position::Unknown,
        set_at: 0,
        completeness: Completeness::LowerBound,
        idle_since_ms: None,
        in_bucket: None,
        loss_accepted: None,
        witness: None,
        tail: None,
    };

    /// Whether these fields need version 3: a witness or a tail.
    pub fn carries(&self) -> bool {
        self.witness.is_some() || self.tail.is_some()
    }

    /// Whether these fields are a valid combination for a record at
    /// `generation`, released (`held == false`) or held.
    pub fn valid_for(&self, generation: u64, held: bool) -> bool {
        let position_ok = match self.head {
            Position::Unknown => self.set_at == 0 && self.completeness == Completeness::LowerBound,
            Position::Empty => self.set_at > 0 && self.set_at <= generation,
            Position::Known {
                generation: g,
                txid,
                ..
            } => txid != 0 && g > 0 && g <= self.set_at && self.set_at <= generation,
        };
        let phase_ok = match self.completeness {
            Completeness::Complete => !held,
            Completeness::CompleteInherited => held,
            Completeness::LowerBound => true,
        };
        // ADR 0046, rule 4: one witness or one tail, never both. A
        // witness names a live tenure, so only a held record carries
        // one (rule 5 turns it into a tail on release). A tail is of an
        // earlier generation on a held record (rule 1), and may be of
        // the record's own on a released one (rule 5).
        let peers_ok = match (&self.witness, &self.tail) {
            (Some(_), Some(_)) => false,
            (Some(_), None) => held,
            (None, Some(t)) => {
                t.generation > 0
                    && if held {
                        t.generation < generation
                    } else {
                        t.generation <= generation
                    }
            }
            (None, None) => true,
        };
        // The record that gives up a tenure's writes is of a later generation.
        let loss_ok = self
            .loss_accepted
            .is_none_or(|of| of > 0 && of < generation);
        // Another head than the recorded one, of the same stamp, and only while a tail says
        // where the rest of it may be.
        let bucket_ok = self.in_bucket.is_none_or(|at| {
            let known = matches!(self.head, Position::Known { .. });
            let of = Self {
                head: at,
                completeness: Completeness::LowerBound,
                in_bucket: None,
                ..*self
            };
            known
                && self.tail.is_some()
                && at != self.head
                && at != Position::Unknown
                && of.valid_for(generation, held)
        });
        position_ok && phase_ok && peers_ok && loss_ok && bucket_ok
    }

    /// The lines after the generation, each ending in a newline.
    pub(crate) fn encode_lines(&self, out: &mut String) {
        use std::fmt::Write as _;
        encode_position(self.head, "head ", out);
        let _ = writeln!(out, "set-at {}", self.set_at);
        out.push_str(self.completeness.as_str());
        out.push('\n');
        match self.idle_since_ms {
            None => out.push_str("idle-since -\n"),
            Some(ms) => {
                let _ = writeln!(out, "idle-since {ms}");
            }
        }
        if self.carries() {
            self.encode_peers(out);
        }
        if let Some(at) = self.in_bucket {
            out.push_str("in-bucket ");
            encode_position(at, "", out);
        }
        if let Some(generation) = self.loss_accepted {
            let _ = writeln!(out, "loss-accepted {generation}");
        }
    }

    fn encode_peers(&self, out: &mut String) {
        use std::fmt::Write as _;
        match &self.witness {
            None => out.push_str("witness -\n"),
            Some(w) => {
                let _ = write!(out, "witness {} ", w.node);
                w.store.encode(out);
                out.push('\n');
            }
        }
        match &self.tail {
            None => out.push_str("tail -\n"),
            Some(t) => {
                let _ = write!(out, "tail {} ", t.node);
                t.store.encode(out);
                let _ = writeln!(out, " {}", t.generation);
            }
        }
    }

    /// Parses the four lines after the generation, and in version 3
    /// (`v3`) the `witness` and `tail` lines after them; then, if they are there,
    /// the one of the head that the bucket has and the one of an accepted loss. Strictness (no
    /// extra or missing lines, canonical numbers, lowercase hex, a
    /// version 3 record that carries something) is checked by the caller
    /// comparing the re-encoding with the stored bytes.
    pub(crate) fn decode_lines<'a>(
        mut lines: impl Iterator<Item = &'a str>,
        v3: bool,
    ) -> Option<Self> {
        let head = decode_position(lines.next()?, "head ")?;
        let set_at = number(lines.next()?.strip_prefix("set-at ")?)?;
        let completeness = Completeness::parse(lines.next()?)?;
        let idle_since_ms = match lines.next()?.strip_prefix("idle-since ")? {
            "-" => None,
            ms => Some(number(ms)?),
        };
        let (witness, tail) = if v3 {
            let witness = match lines.next()?.strip_prefix("witness ")? {
                "-" => None,
                rest => {
                    let (node, store) = rest.split_once(' ')?;
                    Some(Witness {
                        node: NodeName::new(node)?,
                        store: StoreId::decode(store)?,
                    })
                }
            };
            let tail = match lines.next()?.strip_prefix("tail ")? {
                "-" => None,
                rest => {
                    let mut parts = rest.split(' ');
                    let node = parts.next()?;
                    let store = StoreId::decode(parts.next()?)?;
                    let generation = number(parts.next()?)?;
                    if parts.next().is_some() {
                        return None;
                    }
                    Some(Tail {
                        node: NodeName::new(node)?,
                        store,
                        generation,
                    })
                }
            };
            (witness, tail)
        } else {
            (None, None)
        };
        let mut next = lines.next();
        let in_bucket = match next.and_then(|line| line.strip_prefix("in-bucket ")) {
            None => None,
            Some(at) => {
                next = lines.next();
                Some(decode_position(at, "")?)
            }
        };
        let loss_accepted = match next {
            None => None,
            Some(line) => Some(number(line.strip_prefix("loss-accepted ")?)?),
        };
        if lines.next().is_some() {
            return None;
        }
        Some(Self {
            head,
            set_at,
            completeness,
            idle_since_ms,
            in_bucket,
            loss_accepted,
            witness,
            tail,
        })
    }
}

/// One position and a newline; `known` goes before the numbers of a known one.
fn encode_position(at: Position, known: &str, out: &mut String) {
    use std::fmt::Write as _;
    match at {
        Position::Unknown => out.push_str("unknown\n"),
        Position::Empty => out.push_str("empty\n"),
        Position::Known {
            generation,
            txid,
            checksum,
        } => {
            let _ = writeln!(out, "{known}{generation} {txid} {checksum:016x}");
        }
    }
}

/// What [`encode_position`] wrote, without the newline.
fn decode_position(line: &str, known: &str) -> Option<Position> {
    let rest = match line {
        "unknown" => return Some(Position::Unknown),
        "empty" => return Some(Position::Empty),
        line => line.strip_prefix(known)?,
    };
    let mut parts = rest.split(' ');
    let generation = number(parts.next()?)?;
    let txid = number(parts.next()?)?;
    let checksum = parts.next()?;
    if parts.next().is_some()
        || checksum.len() != 16
        || !checksum
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    Some(Position::Known {
        generation,
        txid,
        checksum: u64::from_str_radix(checksum, 16).ok()?,
    })
}

/// A canonical decimal: digits only, no sign, no leading zero, no overflow.
pub(crate) fn number(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) || (s.len() > 1 && s.starts_with('0'))
    {
        return None;
    }
    s.parse().ok()
}

#[cfg(test)]
mod tests;
