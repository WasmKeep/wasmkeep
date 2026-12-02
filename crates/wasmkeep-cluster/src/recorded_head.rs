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
        position_ok && phase_ok && peers_ok
    }

    /// The lines after the generation, each ending in a newline.
    pub(crate) fn encode_lines(&self, out: &mut String) {
        use std::fmt::Write as _;
        match self.head {
            Position::Unknown => out.push_str("unknown\n"),
            Position::Empty => out.push_str("empty\n"),
            Position::Known {
                generation,
                txid,
                checksum,
            } => {
                let _ = writeln!(out, "head {generation} {txid} {checksum:016x}");
            }
        }
        let _ = writeln!(out, "set-at {}", self.set_at);
        out.push_str(self.completeness.as_str());
        out.push('\n');
        match self.idle_since_ms {
            None => out.push_str("idle-since -\n"),
            Some(ms) => {
                let _ = writeln!(out, "idle-since {ms}");
            }
        }
        if !self.carries() {
            return;
        }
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
    /// (`v3`) the `witness` and `tail` lines after them. Strictness (no
    /// extra or missing lines, canonical numbers, lowercase hex, a
    /// version 3 record that carries something) is checked by the caller
    /// comparing the re-encoding with the stored bytes.
    pub(crate) fn decode_lines<'a>(
        mut lines: impl Iterator<Item = &'a str>,
        v3: bool,
    ) -> Option<Self> {
        let head = match lines.next()? {
            "unknown" => Position::Unknown,
            "empty" => Position::Empty,
            line => {
                let rest = line.strip_prefix("head ")?;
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
                Position::Known {
                    generation,
                    txid,
                    checksum: u64::from_str_radix(checksum, 16).ok()?,
                }
            }
        };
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
        if lines.next().is_some() {
            return None;
        }
        Some(Self {
            head,
            set_at,
            completeness,
            idle_since_ms,
            witness,
            tail,
        })
    }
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
mod tests {
    use super::*;
    use crate::node_lease::{OwnerObject, OwnerRecord};

    /// The ADR's example, byte for byte.
    const EXAMPLE: &[u8] = b"wasmkeep-owner 2\n- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n";

    fn known(generation: u64, txid: u64, checksum: u64) -> Position {
        Position::Known {
            generation,
            txid,
            checksum,
        }
    }

    #[test]
    fn the_adr_example_decodes_and_encodes_byte_for_byte() {
        let r = OwnerRecord::decode(EXAMPLE).unwrap();
        assert_eq!(r.holder, None);
        assert_eq!(r.generation, 42);
        assert_eq!(
            r.recorded,
            Some(RecordedHead {
                head: known(41, 187, 0x09ab_cdef_0123_4567),
                set_at: 42,
                completeness: Completeness::Complete,
                idle_since_ms: None,
                witness: None,
                tail: None,
            })
        );
        assert_eq!(r.encode(), EXAMPLE);
    }

    #[test]
    fn every_valid_form_round_trips() {
        let held = Some(("n1".to_owned(), "i1".to_owned()));
        let cases = [
            (None, 3, RecordedHead::UNKNOWN),
            (held.clone(), 3, RecordedHead::UNKNOWN),
            (
                None,
                5,
                RecordedHead {
                    head: Position::Empty,
                    set_at: 5,
                    completeness: Completeness::Complete,
                    idle_since_ms: Some(1_700_000_000_000),
                    witness: None,
                    tail: None,
                },
            ),
            (
                held.clone(),
                6,
                RecordedHead {
                    head: Position::Empty,
                    set_at: 5,
                    completeness: Completeness::CompleteInherited,
                    idle_since_ms: Some(0),
                    witness: None,
                    tail: None,
                },
            ),
            (
                held.clone(),
                9,
                RecordedHead {
                    head: known(4, 1, 0),
                    set_at: 7,
                    completeness: Completeness::LowerBound,
                    idle_since_ms: None,
                    witness: None,
                    tail: None,
                },
            ),
            (
                None,
                u64::MAX,
                RecordedHead {
                    head: known(u64::MAX, u64::MAX, u64::MAX),
                    set_at: u64::MAX,
                    completeness: Completeness::LowerBound,
                    idle_since_ms: Some(u64::MAX),
                    witness: None,
                    tail: None,
                },
            ),
        ];
        for (holder, generation, recorded) in cases {
            let r = OwnerRecord {
                holder,
                generation,
                recorded: Some(recorded),
            };
            let body = r.encode();
            assert!(body.starts_with(b"wasmkeep-owner 2\n"));
            assert_eq!(OwnerRecord::decode(&body), Some(r), "{body:?}");
        }
    }

    /// A record without version 2 fields encodes exactly as today's
    /// version 1 (the golden trace depends on it).
    #[test]
    fn a_version_1_record_is_unchanged() {
        let r = OwnerRecord {
            holder: Some(("a".into(), "i1".into())),
            generation: 3,
            recorded: None,
        };
        assert_eq!(r.encode(), b"wasmkeep-owner 1\na i1\n3\n");
        let free = OwnerRecord {
            holder: None,
            generation: 9,
            recorded: None,
        };
        assert_eq!(free.encode(), b"wasmkeep-owner 1\n- -\n9\n");
        assert_eq!(OwnerRecord::decode(&free.encode()), Some(free));
        // Version 1 keeps its historical, lenient parsing.
        assert_eq!(
            OwnerRecord::decode(b"wasmkeep-owner 1\n \n4\n").map(|r| r.holder),
            Some(Some((String::new(), String::new())))
        );
    }

    #[test]
    fn malformed_or_invalid_version_2_records_are_rejected() {
        let h = "wasmkeep-owner 2\n";
        let bad: &[&str] = &[
            // Missing lines, extra lines, no final newline.
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\nx\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\nset-at 42\ncomplete\nidle-since -\n",
            // Checksum: uppercase, short, long, not hex.
            "- -\n42\nhead 41 187 09ABCDEF01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 9abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 009abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 g9abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            // Extra field, non-canonical numbers, overflow, signs.
            "- -\n42\nhead 41 187 09abcdef01234567 1\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 041 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at +42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since 18446744073709551616\n",
            "- -\n042\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -1\n",
            "- -\n42\nhead  41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete \nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\r\nset-at 42\ncomplete\nidle-since -\n",
            // Ordering: head generation above set-at, set-at above the
            // ownership generation, zero head generation, zero txid.
            "- -\n42\nhead 43 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 43\ncomplete\nidle-since -\n",
            "- -\n42\nhead 0 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 0 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            // Empty: zero stamp, or above the generation.
            "- -\n42\nempty\nset-at 0\ncomplete\nidle-since -\n",
            "- -\n42\nempty\nset-at 43\ncomplete\nidle-since -\n",
            // Unknown: a stamp, or anything but a lower bound.
            "- -\n42\nunknown\nset-at 1\nlower-bound\nidle-since -\n",
            "- -\n42\nunknown\nset-at 0\ncomplete\nidle-since -\n",
            // Phases: complete only released, complete-inherited only held.
            "n i\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete-inherited\nidle-since -\n",
            // Unknown words, missing idle line label, a bad holder line.
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\nfinished\nidle-since -\n",
            "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\n-\n",
            "-\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "n i x\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
            "n -\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "- i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            // Holder tokens: empty, whitespace or control characters
            // (review of slice 1).
            " \n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "n \n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            " i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "n\ti i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "n i\t\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "n i\u{7}\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "n\u{a0}x i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "n i\u{85}\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
            "",
        ];
        for tail in bad {
            let body = format!("{h}{tail}");
            assert_eq!(OwnerRecord::decode(body.as_bytes()), None, "{body:?}");
        }
        // Unknown numeric versions fail closed.
        for header in ["wasmkeep-owner 4", "wasmkeep-owner 0", "wasmkeep-owner 02"] {
            let body = format!("{header}\n- -\n4\n");
            assert_eq!(OwnerRecord::decode(body.as_bytes()), None);
            assert_eq!(OwnerObject::decode(body.as_bytes()), None);
        }
    }

    const STORE: &str = "0123456789abcdef0123456789abcdef";

    fn store() -> StoreId {
        StoreId([
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ])
    }

    /// Version 3, byte for byte: a held record naming its witness, a held
    /// record carrying a tail of an earlier generation, and a released
    /// record keeping a tail of its own generation (ADR 0046, rules 1, 4
    /// and 5).
    #[test]
    fn version_3_records_decode_and_encode_byte_for_byte() {
        let witness = format!(
            "wasmkeep-owner 3\na i1\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\nwitness w {STORE}\ntail -\n"
        );
        let held_tail = format!(
            "wasmkeep-owner 3\nb i2\n43\nhead 41 187 09abcdef01234567\nset-at 42\nlower-bound\nidle-since -\nwitness -\ntail w {STORE} 42\n"
        );
        let released_tail = format!(
            "wasmkeep-owner 3\n- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since 17\nwitness -\ntail w {STORE} 42\n"
        );
        let r = OwnerRecord::decode(witness.as_bytes()).unwrap();
        assert_eq!(r.holder, Some(("a".into(), "i1".into())));
        assert_eq!(
            r.witness(),
            Some(&Witness {
                node: NodeName::new("w").unwrap(),
                store: store()
            })
        );
        assert_eq!(r.tail(), None);
        assert_eq!(r.encode(), witness.as_bytes());
        let r = OwnerRecord::decode(held_tail.as_bytes()).unwrap();
        assert_eq!(r.witness(), None);
        assert_eq!(
            r.tail(),
            Some(&Tail {
                node: NodeName::new("w").unwrap(),
                store: store(),
                generation: 42
            })
        );
        assert_eq!(r.encode(), held_tail.as_bytes());
        let r = OwnerRecord::decode(released_tail.as_bytes()).unwrap();
        assert_eq!(r.holder, None);
        assert_eq!(r.tail().map(|t| t.generation), Some(42));
        assert_eq!(r.encode(), released_tail.as_bytes());
    }

    /// A record without a witness or a tail is written as before, byte
    /// for byte: version 1 without a recorded head, version 2 with one.
    #[test]
    fn only_a_witness_or_a_tail_writes_version_3() {
        let v2 = OwnerRecord::decode(EXAMPLE).unwrap();
        assert!(!v2.carries());
        assert_eq!(v2.encode(), EXAMPLE);
        let held_v2 = OwnerRecord {
            holder: Some(("a".into(), "i1".into())),
            generation: 3,
            recorded: Some(RecordedHead::UNKNOWN),
        };
        assert_eq!(
            held_v2.encode(),
            b"wasmkeep-owner 2\na i1\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
        );
        let v1 = OwnerRecord {
            holder: None,
            generation: 9,
            recorded: None,
        };
        assert_eq!(v1.encode(), b"wasmkeep-owner 1\n- -\n9\n");
        let with_tail = OwnerRecord {
            recorded: Some(RecordedHead {
                tail: Some(Tail {
                    node: NodeName::new("w").unwrap(),
                    store: store(),
                    generation: 2,
                }),
                ..RecordedHead::UNKNOWN
            }),
            ..held_v2
        };
        assert!(with_tail.encode().starts_with(b"wasmkeep-owner 3\n"));
        assert_eq!(OwnerRecord::decode(&with_tail.encode()), Some(with_tail));
    }

    #[test]
    fn malformed_or_invalid_version_3_records_are_rejected() {
        let h = "wasmkeep-owner 3\n";
        let v2 = "unknown\nset-at 0\nlower-bound\nidle-since -\n";
        let bad: Vec<String> = vec![
            // Neither field: that record is version 2.
            format!("a i\n4\n{v2}witness -\ntail -\n"),
            // Both fields (rule 4).
            format!("a i\n4\n{v2}witness w {STORE}\ntail w {STORE} 3\n"),
            // A witness on a released record, or on its holder's node.
            format!("- -\n4\n{v2}witness w {STORE}\ntail -\n"),
            format!("w i\n4\n{v2}witness w {STORE}\ntail -\n"),
            // A tail at generation 0, at or above a held record's
            // generation, above a released one's.
            format!("a i\n4\n{v2}witness -\ntail w {STORE} 0\n"),
            format!("a i\n4\n{v2}witness -\ntail w {STORE} 4\n"),
            format!("- -\n4\n{v2}witness -\ntail w {STORE} 5\n"),
            // Store ids: uppercase, short, long, not hex.
            format!("a i\n4\n{v2}witness w 0123456789ABCDEF0123456789abcdef\ntail -\n"),
            format!("a i\n4\n{v2}witness w 0123456789abcdef0123456789abcde\ntail -\n"),
            format!("a i\n4\n{v2}witness w 0123456789abcdef0123456789abcdef0\ntail -\n"),
            format!("a i\n4\n{v2}witness w 0123456789abcdef0123456789abcdeg\ntail -\n"),
            // Node tokens: not a node id (uppercase, a dot, 65 bytes).
            format!("a i\n4\n{v2}witness W {STORE}\ntail -\n"),
            format!("a i\n4\n{v2}witness w.x {STORE}\ntail -\n"),
            format!("a i\n4\n{v2}witness {} {STORE}\ntail -\n", "w".repeat(65)),
            // Node tokens: `-`, empty, missing store, extra fields.
            format!("a i\n4\n{v2}witness - {STORE}\ntail -\n"),
            format!("a i\n4\n{v2}witness  {STORE}\ntail -\n"),
            format!("a i\n4\n{v2}witness w\ntail -\n"),
            format!("a i\n4\n{v2}witness w {STORE} 1\ntail -\n"),
            format!("a i\n4\n{v2}witness -\ntail w {STORE} 3 1\n"),
            format!("a i\n4\n{v2}witness -\ntail w {STORE}\n"),
            format!("a i\n4\n{v2}witness -\ntail w {STORE} 03\n"),
            // Missing, reordered or extra lines; no final newline.
            format!("a i\n4\n{v2}tail w {STORE} 3\n"),
            format!("a i\n4\n{v2}tail w {STORE} 3\nwitness -\n"),
            format!("a i\n4\n{v2}witness -\ntail w {STORE} 3\nx\n"),
            format!("a i\n4\n{v2}witness -\ntail w {STORE} 3"),
            format!("a i\n4\n{v2}"),
        ];
        for tail in &bad {
            let body = format!("{h}{tail}");
            assert_eq!(OwnerRecord::decode(body.as_bytes()), None, "{body:?}");
        }
        // Version 3's lines under a version 2 header are not version 2.
        let body = format!("wasmkeep-owner 2\na i\n4\n{v2}witness -\ntail w {STORE} 3\n");
        assert_eq!(OwnerRecord::decode(body.as_bytes()), None);
        // A node id of 64 bytes is one.
        let body = format!(
            "{h}a i\n4\n{v2}witness {} {STORE}\ntail -\n",
            "w".repeat(64)
        );
        assert!(OwnerRecord::decode(body.as_bytes()).is_some());
        // The tail may name the holder's own node: the witness took over.
        let body = format!("{h}w i\n4\n{v2}witness -\ntail w {STORE} 3\n");
        assert!(OwnerRecord::decode(body.as_bytes()).is_some());
    }

    /// The version 2 decoder of 0.11, frozen as shipped (the header test
    /// only: what follows it is never reached): it reads nothing of a
    /// version 3 record, so a 0.11 node treats one as corrupt rather than
    /// as free or as a record without its witness.
    #[test]
    fn the_0_11_decoder_rejects_version_3() {
        fn decoder_of_0_11(body: &[u8]) -> bool {
            let Some(header) = std::str::from_utf8(body)
                .ok()
                .and_then(|t| t.lines().next())
            else {
                return false;
            };
            matches!(header, "wasmkeep-owner 1" | "wasmkeep-owner 2")
        }
        let body = format!(
            "wasmkeep-owner 3\na i1\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\nwitness w {STORE}\ntail -\n"
        );
        assert!(OwnerRecord::decode(body.as_bytes()).is_some());
        assert!(!decoder_of_0_11(body.as_bytes()));
        assert_eq!(old_decode(body.as_bytes()), None);
    }

    /// Today's version 1 decoder, frozen as shipped: it reads nothing of a
    /// version 2 record, so an old server treats one as corrupt
    /// (acquisition, routing and expiry alike) rather than as free.
    fn old_decode(body: &[u8]) -> Option<(Option<(String, String)>, u64)> {
        let text = std::str::from_utf8(body).ok()?;
        let mut lines = text.lines();
        if lines.next()? != "wasmkeep-owner 1" {
            return None;
        }
        let (id, instance) = lines.next()?.split_once(' ')?;
        let generation = lines.next()?.parse().ok()?;
        Some((
            (id != "-").then(|| (id.to_owned(), instance.to_owned())),
            generation,
        ))
    }

    #[test]
    fn the_old_decoder_rejects_version_2() {
        assert_eq!(old_decode(EXAMPLE), None);
        let held = OwnerRecord {
            holder: Some(("n".into(), "i".into())),
            generation: 3,
            recorded: Some(RecordedHead::UNKNOWN),
        };
        assert_eq!(old_decode(&held.encode()), None);
        // And reads version 1 as the new decoder does.
        let v1 = OwnerRecord {
            holder: Some(("n".into(), "i".into())),
            generation: 3,
            recorded: None,
        };
        assert_eq!(
            old_decode(&v1.encode()),
            Some((v1.holder.clone(), v1.generation))
        );
    }

    /// The migration tombstone is not an unknown ownership version: it is
    /// dispatched before version 1 and 2, keeps its target and its
    /// `unowned` form, and is never a record.
    #[test]
    fn tombstones_are_dispatched_before_records() {
        let owned = crate::legacy_layout::tombstone("p2/");
        let unowned = crate::legacy_layout::tombstone_unowned("p2/");
        assert_eq!(
            OwnerObject::decode(&owned),
            Some(OwnerObject::Tombstone {
                to: "p2/".into(),
                unowned: false
            })
        );
        assert_eq!(
            OwnerObject::decode(&unowned),
            Some(OwnerObject::Tombstone {
                to: "p2/".into(),
                unowned: true
            })
        );
        assert_eq!(OwnerRecord::decode(&owned), None);
        assert_eq!(OwnerRecord::decode(&unowned), None);
        // A tombstone without a target is nothing this version reads.
        assert_eq!(OwnerObject::decode(b"wasmkeep-owner moved\n\n"), None);
        for body in [EXAMPLE.to_vec(), b"wasmkeep-owner 1\n- -\n4\n".to_vec()] {
            assert_eq!(
                OwnerObject::decode(&body),
                Some(OwnerObject::Record(OwnerRecord::decode(&body).unwrap()))
            );
        }
    }
}
