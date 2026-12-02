//! Canonical framing: header, one-byte operation, 16-byte store id, then
//! big-endian integers and length-prefixed strings/opaque segment bytes.
//! Requests and replies have separate tags; no trailing bytes are accepted.
use super::{
    ACTOR_BYTES, Append, Error, Position, StoreId, TENURE_BYTES, TENURE_ENTRIES, actor_valid,
};

const HEADER: &[u8] = b"wasmkeep-witness 1\n";
/// The longest actor name.
const ACTOR_NAME: usize = 512;
/// One append's framing beside its bytes: the name's length and the name,
/// the generation, two positions and the bytes' length.
const ENTRY_FRAME: usize = 2 + ACTOR_NAME + 8 + 16 + 16 + 4;
/// The largest body of a call: an append of the largest segment a store
/// takes ([`ACTOR_BYTES`]). A `landed` or a `seal` is smaller.
pub const REQUEST_BYTES: usize = HEADER.len() + 1 + 16 + ENTRY_FRAME + ACTOR_BYTES;
/// The largest answer: a seal's tail, which holds at most what the store
/// holds of one tenure ([`TENURE_BYTES`] in [`TENURE_ENTRIES`] segments).
pub const ANSWER_BYTES: usize =
    HEADER.len() + 1 + 16 + 4 + TENURE_BYTES + TENURE_ENTRIES * ENTRY_FRAME;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Append {
        store: StoreId,
        append: Append,
    },
    Landed {
        store: StoreId,
        actor: String,
        generation: u64,
        head: Position,
    },
    Seal {
        store: StoreId,
        actor: String,
        generation: u64,
        head: Position,
    },
    Held {
        store: StoreId,
    },
    NoRoom {
        store: StoreId,
    },
    LandedOk {
        store: StoreId,
    },
    Tail {
        store: StoreId,
        entries: Vec<Append>,
    },
    Failed {
        store: StoreId,
    },
}

impl Message {
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let mut out = HEADER.to_vec();
        match self {
            Self::Append { store, append } => {
                start(&mut out, 1, *store);
                put_append(&mut out, append)?;
            }
            Self::Landed {
                store,
                actor,
                generation,
                head,
            }
            | Self::Seal {
                store,
                actor,
                generation,
                head,
            } => {
                start(
                    &mut out,
                    if matches!(self, Self::Landed { .. }) {
                        2
                    } else {
                        3
                    },
                    *store,
                );
                if *generation == 0 || !head.valid() || head.generation > *generation {
                    return Err(Error::Invalid);
                }
                put_actor(&mut out, actor)?;
                put_u64(&mut out, *generation);
                put_position(&mut out, *head);
            }
            Self::Held { store } => start(&mut out, 4, *store),
            Self::NoRoom { store } => start(&mut out, 5, *store),
            Self::LandedOk { store } => start(&mut out, 6, *store),
            Self::Tail { store, entries } => {
                start(&mut out, 7, *store);
                validate_tail(entries)?;
                let count = u32::try_from(entries.len()).map_err(|_| Error::Invalid)?;
                out.extend(count.to_be_bytes());
                for a in entries {
                    put_append(&mut out, a)?;
                }
            }
            Self::Failed { store } => start(&mut out, 8, *store),
        }
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let mut r = Reader(bytes.strip_prefix(HEADER).ok_or(Error::Invalid)?);
        let tag = r.take(1)?[0];
        let store = StoreId(r.take(16)?.try_into().map_err(|_| Error::Invalid)?);
        let message = match tag {
            1 => Self::Append {
                store,
                append: r.append()?,
            },
            2 | 3 => {
                let actor = r.actor()?;
                let generation = r.u64()?;
                let head = r.position()?;
                if generation == 0 || !head.valid() || head.generation > generation {
                    return Err(Error::Invalid);
                }
                if tag == 2 {
                    Self::Landed {
                        store,
                        actor,
                        generation,
                        head,
                    }
                } else {
                    Self::Seal {
                        store,
                        actor,
                        generation,
                        head,
                    }
                }
            }
            4 => Self::Held { store },
            5 => Self::NoRoom { store },
            6 => Self::LandedOk { store },
            7 => {
                let count = r.u32()? as usize;
                // Each entry needs at least 48 bytes; never allocate from an
                // unchecked count supplied by a peer.
                if count > r.0.len() / 48 {
                    return Err(Error::Invalid);
                }
                let mut entries = Vec::new();
                for _ in 0..count {
                    entries.push(r.append()?);
                }
                validate_tail(&entries)?;
                Self::Tail { store, entries }
            }
            8 => Self::Failed { store },
            _ => return Err(Error::Invalid),
        };
        if !r.0.is_empty() {
            return Err(Error::Invalid);
        }
        Ok(message)
    }
}

fn validate_tail(entries: &[Append]) -> Result<(), Error> {
    if entries.len() > TENURE_ENTRIES {
        return Err(Error::Invalid);
    }
    let mut total = 0usize;
    for a in entries {
        total = total.checked_add(a.bytes.len()).ok_or(Error::Invalid)?;
        if !a.valid() || total > TENURE_BYTES {
            return Err(Error::Invalid);
        }
    }
    for pair in entries.windows(2) {
        if pair[0].actor != pair[1].actor
            || pair[0].generation != pair[1].generation
            || pair[0].segment != pair[1].parent
        {
            return Err(Error::Invalid);
        }
    }
    Ok(())
}
fn start(out: &mut Vec<u8>, tag: u8, store: StoreId) {
    out.push(tag);
    out.extend(store.0);
}
fn put_u64(out: &mut Vec<u8>, n: u64) {
    out.extend(n.to_be_bytes());
}
fn put_position(out: &mut Vec<u8>, p: Position) {
    put_u64(out, p.generation);
    put_u64(out, p.txid);
}
fn put_actor(out: &mut Vec<u8>, actor: &str) -> Result<(), Error> {
    if !actor_valid(actor) {
        return Err(Error::Invalid);
    }
    let len = u16::try_from(actor.len()).map_err(|_| Error::Invalid)?;
    out.extend(len.to_be_bytes());
    out.extend(actor.as_bytes());
    Ok(())
}
fn put_append(out: &mut Vec<u8>, a: &Append) -> Result<(), Error> {
    if !a.valid() || a.bytes.len() > ACTOR_BYTES {
        return Err(Error::Invalid);
    }
    put_actor(out, &a.actor)?;
    put_u64(out, a.generation);
    put_position(out, a.segment);
    put_position(out, a.parent);
    let len = u32::try_from(a.bytes.len()).map_err(|_| Error::Invalid)?;
    out.extend(len.to_be_bytes());
    out.extend(&a.bytes);
    Ok(())
}
struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8], Error> {
        let bytes = self.0.get(..count).ok_or(Error::Invalid)?;
        self.0 = &self.0[count..];
        Ok(bytes)
    }
    fn u64(&mut self) -> Result<u64, Error> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().map_err(|_| Error::Invalid)?,
        ))
    }
    fn u32(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().map_err(|_| Error::Invalid)?,
        ))
    }
    fn position(&mut self) -> Result<Position, Error> {
        Ok(Position {
            generation: self.u64()?,
            txid: self.u64()?,
        })
    }
    fn actor(&mut self) -> Result<String, Error> {
        let len =
            u16::from_be_bytes(self.take(2)?.try_into().map_err(|_| Error::Invalid)?) as usize;
        let actor = std::str::from_utf8(self.take(len)?).map_err(|_| Error::Invalid)?;
        if !actor_valid(actor) {
            return Err(Error::Invalid);
        }
        Ok(actor.into())
    }
    fn append(&mut self) -> Result<Append, Error> {
        let actor = self.actor()?;
        let generation = self.u64()?;
        let segment = self.position()?;
        let parent = self.position()?;
        let len = self.u32()? as usize;
        if len > ACTOR_BYTES {
            return Err(Error::Invalid);
        }
        let a = Append {
            actor,
            generation,
            segment,
            parent,
            bytes: self.take(len)?.to_vec(),
        };
        if !a.valid() {
            return Err(Error::Invalid);
        }
        Ok(a)
    }
}
