//! Sealed history objects ([ADR 0051](../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 3): an LTX file encrypted and authenticated with AES-256-GCM.
//!
//! ```text
//! offset  size  field
//! 0       8     magic "WKSEAL\x00\x01" (never "LTX1")
//! 8       8     data key number n, big-endian
//! 16      16    data key id
//! 32      32    salt, random per sealing
//! 64      ...   ciphertext of the LTX bytes, then the 16-byte tag
//! ```
//!
//! AES-GCM loses everything when a key and nonce pair repeats, so none may:
//! each sealing draws 32 random bytes as its salt, derives its own key from
//! the data key with them (HKDF-SHA256), and uses that key once, with a
//! nonce of zeros. [`seal`] is the only way in and takes no salt.
//!
//! The object's name is associated data, always given by the caller, never
//! taken from where the bytes were read: an object opens only as the object
//! it was sealed as. Both ways work in the buffer they are given, so the
//! largest snapshot is not held twice. Nothing here logs, and no error or
//! `Debug` holds a key or a byte of a file.
//!
//! Nothing writes a sealed object yet.

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf;
use ring::rand::SystemRandom;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_storage::ltx;
use zeroize::Zeroize as _;

/// The first associated-data field: the form's name in the gate table.
const FORMAT: &str = "wasmkeep-sealed 1";
/// What HKDF derives an object's key for.
const KEY_INFO: &[u8] = b"wasmkeep-state object 1";
/// The first seven bytes of every sealed form; the eighth is its number.
const MAGIC: &[u8; 7] = b"WKSEAL\x00";
/// The form this version writes and reads. It names the cipher and the key
/// derivation: there is nothing to negotiate.
const FORM: u8 = 1;
const SALT_LEN: usize = 32;
const TAG_LEN: usize = 16;
/// Bytes before the salt: what [`peek`] needs.
pub const PEEK_LEN: usize = 32;
/// Bytes before the ciphertext.
const HEADER_LEN: usize = PEEK_LEN + SALT_LEN;
/// How much longer a sealed object is than its LTX file. An encoder that
/// leaves this much capacity spares [`seal`] a reallocation.
pub const OVERHEAD: usize = HEADER_LEN + TAG_LEN;
/// The longest LTX file one sealing takes: AES-GCM's limit for one message,
/// 2^39 - 256 bits (NIST SP 800-38D), 64 GiB less 32 bytes.
pub const MAX_LTX_LEN: u64 = (1 << 36) - 32;
/// Bytes in a data key.
pub const KEY_LEN: usize = 32;

/// Why an object could not be sealed, or did not open. Never holds a key
/// or a byte of a file.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SealedError {
    /// Sealed under a data key the caller does not hold.
    #[error("no key for number {number} (data key id {id})")]
    NoKey {
        /// The data key number the object names.
        number: u64,
        /// The data key id the object names.
        id: DataKeyId,
    },
    /// The caller's key of that number is another key.
    #[error("sealed under data key {number} with id {sealed}, but the key held has id {held}")]
    OtherKey {
        /// The data key number the object names.
        number: u64,
        /// The data key id the object names.
        sealed: DataKeyId,
        /// The id of the caller's key of that number.
        held: DataKeyId,
    },
    /// The tag does not verify.
    #[error("does not open: altered, or sealed as another object, for another actor or app")]
    Altered,
    /// It starts as a sealed object and ends before its tag could.
    #[error("a sealed object cut short, at {0} bytes")]
    CutShort(u64),
    /// Longer than the caller, or the cipher, takes.
    #[error("{len} bytes, over the limit of {limit}")]
    TooLong {
        /// The object's length.
        len: u64,
        /// The most an object of its form may have.
        limit: u64,
    },
    /// A sealed form of a later version.
    #[error("sealed in form {0}, which this version does not read")]
    LaterForm(u8),
    /// Neither an LTX file nor a sealed object.
    #[error("neither an LTX file nor a sealed object")]
    Unknown,
    /// Only an LTX file is sealed (so never a sealed object again).
    #[error("not an LTX file: not sealed")]
    NotLtx,
    /// The system's random generator failed; nothing was sealed.
    #[error("no randomness available")]
    Random,
    /// The cipher refused its input: not reached within the limits above.
    #[error("the cipher refused the object")]
    Cipher,
}

/// A data key's id: 16 random bytes drawn with the key, not derived from
/// it. Not secret: every object sealed under the key carries it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct DataKeyId([u8; 16]);

impl DataKeyId {
    /// The id with these bytes.
    #[must_use]
    pub const fn new(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }
}

impl std::fmt::Display for DataKeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl std::fmt::Debug for DataKeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DataKeyId({self})")
    }
}

/// One of an app's data keys. `Debug` shows its number and id only.
///
/// Its bytes stay in one heap allocation, which moving the value does not
/// copy, and are wiped when it is dropped. It is not `Clone`: share it
/// behind an `Arc`.
pub struct DataKey {
    number: u64,
    id: DataKeyId,
    bytes: Box<[u8; KEY_LEN]>,
}

impl DataKey {
    /// A key from its parts. `bytes` is copied: wiping the original is the
    /// caller's.
    #[must_use]
    pub fn new(number: u64, id: DataKeyId, bytes: &[u8; KEY_LEN]) -> Self {
        let mut held = Box::new([0; KEY_LEN]);
        held.copy_from_slice(bytes);
        Self {
            number,
            id,
            bytes: held,
        }
    }

    /// Its number, counted from 0 in each app.
    #[must_use]
    pub const fn number(&self) -> u64 {
        self.number
    }

    /// Its id.
    #[must_use]
    pub const fn id(&self) -> DataKeyId {
        self.id
    }

    fn wipe(&mut self) {
        self.bytes.zeroize();
    }

    /// The key of the one object sealed with `salt`.
    fn object_key(&self, salt: &[u8; SALT_LEN]) -> Result<LessSafeKey, SealedError> {
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(self.bytes.as_slice());
        let okm = prk
            .expand(&[KEY_INFO], &AES_256_GCM)
            .map_err(|_| SealedError::Cipher)?; // 32 bytes: within HKDF's limit
        Ok(LessSafeKey::new(UnboundKey::from(okm)))
    }
}

impl Drop for DataKey {
    fn drop(&mut self) {
        self.wipe();
    }
}

impl std::fmt::Debug for DataKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataKey")
            .field("number", &self.number)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// What an object is sealed as: its app, and its key relative to the app's
/// state root. The bucket prefix is left out, so that a history restores
/// under another one unchanged.
///
/// Built from what the caller asked for, never from where the bytes were
/// read: an archive and a scratch store keep them under other keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectName {
    tenant: String,
    app: String,
    key: String,
}

impl ObjectName {
    /// History object `object` (`wal/...` or `snapshot/...`) of the actor
    /// of `class` whose encoded name (`wasmkeep_storage::encode_segment`)
    /// is `encoded`, in the app of `root`.
    #[must_use]
    pub fn history(root: &StateRoot, class: &str, encoded: &str, object: &str) -> Self {
        Self::of(
            root,
            Family::History,
            &format!("{class}/{encoded}/{object}"),
        )
    }

    /// The staged object of an `actor restore`, `tail` being its key under
    /// the app's `restores/`.
    #[must_use]
    pub fn staged(root: &StateRoot, tail: &str) -> Self {
        Self::of(root, Family::Restores, tail)
    }

    fn of(root: &StateRoot, family: Family, tail: &str) -> Self {
        Self {
            tenant: root.tenant().to_owned(),
            app: root.app().to_owned(),
            key: format!("{}/{tail}", family.folder()),
        }
    }

    /// The associated data, each field after its length as 4 big-endian
    /// bytes.
    fn associated_data(&self, number: u64, id: DataKeyId) -> Vec<u8> {
        let mut data = Vec::new();
        for field in [
            FORMAT.as_bytes(),
            self.tenant.as_bytes(),
            self.app.as_bytes(),
            self.key.as_bytes(),
            &number.to_be_bytes(),
            &id.0,
        ] {
            // Never cut: a bucket key has at most 1,024 bytes.
            data.extend_from_slice(&(field.len() as u32).to_be_bytes());
            data.extend_from_slice(field);
        }
        data
    }
}

/// An object's form, by its first bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    /// An LTX file, not sealed.
    Plain,
    /// Sealed.
    Sealed {
        /// The data key number it names.
        number: u64,
        /// The data key id it names.
        id: DataKeyId,
    },
}

/// What [`open`] found. `Debug` shows lengths, never contents.
#[derive(Clone, PartialEq, Eq)]
pub enum Opened {
    /// The object starts as an LTX file, and is returned as it was: nothing
    /// proves who wrote it. Whether the app still takes one is the caller's
    /// to decide.
    Plain(Vec<u8>),
    /// The object was sealed, and opened.
    Sealed {
        /// The number of the data key it was sealed under.
        number: u64,
        /// The LTX file.
        ltx: Vec<u8>,
    },
}

impl std::fmt::Debug for Opened {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain(ltx) => f.debug_struct("Plain").field("len", &ltx.len()).finish(),
            Self::Sealed { number, ltx } => f
                .debug_struct("Sealed")
                .field("number", number)
                .field("len", &ltx.len())
                .finish(),
        }
    }
}

/// The form and data key of an object, from its first [`PEEK_LEN`] bytes
/// or more. It needs no key, so it proves nothing: [`open`] does.
///
/// # Errors
/// [`SealedError::Unknown`], [`SealedError::LaterForm`], and
/// [`SealedError::CutShort`] for a sealed object with fewer bytes.
pub fn peek(first: &[u8]) -> Result<Form, SealedError> {
    if first.starts_with(ltx::MAGIC) {
        return Ok(Form::Plain);
    }
    let rest = first.strip_prefix(MAGIC).ok_or(SealedError::Unknown)?;
    let cut = || SealedError::CutShort(first.len() as u64);
    let (&form, rest) = rest.split_first().ok_or_else(cut)?;
    if form != FORM {
        return Err(SealedError::LaterForm(form));
    }
    let (number, rest) = rest.split_first_chunk().ok_or_else(cut)?;
    let (id, _) = rest.split_first_chunk().ok_or_else(cut)?;
    Ok(Form::Sealed {
        number: u64::from_be_bytes(*number),
        id: DataKeyId(*id),
    })
}

/// Seals the LTX file `ltx` as `name` under `key`.
///
/// Sealing twice gives two different objects. Seal once per upload and send
/// those bytes at every attempt: a landed first attempt is recognized by
/// its bytes.
///
/// The buffer is sealed in place. It is reallocated once if it has less
/// than [`OVERHEAD`] of spare capacity.
///
/// # Errors
/// [`SealedError::NotLtx`], [`SealedError::TooLong`] (over
/// [`MAX_LTX_LEN`]), [`SealedError::Random`].
pub fn seal(key: &DataKey, name: &ObjectName, ltx: Vec<u8>) -> Result<Vec<u8>, SealedError> {
    let salt = ring::rand::generate::<[u8; SALT_LEN]>(&SystemRandom::new())
        .map_err(|_| SealedError::Random)?
        .expose();
    seal_with_salt(key, name, ltx, &salt)
}

/// [`seal`] with a given salt. Two files sealed with one salt under one data
/// key would give both away: only [`seal`], which has just drawn it, and the
/// known-object test call this.
fn seal_with_salt(
    key: &DataKey,
    name: &ObjectName,
    mut object: Vec<u8>,
    salt: &[u8; SALT_LEN],
) -> Result<Vec<u8>, SealedError> {
    if !object.starts_with(ltx::MAGIC) {
        return Err(SealedError::NotLtx);
    }
    let len = object.len();
    within(len as u64, MAX_LTX_LEN)?;
    let cipher = key.object_key(salt)?;

    object.reserve_exact(OVERHEAD);
    object.resize(len + HEADER_LEN, 0);
    object.copy_within(..len, HEADER_LEN);
    let (header, body) = object.split_at_mut(HEADER_LEN);
    header[..7].copy_from_slice(MAGIC);
    header[7] = FORM;
    header[8..16].copy_from_slice(&key.number.to_be_bytes());
    header[16..PEEK_LEN].copy_from_slice(&key.id.0);
    header[PEEK_LEN..].copy_from_slice(salt);
    let tag = cipher
        .seal_in_place_separate_tag(
            // This key seals nothing else.
            Nonce::assume_unique_for_key([0; NONCE_LEN]),
            Aad::from(name.associated_data(key.number, key.id)),
            body,
        )
        .map_err(|_| SealedError::Cipher)?;
    object.extend_from_slice(tag.as_ref());
    Ok(object)
}

/// Opens `object`, read whole, as `name`, with the one of `keys` its header
/// names. `limit` is the longest LTX file the caller takes; a sealed object
/// may be [`OVERHEAD`] longer.
///
/// The buffer is opened in place, and nothing of an object that does not
/// open is returned. A `Bytes` nobody else holds becomes the `Vec` without
/// another allocation.
///
/// # Errors
/// Every error is a corrupt object or a missing key, never "no object".
/// Without the key it is [`SealedError::NoKey`].
pub fn open<'k>(
    keys: impl IntoIterator<Item = &'k DataKey>,
    name: &ObjectName,
    mut object: Vec<u8>,
    limit: u64,
) -> Result<Opened, SealedError> {
    let len = object.len() as u64;
    let Form::Sealed { number, id } = peek(&object)? else {
        within(len, limit)?;
        return Ok(Opened::Plain(object));
    };
    within(len, limit.min(MAX_LTX_LEN) + OVERHEAD as u64)?;
    if object.len() < OVERHEAD {
        return Err(SealedError::CutShort(len));
    }
    let salt = object[PEEK_LEN..]
        .first_chunk::<SALT_LEN>()
        .ok_or(SealedError::CutShort(len))?;

    let mut held = None;
    let key = keys
        .into_iter()
        .filter(|k| k.number == number)
        .find(|k| {
            held = Some(k.id);
            k.id == id
        })
        .ok_or(match held {
            None => SealedError::NoKey { number, id },
            Some(held) => SealedError::OtherKey {
                number,
                sealed: id,
                held,
            },
        })?;
    let opened = key
        .object_key(salt)?
        // Reads the ciphertext after the header, writes the file from the
        // start of the buffer.
        .open_within(
            Nonce::assume_unique_for_key([0; NONCE_LEN]),
            Aad::from(name.associated_data(number, id)),
            &mut object,
            HEADER_LEN..,
        )
        .map_err(|_| SealedError::Altered)?
        .len();
    object.truncate(opened);
    Ok(Opened::Sealed {
        number,
        ltx: object,
    })
}

fn within(len: u64, limit: u64) -> Result<(), SealedError> {
    if len > limit {
        return Err(SealedError::TooLong { len, limit });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
