//! Sealed history objects ([ADR 0051](../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 3): an LTX file encrypted and authenticated with AES-256-GCM.
//!
//! ```text
//! offset  size  field
//! 0       8     magic "WKSEAL\x00\x01" (never "LTX1")
//! 8       8     data key number n, big-endian
//! 16      16    data key id
//! 32      32    salt, one per sealing
//! 64      ...   ciphertext of the LTX bytes, then the 16-byte tag
//! ```
//!
//! AES-GCM loses everything when a key and nonce pair repeats, so none may:
//! each sealing has a salt of its own, derives its own key from the data key
//! with it (HKDF-SHA256), and uses that key once, with a nonce of zeros. The
//! salt is 32 random bytes, the object's name and its content, through a
//! keyed hash: should a machine draw the same bytes twice (one started again
//! from a snapshot of its memory can), only the same file sealed under the
//! same name gets the same key, and that is the same object. [`seal`] is the
//! only way in and takes neither salt nor randomness.
//!
//! The object's name is associated data, always given by the caller, never
//! taken from where the bytes were read: an object opens only as the object
//! it was sealed as. Both ways work in the buffer they are given, so the
//! largest snapshot is not held twice. Nothing here logs, and no error or
//! `Debug` shows a key or a byte of a file.
//!
//! A node seals what it writes through `cluster::sealing`, once an app can be
//! sealed.

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::rand::SystemRandom;
use ring::{hkdf, hmac};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_storage::ltx;
use zeroize::Zeroizing;

// Nothing reads or writes a sealed file yet.
#[cfg_attr(not(test), expect(dead_code))]
pub(crate) mod file;

/// The first associated-data field: the form's name in the gate table.
const FORMAT: &str = "wasmkeep-sealed 1";
/// What HKDF derives an object's key for.
const KEY_INFO: &[u8] = b"wasmkeep-state object 1";
/// What HKDF derives the key that makes salts for. The opener never needs
/// it: how a salt is made is not part of the format.
const SALT_INFO: &[u8] = b"wasmkeep-state salt 1";
/// The salt HKDF takes for every key derived from a data key but an
/// object's, which has the object's.
const MAC_SALT: &[u8] = b"wasmkeep-state";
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
    /// A plain LTX file, for a caller that takes only sealed objects.
    #[error("a plain LTX file, where only sealed objects are taken")]
    NotSealed,
    /// Sealed, or to be sealed, as something that is not an app's file.
    #[error("sealed, and not as a file")]
    NotAFile,
    /// The file is not as long as was said when its sealing began.
    #[error("{read} bytes, where {said} were said")]
    OtherSize {
        /// What was said.
        said: u64,
        /// What came.
        read: u64,
    },
    /// The file was another when it was sealed than when it was looked at before.
    #[error("the file changed while it was sealed: it is not stored")]
    Changed,
    /// Sealed under a data key that the app takes no more.
    #[error("sealed under data key {number}, and the app takes {oldest} at least")]
    NoLongerTaken {
        /// The data key number the object names.
        number: u64,
        /// The lowest that is taken.
        oldest: u64,
    },
    /// Sealed with a key of the app, and what it says of itself is not of its form.
    #[error("sealed as a file by something that does not keep to its form")]
    NoDetails,
    /// A part of a file was asked for that is not in it.
    #[error("not in the file, which has {size} bytes")]
    Outside {
        /// The file's size.
        size: u64,
    },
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

/// A file that was not sealed, given back as it came. `Debug` shows its
/// length only.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[error("{error}")]
pub struct SealFailed {
    /// Why.
    pub error: SealedError,
    /// The file.
    pub ltx: Vec<u8>,
}

impl std::fmt::Debug for SealFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealFailed")
            .field("error", &self.error)
            .field("len", &self.ltx.len())
            .finish()
    }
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
/// copy, and that allocation is wiped when it is dropped. What `ring` copies
/// or derives while it uses the key is not. It is not `Clone`: share it
/// behind an `Arc`.
///
/// It is only ever input to HKDF, each use with a label of its own.
pub struct DataKey {
    number: u64,
    id: DataKeyId,
    bytes: Box<Zeroizing<[u8; KEY_LEN]>>,
    drawn_ms: u64,
}

impl DataKey {
    /// A key from its parts. `bytes` is copied: wiping the original is the
    /// caller's.
    #[must_use]
    pub fn new(number: u64, id: DataKeyId, bytes: &[u8; KEY_LEN]) -> Self {
        let mut held = Box::new(Zeroizing::new([0; KEY_LEN]));
        held.copy_from_slice(bytes);
        Self {
            number,
            id,
            bytes: held,
            drawn_ms: 0,
        }
    }

    /// The same, drawn at `ms` (Unix ms, by the clock of the machine that did).
    #[must_use]
    pub(crate) fn drawn_at(mut self, ms: u64) -> Self {
        self.drawn_ms = ms;
        self
    }

    /// When it was drawn; 0: not known.
    pub(crate) const fn drawn_ms(&self) -> u64 {
        self.drawn_ms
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

    /// The HMAC-SHA256 key for the one use that `info` names.
    pub(crate) fn mac_key(&self, info: &[u8]) -> Result<hmac::Key, SealedError> {
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, MAC_SALT).extract(self.bytes.as_slice());
        prk.expand(&[info], hmac::HMAC_SHA256)
            .map(hmac::Key::from)
            .map_err(|_| SealedError::Cipher)
    }

    /// The salt of one sealing: HMAC-SHA256, under a key derived for it
    /// alone, of the random bytes, the associated data and the file, each
    /// after its length as 8 big-endian bytes.
    fn salt(
        &self,
        random: &[u8; SALT_LEN],
        associated: &[u8],
        ltx: &[u8],
    ) -> Result<[u8; SALT_LEN], SealedError> {
        let mut mac = hmac::Context::with_key(&self.mac_key(SALT_INFO)?);
        for field in [random.as_slice(), associated, ltx] {
            mac.update(&(field.len() as u64).to_be_bytes());
            mac.update(field);
        }
        mac.sign()
            .as_ref()
            .try_into()
            .map_err(|_| SealedError::Cipher)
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
    holds: Holds,
}

/// What an object holds, for a caller that would seal something else as it: the name says
/// it, and each kind of object has names that no other has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// An LTX file.
    Ltx,
    /// What a command asks a node, or what that answers ([`crate::asks`]).
    Words,
    /// An app's file ([`file`]).
    File,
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

    /// The call in the request `id` of a command ([`crate::asks`]). No name of an answer,
    /// nor of an object under the app's state root, is the same.
    #[must_use]
    pub fn asked(root: &StateRoot, id: &str) -> Self {
        Self::words(root, format!("control/asks/{id}/request"))
    }

    /// What `node` answers to the request `id`.
    #[must_use]
    pub fn answered(root: &StateRoot, id: &str, node: &str) -> Self {
        Self::words(root, format!("control/asks/{id}/answer/{node}"))
    }

    fn of(root: &StateRoot, family: Family, tail: &str) -> Self {
        Self {
            tenant: root.tenant().to_owned(),
            app: root.app().to_owned(),
            key: format!("{}/{tail}", family.folder()),
            holds: Holds::Ltx,
        }
    }

    fn words(root: &StateRoot, key: String) -> Self {
        Self {
            tenant: root.tenant().to_owned(),
            app: root.app().to_owned(),
            key,
            holds: Holds::Words,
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

/// Whether [`open`] takes a plain LTX file. Anyone who can write to the
/// bucket can put one there: a caller takes one only while it knows that the
/// app may still have some.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Accept {
    /// Only sealed objects: a plain file is [`SealedError::NotSealed`].
    SealedOnly,
    /// Plain files too: an app that is not sealed, or not yet converted.
    PlainToo,
}

/// What [`open`] found. `Debug` shows lengths, never contents.
#[derive(Clone, PartialEq, Eq)]
pub enum Opened {
    /// The object starts as an LTX file, and is returned as it was: nothing
    /// proves who wrote it. Only with [`Accept::PlainToo`].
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

/// Seals the LTX file `ltx` as `name` under `key`; for a name of [`ObjectName::asked`] or
/// [`ObjectName::answered`], whatever bytes it is given.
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
/// [`MAX_LTX_LEN`]), [`SealedError::Random`]; the file comes back with it.
pub fn seal(key: &DataKey, name: &ObjectName, ltx: Vec<u8>) -> Result<Vec<u8>, SealFailed> {
    match draw() {
        Ok(random) => seal_with_random(key, name, ltx, &random),
        Err(error) => Err(SealFailed { error, ltx }),
    }
}

/// The random part of one sealing's salt.
fn draw() -> Result<[u8; SALT_LEN], SealedError> {
    ring::rand::generate(&SystemRandom::new())
        .map(ring::rand::Random::expose)
        .map_err(|_| SealedError::Random)
}

/// [`seal`] with given random bytes: for it, which has just drawn them, and
/// for the tests of what happens when they repeat.
fn seal_with_random(
    key: &DataKey,
    name: &ObjectName,
    ltx: Vec<u8>,
    random: &[u8; SALT_LEN],
) -> Result<Vec<u8>, SealFailed> {
    let salted = check(name, &ltx)
        .and_then(|()| key.salt(random, &name.associated_data(key.number, key.id), &ltx));
    match salted {
        Ok(salt) => seal_with_salt(key, name, ltx, &salt),
        Err(error) => Err(SealFailed { error, ltx }),
    }
}

/// Whether `ltx` is what may be sealed as `name`.
fn check(name: &ObjectName, ltx: &[u8]) -> Result<(), SealedError> {
    match name.holds {
        Holds::Ltx if !ltx.starts_with(ltx::MAGIC) => return Err(SealedError::NotLtx),
        // Files have a form of their own.
        Holds::File => return Err(SealedError::NotLtx),
        Holds::Ltx | Holds::Words => {}
    }
    within(ltx.len() as u64, MAX_LTX_LEN)
}

/// [`seal`] with a given salt. Two files sealed with one salt under one data
/// key would give both away: only [`seal_with_random`] and the known-object
/// test call this.
fn seal_with_salt(
    key: &DataKey,
    name: &ObjectName,
    mut object: Vec<u8>,
    salt: &[u8; SALT_LEN],
) -> Result<Vec<u8>, SealFailed> {
    let len = object.len();
    let cipher = match check(name, &object).and_then(|()| key.object_key(salt)) {
        Ok(cipher) => cipher,
        Err(error) => return Err(SealFailed { error, ltx: object }),
    };

    object.reserve_exact(OVERHEAD);
    object.resize(len + HEADER_LEN, 0);
    object.copy_within(..len, HEADER_LEN);
    let (header, body) = object.split_at_mut(HEADER_LEN);
    header[..7].copy_from_slice(MAGIC);
    header[7] = FORM;
    header[8..16].copy_from_slice(&key.number.to_be_bytes());
    header[16..PEEK_LEN].copy_from_slice(&key.id.0);
    header[PEEK_LEN..].copy_from_slice(salt);
    let sealed = cipher.seal_in_place_separate_tag(
        // This key seals nothing else.
        Nonce::assume_unique_for_key([0; NONCE_LEN]),
        Aad::from(name.associated_data(key.number, key.id)),
        body,
    );
    let Ok(tag) = sealed else {
        // Refused for its length, before a byte of it changed.
        object.drain(..HEADER_LEN);
        let error = SealedError::Cipher;
        return Err(SealFailed { error, ltx: object });
    };
    object.extend_from_slice(tag.as_ref());
    Ok(object)
}

/// Opens `object`, read whole, as `name`, with the one of `keys` its header
/// names. `limit` is the longest LTX file the caller takes; a sealed object
/// may be [`OVERHEAD`] longer. `accept` says whether a plain file will do.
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
    accept: Accept,
) -> Result<Opened, SealedError> {
    let len = object.len() as u64;
    let Form::Sealed { number, id } = peek(&object)? else {
        if accept == Accept::SealedOnly {
            return Err(SealedError::NotSealed);
        }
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

    let opened = held(keys, number, id)?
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

/// The one of `keys` with this number and id.
fn held<'k>(
    keys: impl IntoIterator<Item = &'k DataKey>,
    number: u64,
    id: DataKeyId,
) -> Result<&'k DataKey, SealedError> {
    let mut other = None;
    let found = keys.into_iter().filter(|k| k.number == number).find(|k| {
        other = Some(k.id);
        k.id == id
    });
    found.ok_or(match other {
        None => SealedError::NoKey { number, id },
        Some(held) => SealedError::OtherKey {
            number,
            sealed: id,
            held,
        },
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
