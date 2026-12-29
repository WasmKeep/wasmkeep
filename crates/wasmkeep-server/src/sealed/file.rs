//! Sealed files ([ADR 0063](../../../../docs/adr/0063-files-encrypted-in-the-bucket.md),
//! section 2): what an app stores as a file, encrypted and authenticated in chunks, so that
//! a part of it is read and checked without the rest.
//!
//! ```text
//! offset  size  field
//! 0       8     magic "WKSEAL\x00\x02"
//! 8       8     data key number n, big-endian
//! 16      16    data key id
//! 32      32    salt, one per sealing
//! 64      8     size of the file, big-endian
//! 72      2     length d of the details, big-endian
//! 74      d     details, encrypted
//! 74+d    16    their tag
//! 90+d    ...   the file in chunks of 65,536 bytes, encrypted, the last one shorter, each
//!               followed by its 16-byte tag; none for an empty file
//! ```
//!
//! The details are the length of the content type, 2 bytes, big-endian, and the content
//! type, UTF-8. What follows is for later versions: a reader passes over it, so only what
//! may be missed can be put there, and anything else needs a form of its own number. This
//! version writes zeros there, up to a multiple of 64 bytes, so that the length of the
//! details does not tell the type.
//!
//! Every sealing has a key of its own, derived from the data key with its salt. **A salt
//! never repeats with another content, type, size or name:** how it is made to hold is the
//! writer's to choose, and here it is random bytes with all of those through a keyed hash,
//! as for a sealed object ([`super`]). The file is read twice for it, and [`Sealer`] gives
//! no last chunk of a file that changed in between. Under that key each nonce is used once:
//! chunk `i` has `i`, the details have one that no chunk can have. What a tag is bound to is
//! the header up to the details with the file's name, so a chunk opens in its place, in its
//! file, of that size, and nowhere else. The object's length follows from the header: an object of
//! any other length is refused before a chunk of it is asked for.
//!
//! **What a reader takes is the format's to say, not this build's.** Its one limit on a file
//! is the form's, [`LARGEST`]. None of this version on a file, a content type or a name is
//! applied here: a later one may have others.

use bytes::{Bytes, BytesMut};

use ring::digest;

use super::*;

/// The first associated-data field.
const FILE_FORMAT: &str = "wasmkeep-sealed 2";
/// What HKDF derives a file's key for.
const FILE_KEY_INFO: &[u8] = b"wasmkeep-file object 2";
const FILE_FORM: u8 = 2;
/// The largest file of this form: 2^48 bytes.
pub(crate) const LARGEST: u64 = 1 << 48;
/// The details are written to a multiple of this.
const PADDED: usize = 64;
/// Bytes of the file in one chunk: part of the form.
pub(crate) const CHUNK: usize = 64 * 1024;
const SEALED_CHUNK: usize = CHUNK + TAG_LEN;
/// Bytes before the details.
const FIXED: usize = HEADER_LEN + 8 + 2;
/// What to read first of an object: the header with any content type that is written today.
/// [`form`] says when it is longer.
pub const FIRST: usize = 1024;

/// What a file's object is, by its first bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileForm {
    /// Not sealed.
    Plain,
    /// Sealed.
    Sealed {
        /// How long its header is.
        header: usize,
        /// The data key number it names.
        number: u64,
    },
}

/// Whether the object that begins with `first` is a sealed file, and how long its header is.
/// `first` is [`FIRST`] bytes, or the whole object if that is shorter. It needs no key, so it
/// proves nothing.
///
/// # Errors
/// It begins as something sealed and is no sealed file that this version reads. An app can
/// store such bytes itself: the caller says whether they can be a plain file.
pub fn form(first: &[u8]) -> Result<FileForm, SealedError> {
    let Some(rest) = first.strip_prefix(MAGIC) else {
        return Ok(FileForm::Plain);
    };
    let cut = || SealedError::CutShort(first.len() as u64);
    match *rest.first().ok_or_else(cut)? {
        FILE_FORM => {}
        // One line of numbers for both kinds: 1 is state's.
        0 | FORM => return Err(SealedError::NotAFile),
        later => return Err(SealedError::LaterForm(later)),
    }
    let kind = first
        .get(FIXED - 2..)
        .and_then(<[u8]>::first_chunk)
        .ok_or_else(cut)?;
    let header = FIXED + usize::from(u16::from_be_bytes(*kind)) + TAG_LEN;
    let number = first.get(8..).and_then(<[u8]>::first_chunk);
    let number = u64::from_be_bytes(*number.ok_or_else(cut)?);
    Ok(FileForm::Sealed { header, number })
}

/// What a sealed file is sealed under, by its first [`PEEK_LEN`] bytes or more. `None`: it is no
/// sealed file, or is cut short. It needs no key, so it proves nothing.
#[must_use]
pub fn under(first: &[u8]) -> Option<Form> {
    let rest = first.strip_prefix(MAGIC)?.strip_prefix(&[FILE_FORM])?;
    let (number, rest) = rest.split_first_chunk()?;
    let (id, _) = rest.split_first_chunk()?;
    Some(Form::Sealed {
        number: u64::from_be_bytes(*number),
        id: DataKeyId(*id),
    })
}

/// Whether an object that begins so is a sealed file, by its first bytes alone.
#[must_use]
pub fn is_sealed(first: &[u8]) -> bool {
    first
        .strip_prefix(MAGIC)
        .is_some_and(|rest| rest.first() == Some(&FILE_FORM))
}

impl ObjectName {
    /// The app's file `file` of the namespace `namespace` (`<class>/<name id>/<incarnation>`,
    /// or `_front/main/0`), its key as the app gave it, not as a bucket spells it. The epoch
    /// it lies under is not part of it: a restore has another, and keeps the bytes as they
    /// are.
    #[must_use]
    pub fn file(root: &StateRoot, namespace: &str, file: &str) -> Self {
        Self {
            tenant: root.tenant().to_owned(),
            app: root.app().to_owned(),
            key: format!("blobs/{namespace}/{file}"),
            holds: Holds::File,
        }
    }

    /// What every tag of a sealed file is bound to, `header` being that up to the details.
    fn bound(&self, header: &[u8]) -> Vec<u8> {
        let mut data = Vec::new();
        for field in [
            FILE_FORMAT.as_bytes(),
            self.tenant.as_bytes(),
            self.app.as_bytes(),
            self.key.as_bytes(),
            header,
        ] {
            data.extend_from_slice(&(field.len() as u32).to_be_bytes());
            data.extend_from_slice(field);
        }
        data
    }
}

/// The details of a file of content type `kind`.
///
/// # Errors
/// It is longer than their length can say.
fn details(kind: &str) -> Result<Vec<u8>, SealedError> {
    let most = u16::MAX;
    within(kind.len() as u64, u64::from(most) - 2)?;
    let mut details = (kind.len() as u16).to_be_bytes().to_vec();
    details.extend_from_slice(kind.as_bytes());
    let padded = details.len().next_multiple_of(PADDED);
    details.resize(padded.min(most.into()), 0);
    Ok(details)
}

/// The content type in `details`, if they are of this form.
fn kind_of(details: &[u8]) -> Option<&str> {
    let (len, rest) = details.split_first_chunk()?;
    std::str::from_utf8(rest.get(..usize::from(u16::from_be_bytes(*len)))?).ok()
}

/// The header up to the details, `details` being their length.
fn header(key: &DataKey, salt: &[u8; SALT_LEN], size: u64, details: usize) -> Vec<u8> {
    let mut header = Vec::with_capacity(FIXED + details + TAG_LEN);
    header.extend_from_slice(MAGIC);
    header.push(FILE_FORM);
    header.extend_from_slice(&key.number.to_be_bytes());
    header.extend_from_slice(&key.id.0);
    header.extend_from_slice(salt);
    header.extend_from_slice(&size.to_be_bytes());
    header.extend_from_slice(&(details as u16).to_be_bytes());
    header
}

fn file_key(key: &DataKey, salt: &[u8; SALT_LEN]) -> Result<LessSafeKey, SealedError> {
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(key.bytes.as_slice());
    let okm = prk
        .expand(&[FILE_KEY_INFO], &AES_256_GCM)
        .map_err(|_| SealedError::Cipher)?;
    Ok(LessSafeKey::new(UnboundKey::from(okm)))
}

/// The details' nonce: its first four bytes are 1, and 0 in every chunk's.
fn details_nonce() -> Nonce {
    let mut nonce = [0; NONCE_LEN];
    nonce[3] = 1;
    Nonce::assume_unique_for_key(nonce)
}

fn chunk_nonce(chunk: u64) -> Nonce {
    let mut nonce = [0; NONCE_LEN];
    nonce[4..].copy_from_slice(&chunk.to_be_bytes());
    Nonce::assume_unique_for_key(nonce)
}

/// How long the object of a file of `size` bytes is, its header being `header` long.
/// `size` is [`LARGEST`] at most.
const fn object_len(size: u64, header: u64) -> u64 {
    header + size + size.div_ceil(CHUNK as u64) * TAG_LEN as u64
}

/// The largest file of content type `kind` whose object is `most` bytes long at most: what
/// a writer refuses more than.
pub(crate) fn largest_in(kind: &str, most: u64) -> u64 {
    let header =
        (FIXED + TAG_LEN + details(kind).map_or(usize::from(u16::MAX), |d| d.len())) as u64;
    let room = most.saturating_sub(header);
    let (whole, rest) = (room / SEALED_CHUNK as u64, room % SEALED_CHUNK as u64);
    (whole * CHUNK as u64 + rest.saturating_sub(TAG_LEN as u64)).min(LARGEST)
}

/// How long chunk `chunk` of a file of `size` bytes is, without its tag.
fn chunk_len(size: u64, chunk: u64) -> usize {
    let at = chunk.saturating_mul(CHUNK as u64);
    size.saturating_sub(at).min(CHUNK as u64) as usize
}

/// A sealing that has yet to read the file once: for the salt, which has it in it.
pub(crate) struct Salting<'k> {
    key: &'k DataKey,
    name: ObjectName,
    details: Vec<u8>,
    size: u64,
    read: u64,
    mac: hmac::Context,
    content: digest::Context,
}

impl std::fmt::Debug for Salting<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Salting")
            .field("size", &self.size)
            .field("read", &self.read)
            .finish_non_exhaustive()
    }
}

impl<'k> Salting<'k> {
    /// Begins to seal a file of `size` bytes and content type `kind` as `name`.
    ///
    /// # Errors
    /// `name` is not a file's, the type is over 65,533 bytes, or there is no randomness.
    pub(crate) fn new(
        key: &'k DataKey,
        name: ObjectName,
        kind: &str,
        size: u64,
    ) -> Result<Self, SealedError> {
        Self::with_random(key, name, kind, size, &draw()?)
    }

    fn with_random(
        key: &'k DataKey,
        name: ObjectName,
        kind: &str,
        size: u64,
        random: &[u8; SALT_LEN],
    ) -> Result<Self, SealedError> {
        if name.holds != Holds::File {
            return Err(SealedError::NotAFile);
        }
        let details = details(kind)?;
        within(size, LARGEST)?;
        let mut mac = hmac::Context::with_key(&key.mac_key(SALT_INFO)?);
        // Everything that is encrypted under the key that the salt gives.
        let bound = name.bound(&header(key, &[0; SALT_LEN], size, details.len()));
        for field in [random.as_slice(), &bound, &details] {
            mac.update(&(field.len() as u64).to_be_bytes());
            mac.update(field);
        }
        Ok(Self {
            key,
            name,
            details,
            size,
            read: 0,
            mac,
            content: digest::Context::new(&digest::SHA256),
        })
    }

    /// The next bytes of the file, however they are cut.
    pub(crate) fn read(&mut self, bytes: &[u8]) {
        self.read = self.read.saturating_add(bytes.len() as u64);
        self.content.update(bytes);
    }

    /// The file was read to its end.
    ///
    /// # Errors
    /// It was not of the size that was said.
    pub(crate) fn finish(mut self) -> Result<Sealer, SealedError> {
        if self.read != self.size {
            return Err(SealedError::OtherSize {
                said: self.size,
                read: self.read,
            });
        }
        let content = self.content.finish();
        self.mac
            .update(&(content.as_ref().len() as u64).to_be_bytes());
        self.mac.update(content.as_ref());
        let salt = self.mac.sign();
        let salt = salt.as_ref().try_into().map_err(|_| SealedError::Cipher)?;
        let sealer = Sealer::with_salt(self.key, &self.name, self.details, self.size, &salt)?;
        Ok(Sealer {
            salted: Some(content),
            ..sealer
        })
    }
}

/// Seals the chunks of one file, each once and in order. Not `Clone`: what one sealing
/// gives is kept by whoever sends it again.
pub(crate) struct Sealer {
    cipher: LessSafeKey,
    bound: Vec<u8>,
    header: Vec<u8>,
    size: u64,
    next: u64,
    /// The SHA-256 of the file that the salt was made for; none where a test gives the salt.
    salted: Option<digest::Digest>,
    /// That of the chunks so far.
    content: digest::Context,
}

impl std::fmt::Debug for Sealer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealer")
            .field("size", &self.size)
            .field("next", &self.next)
            .finish_non_exhaustive()
    }
}

impl Sealer {
    /// Two files sealed with one salt under one data key would give both away: only
    /// [`Salting::finish`] and the test of the known files call this.
    fn with_salt(
        key: &DataKey,
        name: &ObjectName,
        mut details: Vec<u8>,
        size: u64,
        salt: &[u8; SALT_LEN],
    ) -> Result<Self, SealedError> {
        let cipher = file_key(key, salt)?;
        let mut header = header(key, salt, size, details.len());
        let bound = name.bound(&header);
        let tag = cipher
            .seal_in_place_separate_tag(details_nonce(), Aad::from(&bound), &mut details)
            .map_err(|_| SealedError::Cipher)?;
        header.extend_from_slice(&details);
        header.extend_from_slice(tag.as_ref());
        Ok(Self {
            cipher,
            bound,
            header,
            size,
            next: 0,
            salted: None,
            content: digest::Context::new(&digest::SHA256),
        })
    }

    /// What the object begins with.
    pub(crate) fn header(&self) -> &[u8] {
        &self.header
    }

    /// How long the object is.
    pub(crate) fn object_len(&self) -> u64 {
        object_len(self.size, self.header.len() as u64)
    }

    /// How long the next chunk of the file is: 0 once all are sealed.
    pub(crate) fn next_len(&self) -> usize {
        chunk_len(self.size, self.next)
    }

    /// Seals the next chunk, of [`Self::next_len`] bytes, and adds it to `object`.
    ///
    /// # Errors
    /// It has another length; or it is the last one, and the file is not the one that the salt
    /// was made for. Such an object must not be completed: another file may have this salt.
    pub(crate) fn chunk(&mut self, plain: &[u8], object: &mut Vec<u8>) -> Result<(), SealedError> {
        if plain.is_empty() || plain.len() != self.next_len() {
            return Err(SealedError::OtherSize {
                said: self.next_len() as u64,
                read: plain.len() as u64,
            });
        }
        let nonce = chunk_nonce(self.next);
        // Never this one again, whatever happens below.
        self.next += 1;
        self.content.update(plain);
        if self.next_len() == 0
            && let Some(salted) = &self.salted
            && salted.as_ref() != self.content.clone().finish().as_ref()
        {
            return Err(SealedError::Changed);
        }
        let at = object.len();
        object.reserve(plain.len() + TAG_LEN);
        object.extend_from_slice(plain);
        let tag = self.cipher.seal_in_place_separate_tag(
            nonce,
            Aad::from(&self.bound),
            &mut object[at..],
        );
        match tag {
            Ok(tag) => {
                object.extend_from_slice(tag.as_ref());
                Ok(())
            }
            Err(_) => {
                object.truncate(at);
                Err(SealedError::Cipher)
            }
        }
    }
}

/// Seals a file that is in memory.
///
/// # Errors
/// As [`Salting::new`].
pub fn seal_file(
    key: &DataKey,
    name: &ObjectName,
    kind: &str,
    file: &[u8],
) -> Result<Vec<u8>, SealedError> {
    let mut salting = Salting::new(key, name.clone(), kind, file.len() as u64)?;
    salting.read(file);
    let mut sealer = salting.finish()?;
    let mut object = Vec::with_capacity(sealer.object_len() as usize);
    object.extend_from_slice(sealer.header());
    for chunk in file.chunks(CHUNK) {
        sealer.chunk(chunk, &mut object)?;
    }
    Ok(object)
}

/// A sealed file whose header was opened: its size and type are true.
pub struct SealedFile {
    cipher: LessSafeKey,
    bound: Vec<u8>,
    header: u64,
    size: u64,
    kind: String,
    number: u64,
}

impl std::fmt::Debug for SealedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedFile")
            .field("size", &self.size)
            .field("number", &self.number)
            .finish_non_exhaustive()
    }
}

/// The bytes to read of an object for a range of its file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Span {
    /// Of the object, never empty.
    pub object: std::ops::Range<u64>,
    chunk: u64,
    /// What to leave out of the first chunk.
    skip: usize,
    /// What to give out in all.
    take: u64,
}

impl SealedFile {
    /// Opens the header of an object of `len` bytes as `name`, with the one of `keys` that it
    /// names. `first` begins with the whole header ([`form`]). `oldest` is the lowest number of
    /// a data key that the app's files may be sealed under.
    ///
    /// The header and the chunks come by two requests. If the object changed in between they
    /// are of two objects, and that is [`SealedError::Altered`] too: the second request asks
    /// for the version of the first, by its `ETag`, and where a store does not keep to that
    /// both are read again before it is said.
    ///
    /// # Errors
    /// It is not the file `name`, was altered, is under a number that is not taken any more,
    /// or is not as long as it says. Without the key it is [`SealedError::NoKey`].
    pub fn open<'k>(
        keys: impl IntoIterator<Item = &'k DataKey>,
        name: &ObjectName,
        first: &[u8],
        len: u64,
        oldest: u64,
    ) -> Result<Self, SealedError> {
        if name.holds != Holds::File {
            return Err(SealedError::NotAFile);
        }
        let FileForm::Sealed { header, .. } = form(first)? else {
            return Err(SealedError::NotSealed);
        };
        let cut = || SealedError::CutShort(len.min(first.len() as u64));
        let (text, details) = first
            .get(..header)
            .and_then(|h| h.split_at_checked(FIXED))
            .ok_or_else(cut)?;
        let mut details = details.to_vec();
        // All within `text`, which is at least `FIXED` long.
        let field = |at: usize| text.get(at..).and_then(<[u8]>::first_chunk);
        let number = u64::from_be_bytes(*field(8).ok_or_else(cut)?);
        let size = u64::from_be_bytes(*field(HEADER_LEN).ok_or_else(cut)?);
        let id = DataKeyId(
            *text
                .get(16..)
                .and_then(<[u8]>::first_chunk)
                .ok_or_else(cut)?,
        );
        let salt = text
            .get(PEEK_LEN..)
            .and_then(<[u8]>::first_chunk)
            .ok_or_else(cut)?;
        if number < oldest {
            return Err(SealedError::NoLongerTaken { number, oldest });
        }
        let cipher = file_key(held(keys, number, id)?, salt)?;
        let bound = name.bound(text);
        let details = cipher
            .open_in_place(details_nonce(), Aad::from(&bound), &mut details)
            .map_err(|_| SealedError::Altered)?;
        // From here on the header is what was sealed.
        let kind = kind_of(details).ok_or(SealedError::NoDetails)?.to_owned();
        within(size, LARGEST)?;
        let says = object_len(size, header as u64);
        match len.cmp(&says) {
            std::cmp::Ordering::Less => return Err(SealedError::CutShort(len)),
            std::cmp::Ordering::Greater => return Err(SealedError::Altered),
            std::cmp::Ordering::Equal => {}
        }
        Ok(Self {
            cipher,
            bound,
            header: header as u64,
            size,
            kind,
            number,
        })
    }

    /// The file's size.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The file's content type.
    pub(crate) fn kind(&self) -> &str {
        &self.kind
    }

    /// The data key it is sealed under.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// What to read for the bytes `[start, start + length)` of the file: whole chunks.
    /// `None`: nothing, since none are asked for.
    ///
    /// # Errors
    /// They are not all in the file.
    pub fn span(&self, start: u64, length: u64) -> Result<Option<Span>, SealedError> {
        let end = start.checked_add(length).filter(|end| *end <= self.size);
        let Some(end) = end else {
            return Err(SealedError::Outside { size: self.size });
        };
        if length == 0 {
            return Ok(None);
        }
        let (chunk, last) = (start / CHUNK as u64, (end - 1) / CHUNK as u64);
        // Within the object's length, which was checked.
        let at = |chunk: u64| self.header + chunk * SEALED_CHUNK as u64;
        let ends = at(last) + (chunk_len(self.size, last) + TAG_LEN) as u64;
        Ok(Some(Span {
            object: at(chunk)..ends,
            chunk,
            skip: (start % CHUNK as u64) as usize,
            take: length,
        }))
    }

    /// Opens the chunks of `span`.
    pub fn read(self, span: Span) -> Opening {
        Opening {
            file: self,
            chunk: span.chunk,
            skip: span.skip,
            left: span.take,
            coming: Bytes::new(),
            held: BytesMut::new(),
        }
    }
}

/// Opens the chunks of a sealed file as they come, however they are cut, and gives out
/// nothing that was not checked. It holds one chunk, beside what it was given.
#[derive(Debug)]
pub struct Opening {
    file: SealedFile,
    chunk: u64,
    skip: usize,
    left: u64,
    coming: Bytes,
    held: BytesMut,
}

impl Opening {
    /// The next bytes of the object. Taken only once [`Self::next`] gave `None` for those
    /// before.
    pub fn push(&mut self, bytes: Bytes) {
        debug_assert!(self.coming.is_empty(), "bytes that were not looked at");
        self.coming = bytes;
    }

    /// The next bytes of the file; `None`: more of the object is needed, or all was given.
    /// Asked once more after the last ones, it says whether the store sent more than that; and
    /// [`Self::end`], once it sends nothing more, whether it sent less.
    ///
    /// # Errors
    /// The chunk is not the one that belongs there. Nothing more is given then.
    #[allow(clippy::should_implement_trait)] // None asks for more input.
    pub fn next(&mut self) -> Result<Option<Bytes>, SealedError> {
        if self.left == 0 {
            // The object has more than was asked for.
            return if self.coming.is_empty() && self.held.is_empty() {
                Ok(None)
            } else {
                Err(SealedError::Altered)
            };
        }
        let whole = chunk_len(self.file.size, self.chunk) + TAG_LEN;
        let more = self.coming.len().min(whole - self.held.len());
        self.held.reserve(whole - self.held.len());
        self.held.extend_from_slice(&self.coming.split_to(more));
        if self.held.len() < whole {
            return Ok(None);
        }
        let mut chunk = std::mem::take(&mut self.held);
        let opened = self.file.cipher.open_in_place(
            chunk_nonce(self.chunk),
            Aad::from(&self.file.bound),
            &mut chunk,
        );
        let len = opened.map_err(|_| SealedError::Altered)?.len();
        chunk.truncate(len);
        let mut chunk = chunk.freeze().split_off(self.skip);
        if self.left < chunk.len() as u64 {
            chunk.truncate(self.left as usize);
        }
        self.skip = 0;
        self.chunk += 1;
        self.left -= chunk.len() as u64;
        Ok(Some(chunk))
    }

    /// The object has no more bytes.
    ///
    /// # Errors
    /// Some were still to come.
    pub fn end(&self) -> Result<(), SealedError> {
        if self.left == 0 {
            return Ok(());
        }
        let at = self.chunk * SEALED_CHUNK as u64 + self.held.len() as u64;
        Err(SealedError::CutShort(self.file.header + at))
    }
}

#[cfg(test)]
mod tests;
