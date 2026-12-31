//! Secrets sealed in the bucket ([ADR 0016](../../../docs/adr/0016-secrets-in-the-bucket.md)).
//!
//! An app's secrets are one sealed object per change, with its own `seq`:
//! ChaCha20-Poly1305 under a key derived for that app (HKDF-SHA256 from the
//! secrets key, the bucket prefix, tenant and app), with the prefix, tenant,
//! app, `seq` and key id as associated data, so an object opens only at its
//! own place. Nothing here logs or prints a value or a name; errors say what
//! is wrong, never what a secret is.

use std::collections::BTreeMap;
use std::path::Path;

use ring::aead::{Aad, Algorithm, CHACHA20_POLY1305, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf;
use ring::rand::SystemRandom;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

/// The sealed sets.
const SECRETS: Kind = Kind {
    salt: b"wasmkeep-secrets",
    format: "wasmkeep-secrets 1",
    most: MAX_PLAINTEXT,
};
/// Bytes in a secrets key.
pub const KEY_LEN: usize = 32;
/// Largest plaintext accepted (the same limit as an `--env` file).
pub const MAX_PLAINTEXT: usize = crate::env::MAX_FILE as usize;
/// Largest sealed object a node reads: the plaintext in hex, its tag and
/// the header.
pub const MAX_OBJECT: usize = SECRETS.largest();

/// Why secrets could not be loaded, sealed or opened. Never holds a value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretsError {
    /// A key file that is not 64 hex characters (and a newline).
    #[error("{0}: not a secrets key (64 hex characters expected)")]
    BadKey(String),
    /// A key file others can read.
    #[error(
        "{0} is readable by its group or others; it holds the secrets key (chmod 600, or 640 if \
         root owns it, with the server's group; for a secret mounted in a container, \
         `defaultMode: 0440` and `fsGroup` in Kubernetes, or `mode: 0440` and `gid` in Docker \
         Swarm)"
    )]
    KeyFileOpen(String),
    /// Reading or writing a key file failed.
    #[error("{0}")]
    Io(String),
    /// Sealed with a key this node does not hold.
    #[error("sealed with key {0}, which this node does not hold")]
    UnknownKey(String),
    /// Larger than [`MAX_OBJECT`] (or the plaintext than [`MAX_PLAINTEXT`]).
    #[error("too large")]
    TooLarge,
    /// Not a sealed object.
    #[error("not a sealed secrets object")]
    Malformed,
    /// It does not open: altered, or not sealed for this place and `seq`.
    #[error("does not open: altered, or sealed for another app, prefix or seq")]
    Tampered,
    /// The opened plaintext is not a valid set.
    #[error("the opened set is invalid: {0}")]
    BadSet(String),
    /// A connection's URL is refused (ADR 0032, section 9): the binding
    /// and the reason, never a part of the URL.
    #[error("{0}")]
    BadConnection(String),
    /// The system's random generator failed.
    #[error("no randomness available")]
    Random,
}

/// A secrets key and its id. `Debug` shows the id only. The bytes it holds are
/// wiped when it is dropped; the text of its file, and copies, are not.
#[derive(Clone)]
pub struct SecretsKey {
    bytes: Zeroizing<[u8; KEY_LEN]>,
    id: String,
}

impl std::fmt::Debug for SecretsKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretsKey").field("id", &self.id).finish()
    }
}

/// Whether a key file with `mode`, owned by `owner`, may be used: no one
/// else can open it, or its group can read it and root owns it. The second
/// is how a process that is not root is given a file it cannot change, and
/// the only way a secret mounted by Kubernetes reaches one: root owns the
/// file, so with `0400` the process could not open it. Root may use such a
/// file too (`sudo wasmkeep secrets` on a node's key).
#[cfg_attr(not(unix), allow(dead_code))]
fn key_is_private(mode: u32, owner: u32) -> bool {
    match mode & 0o077 {
        0 => true,
        0o040 => owner == 0,
        _ => false,
    }
}

impl SecretsKey {
    fn from_bytes(bytes: [u8; KEY_LEN]) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"wasmkeep-secrets-key-id");
        digest.update(bytes);
        let id = hex(&digest.finalize()[..8]);
        Self {
            bytes: Zeroizing::new(bytes),
            id,
        }
    }

    /// A new key from the system's random generator.
    pub fn generate() -> Result<Self, SecretsError> {
        let bytes = ring::rand::generate::<[u8; KEY_LEN]>(&SystemRandom::new())
            .map_err(|_| SecretsError::Random)?
            .expose();
        Ok(Self::from_bytes(bytes))
    }

    /// A key as a key file holds it: 64 hex characters, then at most one
    /// newline. `shown` names the file in errors.
    pub fn from_text(text: &str, shown: &str) -> Result<Self, SecretsError> {
        let body = text
            .strip_suffix("\r\n")
            .or_else(|| text.strip_suffix('\n'))
            .unwrap_or(text);
        let bytes = unhex(body)
            .and_then(|v| <[u8; KEY_LEN]>::try_from(v).ok())
            .ok_or_else(|| SecretsError::BadKey(shown.to_owned()))?;
        Ok(Self::from_bytes(bytes))
    }

    /// What a key file holds (never logged: only `write_new` uses it).
    fn to_text(&self) -> String {
        format!("{}\n", hex(self.bytes.as_slice()))
    }

    /// Its id: the first 8 bytes of SHA-256("wasmkeep-secrets-key-id" ||
    /// key), in hex. Safe to log.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Whether `other` is the same key, all of it and not its id alone.
    #[must_use]
    pub fn is_same(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }

    /// Reads a key file. One others can open is refused, and one its group
    /// can, but to read root's ([`key_is_private`]).
    pub fn load(path: &Path) -> Result<Self, SecretsError> {
        let shown = path.display().to_string();
        let io = |e: std::io::Error| SecretsError::Io(format!("{shown}: {e}"));
        // Checked on the open file, then read from it: the path cannot be
        // swapped in between, and a FIFO or a device never blocks the
        // start. Symlinks are followed: the target's mode counts (a
        // Kubernetes secret mounted 0644, its default, is refused).
        let (file, meta) = match crate::fds::open_regular(path) {
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
                return Err(SecretsError::BadKey(shown));
            }
            opened => opened.map_err(io)?,
        };
        if meta.len() > 256 {
            return Err(SecretsError::BadKey(shown));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            if !key_is_private(meta.permissions().mode(), meta.uid()) {
                return Err(SecretsError::KeyFileOpen(shown));
            }
        }
        let bytes = crate::fds::read_at_most(file, 256)
            .map_err(io)?
            .ok_or_else(|| SecretsError::BadKey(shown.clone()))?;
        let text = String::from_utf8(bytes).map_err(|_| SecretsError::BadKey(shown.clone()))?;
        Self::from_text(&text, &shown)
    }

    /// Writes a new key file: created exclusively (an existing file is
    /// refused), readable by its owner only.
    pub fn write_new(&self, path: &Path) -> Result<(), SecretsError> {
        use std::io::Write as _;
        let shown = path.display().to_string();
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(path)
            .map_err(|e| SecretsError::Io(format!("{shown}: {e}")))?;
        let written = file
            .write_all(self.to_text().as_bytes())
            .and_then(|()| file.sync_all());
        if let Err(e) = written {
            // A partial file would make every retry fail (`create_new`).
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(SecretsError::Io(format!("{shown}: {e}")));
        }
        Ok(())
    }

    /// The key of `algorithm` for one use of this one at `place`: `salt` and
    /// `label` are that use's own, so that no derived key serves two.
    pub(crate) fn derive(
        &self,
        salt: &[u8],
        label: &str,
        place: &Place<'_>,
        algorithm: &'static Algorithm,
    ) -> Result<LessSafeKey, SecretsError> {
        let mut info = Vec::new();
        push_field(&mut info, label.as_bytes());
        for field in place.fields() {
            push_field(&mut info, field.as_bytes());
        }
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(self.bytes.as_slice());
        let info = [info.as_slice()];
        let okm = prk
            .expand(&info, algorithm)
            .map_err(|_| SecretsError::Malformed)?; // 32 bytes: within HKDF's limit
        Ok(LessSafeKey::new(UnboundKey::from(okm)))
    }

    /// The HMAC-SHA256 key under which this one signs the links to the files of the app at
    /// `place`, when those are encrypted (ADR 0063, "Links"): a use of its own, so that it
    /// serves no other, and no other app.
    pub(crate) fn link_key(&self, place: &Place<'_>) -> Option<ring::hmac::Key> {
        let mut info = Vec::new();
        push_field(&mut info, b"wasmkeep blob links v2");
        for field in place.fields() {
            push_field(&mut info, field.as_bytes());
        }
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, b"wasmkeep-blob-links")
            .extract(self.bytes.as_slice());
        let info = [info.as_slice()];
        // 32 bytes: within HKDF's limit.
        let okm = prk.expand(&info, ring::hmac::HMAC_SHA256).ok()?;
        Some(ring::hmac::Key::from(okm))
    }
}

/// Where an app's sealed objects live: part of their key and associated
/// data, so an object opens nowhere else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Place<'a> {
    prefix: &'a str,
    tenant: &'a str,
    app: &'a str,
}

impl<'a> Place<'a> {
    /// The app `tenant/app` under bucket prefix `prefix` (may be empty).
    /// Slashes around the prefix are ignored, as `AppRef` ignores them:
    /// `prod` and `prod/` are one place.
    pub fn new(prefix: &'a str, tenant: &'a str, app: &'a str) -> Self {
        Self {
            prefix: prefix.trim_matches('/'),
            tenant,
            app,
        }
    }

    /// The prefix, the tenant and the app.
    pub(crate) fn fields(&self) -> [&'a str; 3] {
        [self.prefix, self.tenant, self.app]
    }
}

/// An object's name under `secrets/`: zero-padded hex, so a listing is in
/// `seq` order.
pub fn object_name(seq: u64) -> String {
    format!("{seq:016x}")
}

/// The `seq` an object name stands for.
pub fn parse_object_name(name: &str) -> Option<u64> {
    (name.len() == 16 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| u64::from_str_radix(name, 16).ok())
        .flatten()
}

/// One kind of sealed object in the form of ADR 0016. Each derives keys of its own.
pub(crate) struct Kind {
    /// The salt of the key derivation.
    pub(crate) salt: &'static [u8],
    /// The first line of an object, and the start of the associated data and of the key
    /// derivation's info.
    pub(crate) format: &'static str,
    /// The largest plaintext.
    pub(crate) most: usize,
}

impl Kind {
    /// The largest object: the plaintext in hex, its tag and the header.
    pub(crate) const fn largest(&self) -> usize {
        self.most * 2 + 256
    }

    fn key(&self, key: &SecretsKey, place: &Place<'_>) -> Result<LessSafeKey, SecretsError> {
        key.derive(self.salt, self.format, place, &CHACHA20_POLY1305)
    }

    fn associated_data(&self, place: &Place<'_>, name: &str, key_id: &str) -> Vec<u8> {
        let mut ad = Vec::new();
        push_field(&mut ad, self.format.as_bytes());
        for field in place.fields().into_iter().chain([name, key_id]) {
            push_field(&mut ad, field.as_bytes());
        }
        ad
    }

    /// Seals `plain` as the object `name` of the app at `place`: it opens under no other name.
    pub(crate) fn seal(
        &self,
        key: &SecretsKey,
        place: &Place<'_>,
        name: &str,
        plain: &[u8],
    ) -> Result<Vec<u8>, SecretsError> {
        let nonce = ring::rand::generate::<[u8; NONCE_LEN]>(&SystemRandom::new())
            .map_err(|_| SecretsError::Random)?
            .expose();
        self.seal_with_nonce(key, place, name, plain, nonce)
    }

    /// [`Self::seal`] with a given nonce, for tests of the format: two objects sealed with one
    /// nonce would both be lost.
    pub(crate) fn seal_with_nonce(
        &self,
        key: &SecretsKey,
        place: &Place<'_>,
        name: &str,
        plain: &[u8],
        nonce: [u8; NONCE_LEN],
    ) -> Result<Vec<u8>, SecretsError> {
        if plain.len() > self.most {
            return Err(SecretsError::TooLarge);
        }
        // Room for the tag from the start: a buffer that grows leaves a copy behind.
        let room = plain.len() + CHACHA20_POLY1305.tag_len();
        let mut data = Zeroizing::new(Vec::with_capacity(room));
        data.extend_from_slice(plain);
        let ad = self.associated_data(place, name, key.id());
        self.key(key, place)?
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(ad),
                &mut *data,
            )
            .map_err(|_| SecretsError::TooLarge)?;
        let (format, id) = (self.format, key.id());
        Ok(format!("{format}\n{id}\n{}\n{}\n", hex(&nonce), hex(&data)).into_bytes())
    }

    /// The plaintext of the object `name` of the app at `place`, opened with whichever of
    /// `keys` it was sealed with.
    pub(crate) fn open(
        &self,
        keys: &[SecretsKey],
        place: &Place<'_>,
        name: &str,
        object: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, SecretsError> {
        let (key_id, nonce, sealed) = self.parse(object)?;
        let key = keys
            .iter()
            .find(|k| k.id() == key_id)
            .ok_or_else(|| SecretsError::UnknownKey(key_id.to_owned()))?;
        let ad = self.associated_data(place, name, key_id);
        // It becomes the plaintext where it is.
        let mut data = Zeroizing::new(sealed);
        let opened = self
            .key(key, place)?
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(ad),
                data.as_mut_slice(),
            )
            .map_err(|_| SecretsError::Tampered)?
            .len();
        data.truncate(opened);
        Ok(data)
    }

    /// The id of the key that `object` was sealed with, without opening it.
    pub(crate) fn sealed_with<'a>(&self, object: &'a [u8]) -> Result<&'a str, SecretsError> {
        Ok(self.parse(object)?.0)
    }

    /// The key id, the nonce, and the ciphertext with its tag.
    fn parse<'a>(
        &self,
        object: &'a [u8],
    ) -> Result<(&'a str, [u8; NONCE_LEN], Vec<u8>), SecretsError> {
        if object.len() > self.largest() {
            return Err(SecretsError::TooLarge);
        }
        let text = std::str::from_utf8(object).map_err(|_| SecretsError::Malformed)?;
        let body = text.strip_suffix('\n').ok_or(SecretsError::Malformed)?;
        let mut lines = body.split('\n');
        let (Some(format), Some(key_id), Some(nonce), Some(sealed), None) = (
            lines.next(),
            lines.next(),
            lines.next(),
            lines.next(),
            lines.next(),
        ) else {
            return Err(SecretsError::Malformed);
        };
        if format != self.format || key_id.len() != 16 || unhex(key_id).is_none() {
            return Err(SecretsError::Malformed);
        }
        let nonce = unhex(nonce)
            .and_then(|v| <[u8; NONCE_LEN]>::try_from(v).ok())
            .ok_or(SecretsError::Malformed)?;
        let sealed = unhex(sealed).ok_or(SecretsError::Malformed)?;
        if sealed.len() < CHACHA20_POLY1305.tag_len() {
            return Err(SecretsError::Malformed);
        }
        Ok((key_id, nonce, sealed))
    }
}

/// Seals `set` as object `seq` of the app at `place`.
pub fn seal(
    key: &SecretsKey,
    place: &Place<'_>,
    seq: u64,
    set: &SecretSet,
) -> Result<Vec<u8>, SecretsError> {
    let plain = Zeroizing::new(set.encode());
    SECRETS.seal(key, place, &object_name(seq), &plain)
}

/// The key id an object was sealed with, without opening it.
pub fn sealed_with(object: &[u8]) -> Result<String, SecretsError> {
    SECRETS.sealed_with(object).map(str::to_owned)
}

/// Opens object `seq` of the app at `place` with whichever of `keys` it
/// was sealed with.
pub fn open(
    keys: &[SecretsKey],
    place: &Place<'_>,
    seq: u64,
    object: &[u8],
) -> Result<SecretSet, SecretsError> {
    let plain = SECRETS.open(keys, place, &object_name(seq), object)?;
    SecretSet::decode(&plain)
}

/// An app's secrets: each class's names and values. `Debug` shows how many
/// each class has, never a name or a value.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretSet {
    classes: BTreeMap<String, crate::env::Vars>,
}

impl std::fmt::Debug for SecretSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.classes.iter().map(|(c, v)| (c, v.len())))
            .finish()
    }
}

impl SecretSet {
    /// Sets `name` for `class`.
    pub fn set(&mut self, class: &str, name: &str, value: &str) -> Result<(), SecretsError> {
        check_entry(class, name, value)?;
        self.classes
            .entry(class.to_owned())
            .or_default()
            .insert(name.to_owned(), value.to_owned());
        Ok(())
    }

    /// Removes `name` from `class`; whether it was set.
    pub fn unset(&mut self, class: &str, name: &str) -> bool {
        let Some(vars) = self.classes.get_mut(class) else {
            return false;
        };
        let removed = vars.remove(name).is_some();
        if vars.is_empty() {
            self.classes.remove(class);
        }
        removed
    }

    /// `class`'s secrets (or the front's, `_front`), if it has any. A
    /// `Vars` prints its values in `Debug`: never log it. Never the
    /// `_connection` scope: what `env.get` reads comes from here, and a
    /// connection's URL is never in the guest (ADR 0032, section 3).
    pub fn class(&self, class: &str) -> Option<&crate::env::Vars> {
        if class == CONNECTION_SCOPE {
            return None;
        }
        self.classes.get(class)
    }

    /// The URL of connection `binding` (scope `_connection`, ADR 0032),
    /// for the connector alone. Never log it, never hand it to a guest.
    pub fn connection(&self, binding: &str) -> Option<&str> {
        self.classes
            .get(CONNECTION_SCOPE)
            .and_then(|v| v.get(binding))
            .map(String::as_str)
    }

    /// Every connection's URL by binding (scope `_connection`), for the
    /// connector alone. Never log them, never hand them to a guest.
    pub(crate) fn connections(&self) -> BTreeMap<String, String> {
        self.classes
            .get(CONNECTION_SCOPE)
            .map(|v| v.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default()
    }

    /// Sets every entry of `other` in this set, its values replacing these
    /// by name in each scope.
    pub fn set_all(&mut self, other: &Self) -> Result<(), SecretsError> {
        for (scope, vars) in &other.classes {
            for (name, value) in vars {
                self.set(scope, name, value)?;
            }
        }
        Ok(())
    }

    /// Refuses a name the host answers itself
    /// ([`crate::env::refuse_host_names`]): what a write of the set runs on
    /// what it was given, not a node opening one.
    ///
    /// # Errors
    /// A class or the front has one.
    pub fn refuse_host_names(&self) -> Result<(), SecretsError> {
        // A connection's name is lowercase: never one.
        self.classes
            .values()
            .try_for_each(|vars| crate::env::refuse_host_names(vars).map_err(SecretsError::BadSet))
    }

    /// Checks each `_connection` entry's URL against the closed grammar
    /// ([`check_connection_url`]): what a write of the set runs on what it
    /// was given. A node opening the set does not: a URL it cannot use
    /// fails that connection's calls, not the whole set.
    ///
    /// # Errors
    /// The first refused URL: its binding and the reason.
    pub fn check_connections(&self) -> Result<(), SecretsError> {
        for (binding, url) in self.classes.get(CONNECTION_SCOPE).into_iter().flatten() {
            check_connection_url(binding, url)?;
        }
        Ok(())
    }

    /// Whether the set has an entry for the front (scope `_front`, ADR
    /// 0023), which nodes from before it cannot read: such a node fails to
    /// open the whole set.
    pub fn has_front(&self) -> bool {
        self.classes.contains_key(FRONT_SCOPE)
    }

    /// Number of entries across all scopes, including connections.
    pub fn count(&self) -> usize {
        self.classes.values().map(|vars| vars.len()).sum()
    }

    /// Every class with secrets, and its names (no values), for listing.
    pub fn names(&self) -> Vec<(String, Vec<String>)> {
        self.classes
            .iter()
            .map(|(c, v)| (c.clone(), v.keys().cloned().collect()))
            .collect()
    }

    /// The plaintext: `<class> <name> <length>\n<value>\n` per secret, in
    /// order. Values may hold any UTF-8, newlines included.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (class, vars) in &self.classes {
            for (name, value) in vars {
                out.extend_from_slice(format!("{class} {name} {}\n", value.len()).as_bytes());
                out.extend_from_slice(value.as_bytes());
                out.push(b'\n');
            }
        }
        out
    }

    /// Reads [`encode`](Self::encode)'s format (also `--file` input for the
    /// CLI). Errors give the entry's position, never a value.
    pub fn decode(data: &[u8]) -> Result<Self, SecretsError> {
        if data.len() > MAX_PLAINTEXT {
            return Err(SecretsError::TooLarge);
        }
        let mut set = Self::default();
        let mut rest = data;
        let mut entry = 0;
        while !rest.is_empty() {
            entry += 1;
            let bad = |what: &str| SecretsError::BadSet(format!("entry {entry}: {what}"));
            let end = rest
                .iter()
                .position(|b| *b == b'\n')
                .ok_or_else(|| bad("no header line"))?;
            let header = std::str::from_utf8(&rest[..end]).map_err(|_| bad("header not UTF-8"))?;
            let mut parts = header.split(' ');
            let (Some(class), Some(name), Some(len), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return Err(bad("expected `<class> <name> <length>`"));
            };
            // Plain digits, no sign, no leading zero: one encoding per set.
            let canonical = !len.is_empty()
                && len.bytes().all(|b| b.is_ascii_digit())
                && (len == "0" || !len.starts_with('0'));
            let len: usize = canonical
                .then(|| len.parse().ok())
                .flatten()
                .ok_or_else(|| bad("bad length"))?;
            let value_start = end + 1;
            let value_end = value_start
                .checked_add(len)
                .ok_or_else(|| bad("bad length"))?;
            if rest.get(value_end) != Some(&b'\n') {
                return Err(bad(
                    "value shorter than its length, or not ended by a newline",
                ));
            }
            let value = std::str::from_utf8(&rest[value_start..value_end])
                .map_err(|_| bad("value not UTF-8"))?;
            if set.class(class).is_some_and(|v| v.contains_key(name)) {
                return Err(bad("name set twice"));
            }
            // The class or name may be part of a value whose length was
            // wrong: the error says which entry, never the text.
            set.set(class, name, value).map_err(|e| match e {
                SecretsError::BadSet(_) | SecretsError::BadConnection(_) => {
                    bad("invalid class or name")
                }
                other => other,
            })?;
            rest = &rest[value_end + 1..];
        }
        Ok(set)
    }
}

fn check_entry(class: &str, name: &str, value: &str) -> Result<(), SecretsError> {
    // A connection's URL is named by its binding (ADR 0032, section 3).
    if class == CONNECTION_SCOPE {
        if !valid_binding(name) {
            return Err(SecretsError::BadConnection(format!(
                "invalid connection name {name:?}: use [a-z][a-z0-9_]{{0,31}}"
            )));
        }
        if value.len() > MAX_PLAINTEXT {
            return Err(SecretsError::TooLarge);
        }
        return Ok(());
    }
    // The same rule as actor addresses' classes, or the front's scope
    // (ADR 0023), which no class can be.
    if class != FRONT_SCOPE && !wasmkeep_runtime::is_identifier(class) {
        return Err(SecretsError::BadSet(format!(
            "invalid class {class:?}: use [a-z][a-z0-9-]{{0,63}}, {FRONT_SCOPE} for the front, \
             or {CONNECTION_SCOPE} for a connection's URL"
        )));
    }
    if !crate::env::valid_name(name) {
        return Err(SecretsError::BadSet(format!(
            "invalid name {name:?}: use letters, digits and _, not starting with a digit, at most {} bytes",
            crate::env::MAX_NAME
        )));
    }
    if value.len() > MAX_PLAINTEXT {
        return Err(SecretsError::TooLarge);
    }
    Ok(())
}

/// The front's scope (ADR 0023): `_front <name> <length>` entries.
pub const FRONT_SCOPE: &str = "_front";

/// The connections' scope (ADR 0032, section 3): `_connection <binding>
/// <length>` entries, each the whole URL of the binding of that name.
pub const CONNECTION_SCOPE: &str = "_connection";

/// Whether `name` is a binding name (ADR 0032, section 3):
/// `[a-z][a-z0-9_]{0,31}`. No `-`: the name is also a secret's name and
/// the left side of a `NAME=URL` line.
#[must_use]
pub fn valid_binding(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 32
        && bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Checks a connection's URL against the closed grammar of ADR 0032,
/// section 9: `postgres://` or `postgresql://`, one user and one password,
/// one to eight hosts separated by commas (`host1:5432,host2`; a name or an
/// IP literal, each with an optional port, none twice), one
/// database, and only the parameters `sslmode` (`disable`, `require`,
/// `verify-ca`, `verify-full`), `application_name` and `connect_timeout`,
/// each once. Refused: an empty or repeated host, a host given as a parameter, a path
/// as host (a Unix socket), any other parameter, a fragment, and a NUL or
/// control character in any part after percent-decoding.
///
/// An S3 URL has a key ID and a raw secret, one endpoint, a bucket,
/// an optional prefix, a region and an optional addressing style.
///
/// The one parser shared by the command line (`secrets set`, a node's
/// `--connection` file, `[dev] connections`) and the node.
///
/// # Errors
/// [`SecretsError::BadConnection`], naming `binding` and the reason from
/// a fixed list, never a part of the URL.
pub fn check_connection_url(binding: &str, url: &str) -> Result<(), SecretsError> {
    parse_connection_url(binding, url).map(|_| ())
}

/// The kind of server a connection's URL names (its scheme).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionKind {
    /// `postgres://`, `postgresql://`.
    Postgres,
    /// `redis://` (plain), `rediss://` (TLS).
    Redis,
    /// `mysql://`: MySQL and MariaDB.
    Mysql,
    /// `nats://` (plain), `tls://` (TLS).
    Nats,
    /// An external S3 bucket.
    S3,
}

impl ConnectionKind {
    /// The kind as the project file and the manifest name it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Redis => "redis",
            Self::Mysql => "mysql",
            Self::Nats => "nats",
            Self::S3 => "s3",
        }
    }
}

/// A connection's URL, parsed by [`parse_connection_url`]: what the
/// connector opens (ADR 0032, section 9). Its `Debug` shows no part of it.
#[derive(Clone, PartialEq, Eq)]
pub struct ConnectionUrl {
    pub(crate) s3: Option<std::sync::Arc<crate::connect::s3::Target>>,
    /// The server's kind, from the scheme.
    pub kind: ConnectionKind,
    /// The user, percent-decoded. Empty for a Redis URL without one
    /// (the default user), and for a NATS URL without one or with a token.
    pub user: String,
    /// The password, percent-decoded. Empty for a Redis URL without one
    /// (no `AUTH`); a NATS URL's token when it has no user.
    pub password: String,
    /// The hosts, in the URL's order: one to [`MAX_HOSTS`], no two the
    /// same. Which one a connection goes to is the connector's choice
    /// (`connect::endpoints`), and every address it connects to is checked
    /// against the node's connection policy.
    pub hosts: Vec<Endpoint>,
    /// The database, percent-decoded; for Redis its index, `0` when the
    /// URL gives none; empty for NATS.
    pub database: String,
    /// `sslmode=disable`, `redis://`, `s3+http://` or `nats://` use plain TCP. Every other
    /// PostgreSQL mode, `rediss://` and `tls://`, is TLS verified against
    /// the host's name.
    pub plain: bool,
    /// `application_name`, if given.
    pub application_name: Option<String>,
    /// `connect_timeout` in seconds, if given.
    pub connect_timeout: Option<u64>,
}

impl std::fmt::Debug for ConnectionUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConnectionUrl(..)")
    }
}

/// Hosts in one URL, at most (`host1:5432,host2:5432`).
pub const MAX_HOSTS: usize = 8;

/// One place a connection may go: a host of a URL's list, or one a
/// connector learned from its server (a cluster's shard, a redirect). A
/// name or an IP literal without brackets, and a port. Its `Debug` shows
/// no part of it, as [`ConnectionUrl`]'s.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Endpoint {
    /// A name, or an IP literal without brackets.
    pub host: String,
    /// The port: the kind's default when the URL gives none.
    pub port: u16,
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Endpoint(..)")
    }
}

/// [`check_connection_url`], returning the parts the connector opens.
///
/// # Errors
/// As [`check_connection_url`].
pub fn parse_connection_url(binding: &str, url: &str) -> Result<ConnectionUrl, SecretsError> {
    let refuse =
        |why: &str| SecretsError::BadConnection(format!("connection {binding}: the URL {why}"));
    let rest = if let Some(rest) = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"))
    {
        rest
    } else if let Some(rest) = url.strip_prefix("redis://") {
        return parse_redis_url(binding, rest, true);
    } else if let Some(rest) = url.strip_prefix("rediss://") {
        return parse_redis_url(binding, rest, false);
    } else if let Some(rest) = url.strip_prefix("mysql://") {
        return parse_mysql_url(binding, rest);
    } else if url.starts_with("s3://") || url.starts_with("s3+http://") {
        let target = crate::connect::s3::Target::parse(binding, url)?;
        return Ok(ConnectionUrl {
            kind: ConnectionKind::S3,
            hosts: vec![Endpoint {
                host: target.host.clone(),
                port: target.port,
            }],
            plain: target.plain,
            s3: Some(std::sync::Arc::new(target)),
            user: String::new(),
            password: String::new(),
            database: String::new(),
            application_name: None,
            connect_timeout: None,
        });
    } else if let Some(rest) = url.strip_prefix("nats://") {
        return parse_nats_url(binding, rest, true);
    } else if let Some(rest) = url.strip_prefix("tls://") {
        return parse_nats_url(binding, rest, false);
    } else {
        return Err(refuse(
            "is not a postgres://, postgresql://, redis://, rediss://, mysql://, s3://, s3+http://, nats:// or \
             tls:// URL",
        ));
    };
    if rest.contains('#') {
        return Err(refuse("has a fragment"));
    }
    let (rest, query) = match rest.split_once('?') {
        Some((rest, query)) => (rest, Some(query)),
        None => (rest, None),
    };
    let Some((authority, database)) = rest.split_once('/') else {
        return Err(refuse("names no database"));
    };
    let database =
        decoded(database).ok_or_else(|| refuse("has a database that does not decode"))?;
    if database.is_empty() || database.contains('/') {
        return Err(refuse("must name exactly one database"));
    }
    let Some((userinfo, host)) = authority.rsplit_once('@') else {
        return Err(refuse("names no user"));
    };
    if userinfo.contains('@') {
        return Err(refuse("has `@` in its user or password: percent-encode it"));
    }
    let Some((user, password)) = userinfo.split_once(':') else {
        return Err(refuse("names no password"));
    };
    let user = decoded(user).ok_or_else(|| refuse("has a user that does not decode"))?;
    let password =
        decoded(password).ok_or_else(|| refuse("has a password that does not decode"))?;
    if user.is_empty() {
        return Err(refuse("names no user"));
    }
    if password.is_empty() {
        return Err(refuse("names no password"));
    }
    let hosts = host_list(host, 5432, &refuse)?;
    let mut seen: Vec<&str> = Vec::new();
    let (mut plain, mut application_name, mut connect_timeout) = (false, None, None);
    for pair in query.into_iter().flat_map(|q| q.split('&')) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let value = decoded(value).ok_or_else(|| refuse("has a parameter that does not decode"))?;
        let known = match key {
            "sslmode" => {
                if !["disable", "require", "verify-ca", "verify-full"].contains(&value.as_str()) {
                    return Err(refuse(
                        "has an sslmode other than disable, require, verify-ca or verify-full",
                    ));
                }
                "sslmode"
            }
            "application_name" => "application_name",
            "connect_timeout" => {
                if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(refuse("has a connect_timeout that is not a number"));
                }
                "connect_timeout"
            }
            "host" | "hostaddr" => return Err(refuse("gives a host as a parameter")),
            "options"
            | "sslrootcert"
            | "sslcert"
            | "sslkey"
            | "service"
            | "passfile"
            | "target_session_attrs" => {
                return Err(refuse(&format!(
                    "has the parameter {key}, which is refused"
                )));
            }
            _ => return Err(refuse("has an unknown parameter")),
        };
        if seen.contains(&known) {
            return Err(refuse(&format!("gives {known} twice")));
        }
        seen.push(known);
        match known {
            "sslmode" => plain = value == "disable",
            "application_name" => application_name = Some(value),
            _ => {
                connect_timeout = Some(
                    value
                        .parse::<u64>()
                        .map_err(|_| refuse("has a connect_timeout that is not a number"))?,
                );
            }
        }
    }
    Ok(ConnectionUrl {
        s3: None,
        kind: ConnectionKind::Postgres,
        user,
        password,
        hosts,
        database,
        plain,
        application_name,
        connect_timeout,
    })
}

/// The host and port of a URL's authority (after any `user@`): a name or
/// an IP literal (IPv6 in brackets), and a port of 1 to 65535 if given.
pub(crate) fn host_and_port<'a>(
    host: &'a str,
    refuse: &dyn Fn(&str) -> SecretsError,
) -> Result<(&'a str, Option<u16>), SecretsError> {
    if host.contains('%') {
        return Err(refuse(
            "has a percent-encoded host (a path as host is refused)",
        ));
    }
    let (name, port) = if let Some(v6) = host.strip_prefix('[') {
        let Some((literal, after)) = v6.split_once(']') else {
            return Err(refuse("has an IPv6 literal without its closing bracket"));
        };
        if literal.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(refuse("has an IPv6 literal that does not parse"));
        }
        let port = match after {
            "" => None,
            p => Some(
                p.strip_prefix(':')
                    .ok_or_else(|| refuse("has characters after its IPv6 literal"))?,
            ),
        };
        (literal, port)
    } else {
        match host.split_once(':') {
            Some((name, port)) => (name, Some(port)),
            None => (host, None),
        }
    };
    if name.is_empty() {
        return Err(refuse("names no host"));
    }
    if !host.starts_with('[')
        && !name
            .split('.')
            .all(|l| !l.is_empty() && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
    {
        return Err(refuse("has a host that is not a name or an IP literal"));
    }
    let port = match port {
        None => None,
        Some(port) => Some(
            Some(port)
                .filter(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|p| p.parse::<u16>().ok())
                .filter(|p| *p > 0)
                .ok_or_else(|| refuse("has a port that is not 1 to 65535"))?,
        ),
    };
    Ok((name, port))
}

/// A URL's hosts (`host1:5432,host2:5432`), each by [`host_and_port`],
/// `default_port` for one that gives none: one to [`MAX_HOSTS`], none
/// empty, no host and port twice.
fn host_list(
    list: &str,
    default_port: u16,
    refuse: &dyn Fn(&str) -> SecretsError,
) -> Result<Vec<Endpoint>, SecretsError> {
    let mut hosts: Vec<Endpoint> = Vec::new();
    for one in list.split(',') {
        if one.is_empty() {
            return Err(refuse(if list.contains(',') {
                "has an empty entry in its list of hosts"
            } else {
                "names no host"
            }));
        }
        if hosts.len() == MAX_HOSTS {
            return Err(refuse(&format!("names more than {MAX_HOSTS} hosts")));
        }
        let (name, port) = host_and_port(one, refuse)?;
        let at = Endpoint {
            host: name.to_owned(),
            port: port.unwrap_or(default_port),
        };
        if hosts
            .iter()
            .any(|h| h.port == at.port && h.host.eq_ignore_ascii_case(&at.host))
        {
            return Err(refuse("names the same host and port twice"));
        }
        hosts.push(at);
    }
    Ok(hosts)
}

/// A `redis://` (`plain`) or `rediss://` URL after its scheme, by the
/// closed grammar of ADR 0032, section 9, for Redis: an optional user and
/// password (`user:password@` or `:password@`; a user needs a password),
/// one to eight hosts as for PostgreSQL, each with an optional port (6379),
/// and an optional database index (`/0` to `/9999`). Refused: a query
/// (no parameter is known), a fragment, a path that is not one index,
/// an empty or repeated host, a Unix socket, and a NUL or control character after
/// percent-decoding.
fn parse_redis_url(binding: &str, rest: &str, plain: bool) -> Result<ConnectionUrl, SecretsError> {
    let refuse =
        |why: &str| SecretsError::BadConnection(format!("connection {binding}: the URL {why}"));
    if rest.contains('#') {
        return Err(refuse("has a fragment"));
    }
    if rest.contains('?') {
        return Err(refuse("has a parameter; a redis URL takes none"));
    }
    let (authority, database) = match rest.split_once('/') {
        Some((a, d)) => (a, d),
        None => (rest, ""),
    };
    let database = if database.is_empty() {
        "0".to_owned()
    } else if database.len() <= 4
        && database.bytes().all(|b| b.is_ascii_digit())
        && (database == "0" || !database.starts_with('0'))
    {
        database.to_owned()
    } else {
        return Err(refuse("has a database that is not an index from 0 to 9999"));
    };
    let (user, password, host) = match authority.rsplit_once('@') {
        Some((userinfo, host)) => {
            if userinfo.contains('@') {
                return Err(refuse("has `@` in its user or password: percent-encode it"));
            }
            let Some((user, password)) = userinfo.split_once(':') else {
                return Err(refuse("names a user without a password"));
            };
            let user = decoded(user).ok_or_else(|| refuse("has a user that does not decode"))?;
            let password =
                decoded(password).ok_or_else(|| refuse("has a password that does not decode"))?;
            if password.is_empty() {
                return Err(refuse("names no password"));
            }
            (user, password, host)
        }
        None => (String::new(), String::new(), authority),
    };
    let hosts = host_list(host, 6379, &refuse)?;
    Ok(ConnectionUrl {
        s3: None,
        kind: ConnectionKind::Redis,
        user,
        password,
        hosts,
        database,
        plain,
        application_name: None,
        connect_timeout: None,
    })
}

/// A `mysql://` URL after its scheme, by the closed grammar of ADR 0032,
/// section 9, for MySQL and MariaDB: one user and one password, one to
/// eight hosts as for PostgreSQL (port 3306 when one gives none), one
/// database, and only the parameters `ssl-mode` (`DISABLED`, `REQUIRED`,
/// `VERIFY_CA`, `VERIFY_IDENTITY`, any case; all but `DISABLED` verify the
/// host's name) and `connect_timeout`, each once. Refused: an empty or
/// repeated host, a Unix socket, any other parameter (`socket`, `ssl-ca`,
/// `allowPublicKeyRetrieval`, ...), a fragment, and a NUL or control
/// character after percent-decoding.
fn parse_mysql_url(binding: &str, rest: &str) -> Result<ConnectionUrl, SecretsError> {
    let refuse =
        |why: &str| SecretsError::BadConnection(format!("connection {binding}: the URL {why}"));
    if rest.contains('#') {
        return Err(refuse("has a fragment"));
    }
    let (rest, query) = match rest.split_once('?') {
        Some((rest, query)) => (rest, Some(query)),
        None => (rest, None),
    };
    let Some((authority, database)) = rest.split_once('/') else {
        return Err(refuse("names no database"));
    };
    let database =
        decoded(database).ok_or_else(|| refuse("has a database that does not decode"))?;
    if database.is_empty() || database.contains('/') {
        return Err(refuse("must name exactly one database"));
    }
    let Some((userinfo, host)) = authority.rsplit_once('@') else {
        return Err(refuse("names no user"));
    };
    if userinfo.contains('@') {
        return Err(refuse("has `@` in its user or password: percent-encode it"));
    }
    let Some((user, password)) = userinfo.split_once(':') else {
        return Err(refuse("names no password"));
    };
    let user = decoded(user).ok_or_else(|| refuse("has a user that does not decode"))?;
    let password =
        decoded(password).ok_or_else(|| refuse("has a password that does not decode"))?;
    if user.is_empty() {
        return Err(refuse("names no user"));
    }
    if password.is_empty() {
        return Err(refuse("names no password"));
    }
    let hosts = host_list(host, 3306, &refuse)?;
    let mut seen: Vec<&str> = Vec::new();
    let (mut plain, mut connect_timeout) = (false, None);
    for pair in query.into_iter().flat_map(|q| q.split('&')) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let value = decoded(value).ok_or_else(|| refuse("has a parameter that does not decode"))?;
        let known = match key {
            "ssl-mode" => {
                let mode = value.to_ascii_uppercase();
                if !["DISABLED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY"]
                    .contains(&mode.as_str())
                {
                    return Err(refuse(
                        "has an ssl-mode other than DISABLED, REQUIRED, VERIFY_CA or VERIFY_IDENTITY",
                    ));
                }
                plain = mode == "DISABLED";
                "ssl-mode"
            }
            "connect_timeout" => {
                connect_timeout = Some(
                    Some(value.as_str())
                        .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
                        .and_then(|v| v.parse::<u64>().ok())
                        .ok_or_else(|| refuse("has a connect_timeout that is not a number"))?,
                );
                "connect_timeout"
            }
            "socket" | "host" => return Err(refuse("gives a host as a parameter")),
            _ => return Err(refuse("has an unknown parameter")),
        };
        if seen.contains(&known) {
            return Err(refuse(&format!("gives {known} twice")));
        }
        seen.push(known);
    }
    Ok(ConnectionUrl {
        s3: None,
        kind: ConnectionKind::Mysql,
        user,
        password,
        hosts,
        database,
        plain,
        application_name: None,
        connect_timeout,
    })
}

/// A `nats://` (`plain`) or `tls://` URL after its scheme, by the closed
/// grammar of ADR 0032, section 9, for NATS: an optional `user:password@`
/// (both non-empty) or `token@`, one to eight hosts as for PostgreSQL (a
/// NATS cluster's servers, port 4222 when one gives none), and nothing
/// else. Refused: a path, a query (no parameter is known), a fragment, an
/// empty or repeated host, a Unix socket, and a NUL or control character
/// after percent-decoding. No NKey or JWT credentials.
fn parse_nats_url(binding: &str, rest: &str, plain: bool) -> Result<ConnectionUrl, SecretsError> {
    let refuse =
        |why: &str| SecretsError::BadConnection(format!("connection {binding}: the URL {why}"));
    if rest.contains('#') {
        return Err(refuse("has a fragment"));
    }
    if rest.contains('?') {
        return Err(refuse("has a parameter; a nats URL takes none"));
    }
    let authority = match rest.split_once('/') {
        Some((a, "")) => a,
        Some(_) => return Err(refuse("has a path; a nats URL takes none")),
        None => rest,
    };
    let (user, password, host) = match authority.rsplit_once('@') {
        Some((userinfo, host)) => {
            if userinfo.contains('@') {
                return Err(refuse("has `@` in its user or password: percent-encode it"));
            }
            match userinfo.split_once(':') {
                Some((user, password)) => {
                    let user =
                        decoded(user).ok_or_else(|| refuse("has a user that does not decode"))?;
                    let password = decoded(password)
                        .ok_or_else(|| refuse("has a password that does not decode"))?;
                    if user.is_empty() {
                        return Err(refuse("names no user"));
                    }
                    if password.is_empty() {
                        return Err(refuse("names no password"));
                    }
                    (user, password, host)
                }
                // `token@host`: the token alone.
                None => {
                    let token = decoded(userinfo)
                        .ok_or_else(|| refuse("has a token that does not decode"))?;
                    if token.is_empty() {
                        return Err(refuse("names an empty token"));
                    }
                    (String::new(), token, host)
                }
            }
        }
        None => (String::new(), String::new(), authority),
    };
    let hosts = host_list(host, 4222, &refuse)?;
    Ok(ConnectionUrl {
        s3: None,
        kind: ConnectionKind::Nats,
        user,
        password,
        hosts,
        database: String::new(),
        plain,
        application_name: None,
        connect_timeout: None,
    })
}

/// `part` percent-decoded, or `None` if an escape is malformed, the result
/// is not UTF-8, or it holds a NUL or another control character.
pub(crate) fn decoded(part: &str) -> Option<String> {
    let bytes = part.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let pair = bytes.get(i + 1..i + 3)?;
            let text = std::str::from_utf8(pair).ok()?;
            out.push(u8::from_str_radix(text, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let text = String::from_utf8(out).ok()?;
    (!text.chars().any(char::is_control)).then_some(text)
}

pub(crate) fn push_field(out: &mut Vec<u8>, field: &[u8]) {
    // Every field is far below 4 GiB (names, ids, a prefix).
    let len = u32::try_from(field.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(field);
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

pub(crate) fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) || !s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests;
