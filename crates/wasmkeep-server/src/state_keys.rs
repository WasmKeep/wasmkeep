//! An app's data keys, wrapped in the bucket
//! ([ADR 0051](../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 2):
//!
//! ```text
//! formats/<tenant>/<app>/state-keys/<n:016x>.id                # who drew key n: "<data key id>\n"
//! formats/<tenant>/<app>/state-keys/<n:016x>.<secrets key id>  # key n, wrapped under that secrets key
//! formats/<tenant>/<app>/state-keys/current                    # how the app stands ([`Current`]), or "none\n"
//! formats/<tenant>/<app>/state-keys-retired/<secrets key id>   # that secrets key was given up; it stays for good
//! ```
//!
//! A data key that is lost loses every object sealed under it, so:
//!
//! - nothing but `current` is ever replaced: every other object is created,
//!   or refused because it exists. Nothing is deleted but the copies under a
//!   secrets key that is given up, each once another copy of the same key was
//!   read back and opened ([`StateKeys::retire_other_keys`]);
//! - the reservation (`.id`) is created first. Only the command whose id it
//!   holds wraps a key of its own under that number; a number whose command
//!   died is never used again;
//! - `current` moves to a number only once each of its copies was read back
//!   from the bucket and opened, and only from what the caller saw. It is
//!   created before the first number is taken: gone, with anything beside
//!   it, is an error, never an app without data keys;
//! - a write that was refused or not answered proves nothing: the object is
//!   read back, and it is ours if it holds what we sent;
//! - a key is copied under another secrets key by opening it, never by
//!   drawing one, and the next number is wrapped under every secrets key the
//!   one before it is: a secrets key that is about to be the only one left
//!   opens them all.
//!
//! Modules: `carry` is for a backup and a restore, `report` says what is there (`wasmkeep state status`), `history`
//! what an app's objects are sealed under, `retire` ends a change of secrets
//! key, `operate` is `wasmkeep state seal` and `rotate-key`, which refuse until
//! the release that seals state. No node uses this yet.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{
    ObjectMeta, ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce};
use ring::hmac;
use ring::rand::{SecureRandom as _, SystemRandom};
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::bucket_check::{CheckError, check_conditional_writes};
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use zeroize::Zeroizing;

use crate::sealed::{DataKey, DataKeyId, KEY_LEN};
use crate::secret_store::{bucket_description, is_denied_delete};
use crate::secrets::{Place, SecretsKey, hex, object_name, parse_object_name, push_field, unhex};

mod carry;
mod history;
pub(crate) use history::form_of;
mod operate;
mod report;
mod retire;
mod rights;

pub use carry::{Adoption, Bring, Carried};
pub use history::{History, Under};
pub use operate::{
    Estimate, Finish, Finished, Left, Lost, OperateError, Operator, Rewrite, Rotated, Sealed, Wait,
};
pub use report::{Copy, Number, Report, Standing};
pub use retire::{Kept, Retired, apps_with_data_keys};
pub use rights::{Right, Rights, Unread};

/// The first line of a wrapped key, and the start of its associated data
/// and of the derivation's info.
const FORMAT: &str = "wasmkeep-state-key 1";
/// The first line of any version of it, up to its number.
const FAMILY: &str = "wasmkeep-state-key ";
/// The derivation's salt. What keeps it apart from the one for secrets is the
/// info, which starts with [`FORMAT`].
const SALT: &[u8] = b"wasmkeep-state-key";
const ID_LEN: usize = 16;
const TIME_LEN: usize = 8;
/// What is wrapped: the data key, its id, and when it was drawn, in
/// milliseconds since the epoch, big-endian.
const PLAIN_LEN: usize = KEY_LEN + ID_LEN + TIME_LEN;
const TAG_LEN: usize = 16;
/// More than any wrapped key (208 bytes), reservation or `current` holds.
const MAX_OBJECT: usize = 1024;
/// The object that says how the app stands.
const CURRENT: &str = "current";
/// What the key of [`CURRENT`]'s MAC is derived from a data key for, and the first field the
/// MAC covers.
const CURRENT_MAC: &str = "wasmkeep-state current 1";
/// What the key that makes nonces is derived from a data key for.
const NONCE_INFO: &[u8] = b"wasmkeep-state nonce 1";
/// What [`CURRENT`] holds until the first data key is there.
const NONE: &[u8] = b"none\n";
/// The reservation's suffix. No secrets key id is spelled so.
const RESERVATION: &str = "id";
/// Where the objects go that a bucket is tried with, each under a name of its
/// own: several commands may run at once.
const PROBES: &str = "probe/state-keys";
/// Numbers tried before giving up on a busy app.
const ATTEMPTS: usize = 16;
/// Times one write is sent.
const SENDS: u32 = 3;
/// The pause before it is sent again, once more each time.
const PAUSE: Duration = Duration::from_millis(200);
/// How long a command waits for another that took a number to make it
/// current, before it takes the number for that of a command that died.
const GRACE: Duration = Duration::from_secs(10);
/// 2026-12-01: no data key is older than their form.
const FIRST_MS: u64 = 1_796_083_200_000;

/// Why the bucket did not say what it holds.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoAnswer {
    /// The credentials do not allow the request (a 403, not a 401). S3 answers
    /// so for an object that is not there too, to whoever may not list the
    /// bucket.
    #[error(
        "permission denied: the credentials may not {doing} {at}{}",
        if *doing == "read" {
            " (give them GET and LIST there: without LIST, S3 refuses to say that an object is \
             not there)"
        } else {
            ""
        }
    )]
    Denied {
        /// What was asked: "read", "list", "write" or "delete".
        doing: &'static str,
        /// The folder it was asked in.
        at: String,
    },
    /// Any other error, or no answer.
    #[error("{0}")]
    Failed(String),
}

impl<T: Into<String>> From<T> for NoAnswer {
    fn from(why: T) -> Self {
        Self::Failed(why.into())
    }
}

/// What a node says while its credentials may not read how `app`
/// (`tenant/app`) is encrypted, `why` being the bucket's answer, and the app's
/// upgrade floor does not say that it ever was: it is served all the same.
#[must_use]
pub fn denied_warning(app: &str, why: &NoAnswer) -> String {
    format!(
        "this node cannot check whether {app} is encrypted in the bucket: {why}. The app was never \
         encrypted, so it is served as before. It cannot be encrypted while this node runs, and \
         once it is, this node refuses it"
    )
}

/// What the record of the app's upgrade floor says of its encryption, for a
/// node that may not read `state-keys/` ([`StateKeys::marked`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Marked {
    /// The app is encrypted, or a command was about to encrypt it.
    Sealed,
    /// It never was.
    Never,
    /// That record may not be read either, or is not one that this version
    /// reads.
    Unclear,
}

/// Why a data key could not be drawn, wrapped or read. Never holds a key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StateKeyError {
    /// The bucket refused or did not answer: nothing is known of what it
    /// holds. Never to be taken for "not there": see [`answered`].
    #[error("bucket: {0}")]
    Bucket(NoAnswer),
    /// The bucket ignores the conditions of a write: a key could be
    /// overwritten there.
    #[error("the bucket is not safe for data keys: {0}")]
    Unsafe(String),
    /// An object here is not what this format writes.
    #[error("corrupt state-keys/{0}")]
    Corrupt(String),
    /// A wrapped key of a later version.
    #[error("state-keys/{0} is of a later form, which this version does not read")]
    LaterForm(String),
    /// A copy does not open: altered, or wrapped for another place.
    #[error("state-keys/{0} does not open: altered, or wrapped for another app, prefix or number")]
    Tampered(String),
    /// `current` is gone, and other objects are there: the app has data keys,
    /// and may be sealed.
    #[error("state-keys/current is missing, and the app has data keys")]
    CurrentGone,
    /// The MAC of `current` is wrong.
    #[error("state-keys/current is not authentic: altered, or another app's or prefix's")]
    Forged,
    /// `current` only moves forward, for one number at a time.
    #[error("the current data key cannot go back")]
    Backward,
    /// Nothing is left of a number, not even its reservation.
    #[error("data key {0} is missing")]
    Missing(u64),
    /// Reserved, and never wrapped: its command died, or still runs.
    #[error("data key {0} was reserved but has no wrapped copy")]
    Unwrapped(u64),
    /// Wrapped, but under none of the secrets keys given.
    #[error(
        "data key {number} is wrapped under secrets key {}, not under one given",
        .under.join(", ")
    )]
    OtherSecretsKeys {
        /// The number.
        number: u64,
        /// The ids of the secrets keys it is wrapped under.
        under: Vec<String>,
    },
    /// Two copies of one number, or a copy and its reservation, name
    /// different keys. Neither is used.
    #[error("data key {0} has copies that differ")]
    Differ(u64),
    /// `current` is no longer what the caller saw: another command moved it.
    #[error("state-keys/current changed meanwhile: its data key is {}", shown(.0))]
    Moved(Option<u64>),
    /// The secrets keys given are fewer than the current data key is wrapped
    /// under: whoever keeps one of the others would lose the next data key.
    #[error(
        "data key {number} is also wrapped under secrets key {}, which was not given: the next \
         data key would not open with it",
        .missing.join(", ")
    )]
    Uncovered {
        /// The current number.
        number: u64,
        /// The ids of the secrets keys that were not given.
        missing: Vec<String>,
    },
    /// The last number there is, is taken.
    #[error("no number is left for a data key: something is named state-keys/{0}.*")]
    LastNumber(String),
    /// Another command drew a data key under a number that a restore brings.
    #[error("data key {0} was drawn by another command meanwhile")]
    Taken(u64),
    /// The secrets key to keep is one that another run gives up, or gave up.
    #[error("secrets key {0} was given up by another `secrets rotate-key --finish`")]
    Retired(String),
    /// The same, found once data keys had been wrapped under it. What was
    /// written stays: a delete could take a copy that another command made since.
    #[error(
        "secrets key {0} was given up by a `secrets rotate-key --finish` that ran at the same \
         time, and copies of data keys under it may have been written since. Run `wasmkeep \
         secrets rotate-key` and then its `--finish` once more: they wrap those data keys under \
         the key that is kept, and remove these copies"
    )]
    RetiredMeanwhile(String),
    /// The end of a change of secrets key stopped after it wrote that the
    /// other secrets keys are given up, which stays.
    #[error(
        "bucket: {why}. {deleted} copy(ies) of data keys were deleted before that, and secrets key \
         {} is marked as given up",
        .given_up.join(", ")
    )]
    Stopped {
        /// What stopped it.
        why: NoAnswer,
        /// The ids of the secrets keys that are marked, or may be.
        given_up: Vec<String>,
        /// Copies it had deleted.
        deleted: usize,
    },
    /// The bucket lists what it said it deleted.
    #[error(
        "state-keys/{0} is listed again after it was deleted: the bucket's listings are not \
         consistent, or something writes it again"
    )]
    StillThere(String),
    /// No secrets key was given to wrap under.
    #[error("no secrets key to wrap a data key under")]
    NoSecretsKey,
    /// Other commands kept taking the next number.
    #[error("no free number for a data key; try again")]
    Busy,
    /// The system's random generator failed.
    #[error("no randomness available")]
    Random,
    /// The cipher refused its input: never reached, all lengths are fixed.
    #[error("the cipher refused the key")]
    Cipher,
}

fn shown(number: &Option<u64>) -> String {
    number.map_or_else(|| "none".into(), |n| n.to_string())
}

/// The error of a request that asked for `doing` in the folder `at`.
fn bucket(
    doing: &'static str,
    at: impl Into<String>,
) -> impl Fn(object_store::Error) -> StateKeyError {
    let at = at.into();
    move |e| {
        let denied = matches!(e, object_store::Error::PermissionDenied { .. })
            || (doing == "delete" && is_denied_delete(&e));
        StateKeyError::Bucket(match e {
            _ if denied => NoAnswer::Denied {
                doing,
                at: format!("{}/", at.trim_end_matches('/')),
            },
            e => bucket_description(&e).into(),
        })
    }
}

impl StateKeyError {
    /// Whether the bucket did not answer, or cannot be trusted to: whoever
    /// meets it stops. The others are about what is stored, or about this
    /// command itself (no randomness, no secrets key, too many others at
    /// work); of those too, nothing says that an object is absent. Every
    /// variant is named, so that a new one does not compile before somebody has
    /// said which it is.
    pub(crate) const fn is_no_answer(&self) -> bool {
        match self {
            Self::Bucket(_) | Self::Unsafe(_) | Self::Stopped { .. } => true,
            Self::Corrupt(_)
            | Self::LaterForm(_)
            | Self::Tampered(_)
            | Self::CurrentGone
            | Self::Forged
            | Self::Backward
            | Self::Missing(_)
            | Self::Unwrapped(_)
            | Self::OtherSecretsKeys { .. }
            | Self::Differ(_)
            | Self::Moved(_)
            | Self::Uncovered { .. }
            | Self::LastNumber(_)
            | Self::Taken(_)
            | Self::Retired(_)
            | Self::RetiredMeanwhile(_)
            | Self::StillThere(_)
            | Self::NoSecretsKey
            | Self::Busy
            | Self::Random
            | Self::Cipher => false,
        }
    }
}

/// What `asking` answers within `attempt` for each of its `requests`, one after
/// the other.
pub(crate) async fn within<T>(
    attempt: Duration,
    requests: usize,
    asking: impl Future<Output = Result<T, StateKeyError>>,
) -> Result<T, StateKeyError> {
    let requests = u32::try_from(requests).unwrap_or(u32::MAX);
    let answered = tokio::time::timeout(attempt.saturating_mul(requests), asking).await;
    answered.unwrap_or_else(|_| Err(StateKeyError::Bucket("no answer".into())))
}

/// What a read found, good or bad, with `?` for a bucket that did not say.
/// Whoever goes on after an error takes it through here first:
/// `answered(read)?` leaves only errors of what is there, so that no arm for
/// "any other error" can take a denied `current` for an absent one.
fn answered<T>(read: Result<T, StateKeyError>) -> Result<Result<T, StateKeyError>, StateKeyError> {
    match read {
        Err(e) if e.is_no_answer() => Err(e),
        found => Ok(found),
    }
}

/// A data key, its id and its time, wiped when dropped.
type Plain = Zeroizing<[u8; PLAIN_LEN]>;

fn id_of(plain: &Plain) -> DataKeyId {
    let mut id = [0; ID_LEN];
    id.copy_from_slice(&plain[KEY_LEN..KEY_LEN + ID_LEN]);
    DataKeyId::new(id)
}

fn created_ms(plain: &Plain) -> u64 {
    let mut time = [0; TIME_LEN];
    time.copy_from_slice(&plain[KEY_LEN + ID_LEN..]);
    u64::from_be_bytes(time)
}

/// A data key that nobody has yet, drawn now.
fn new_key() -> Result<Plain, StateKeyError> {
    let mut plain: Plain = Zeroizing::new([0; PLAIN_LEN]);
    SystemRandom::new()
        .fill(plain.as_mut_slice())
        .map_err(|_| StateKeyError::Random)?;
    let now = crate::alarm::now_ms().to_be_bytes();
    plain[KEY_LEN + ID_LEN..].copy_from_slice(&now);
    Ok(plain)
}

/// The age at `now_ms` of a data key drawn at `created_ms`, by the clocks of
/// two machines. `None`, unknown, if that is in the future, or before any
/// data key was drawn: one of the two clocks is wrong, and an age that is not
/// known is never a reason to draw another key.
#[must_use]
pub fn age(created_ms: u64, now_ms: u64) -> Option<Duration> {
    let known = (FIRST_MS..=now_ms).contains(&created_ms);
    known.then(|| Duration::from_millis(now_ms - created_ms))
}

fn data_key(number: u64, plain: &Plain) -> DataKey {
    let mut bytes = Zeroizing::new([0; KEY_LEN]);
    bytes.copy_from_slice(&plain[..KEY_LEN]);
    DataKey::new(number, id_of(plain), &bytes)
}

fn probe_key() -> String {
    format!("{PROBES}/{}", wasmkeep_cluster::control::new_request_id())
}

/// Whether `keys` has every secrets key that data key `current` is wrapped
/// under.
fn covered(
    listed: &BTreeMap<u64, Listed>,
    keys: &[SecretsKey],
    current: Option<u64>,
) -> Result<(), StateKeyError> {
    let Some((number, at)) = current.and_then(|n| Some((n, listed.get(&n)?))) else {
        return Ok(());
    };
    let given = |id: &&String| keys.iter().any(|key| key.id() == id.as_str());
    let missing: Vec<String> = at.under.iter().filter(|id| !given(id)).cloned().collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(StateKeyError::Uncovered { number, missing })
}

fn copy_name(number: u64, secrets_key_id: &str) -> String {
    format!("{}.{secrets_key_id}", object_name(number))
}

fn wrapping_key(key: &SecretsKey, place: &Place<'_>) -> Result<LessSafeKey, StateKeyError> {
    key.derive(SALT, FORMAT, place, &AES_256_GCM)
        .map_err(|_| StateKeyError::Cipher)
}

fn associated_data(place: &Place<'_>, number: u64, secrets_key_id: &str) -> Vec<u8> {
    let mut ad = Vec::new();
    push_field(&mut ad, FORMAT.as_bytes());
    for field in place.fields() {
        push_field(&mut ad, field.as_bytes());
    }
    push_field(&mut ad, object_name(number).as_bytes());
    push_field(&mut ad, secrets_key_id.as_bytes());
    ad
}

fn wrap(
    key: &SecretsKey,
    place: &Place<'_>,
    number: u64,
    plain: &Plain,
) -> Result<Vec<u8>, StateKeyError> {
    let random = ring::rand::generate::<[u8; 32]>(&SystemRandom::new())
        .map_err(|_| StateKeyError::Random)?
        .expose();
    wrap_with_random(key, place, number, plain, &random)
}

/// [`wrap`] with given random bytes. The nonce is made of them, of where the
/// copy goes and of what is in it, as a sealed object's salt is, by a key
/// derived from the data key: a machine that draws the same bytes twice still
/// wraps no two keys with one nonce.
fn wrap_with_random(
    key: &SecretsKey,
    place: &Place<'_>,
    number: u64,
    plain: &Plain,
    random: &[u8; 32],
) -> Result<Vec<u8>, StateKeyError> {
    let maker = data_key(number, plain)
        .mac_key(NONCE_INFO)
        .map_err(|_| StateKeyError::Cipher)?;
    let mut data = Vec::new();
    push_field(&mut data, random);
    push_field(&mut data, &associated_data(place, number, key.id()));
    push_field(&mut data, &plain[KEY_LEN..]);
    let mut nonce = [0; NONCE_LEN];
    nonce.copy_from_slice(&hmac::sign(&maker, &data).as_ref()[..NONCE_LEN]);
    wrap_with_nonce(key, place, number, plain, nonce)
}

/// [`wrap`] with a given nonce: for [`wrap_with_random`] and the known-object
/// test. Two keys wrapped with one nonce would both be lost.
fn wrap_with_nonce(
    key: &SecretsKey,
    place: &Place<'_>,
    number: u64,
    plain: &Plain,
    nonce: [u8; NONCE_LEN],
) -> Result<Vec<u8>, StateKeyError> {
    let mut data = plain.clone();
    let tag = wrapping_key(key, place)?
        .seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(associated_data(place, number, key.id())),
            data.as_mut_slice(),
        )
        .map_err(|_| StateKeyError::Cipher)?;
    Ok(format!(
        "{FORMAT}\n{}\n{}\n{}{}\n",
        key.id(),
        hex(&nonce),
        hex(data.as_slice()),
        hex(tag.as_ref())
    )
    .into_bytes())
}

/// The nonce and the ciphertext of the copy `name`, made under the secrets
/// key `secrets_key_id`: its form alone, which needs no key.
fn parse_copy(
    name: &str,
    secrets_key_id: &str,
    object: &[u8],
) -> Result<([u8; NONCE_LEN], [u8; PLAIN_LEN + TAG_LEN]), StateKeyError> {
    let corrupt = || StateKeyError::Corrupt(name.to_owned());
    let text = std::str::from_utf8(object).map_err(|_| corrupt())?;
    let (format, rest) = text.split_once('\n').ok_or_else(corrupt)?;
    if format != FORMAT {
        return Err(match format.strip_prefix(FAMILY) {
            Some(n) if n.parse::<u32>().is_ok() => StateKeyError::LaterForm(name.to_owned()),
            _ => corrupt(),
        });
    }
    let mut lines = rest.strip_suffix('\n').ok_or_else(corrupt)?.split('\n');
    let (Some(id), Some(nonce), Some(sealed), None) =
        (lines.next(), lines.next(), lines.next(), lines.next())
    else {
        return Err(corrupt());
    };
    let nonce: [u8; NONCE_LEN] = unhex(nonce)
        .and_then(|n| n.try_into().ok())
        .ok_or_else(corrupt)?;
    let sealed: [u8; PLAIN_LEN + TAG_LEN] = unhex(sealed)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(corrupt)?;
    // The object under this key's name was made under another.
    if id != secrets_key_id {
        return Err(corrupt());
    }
    Ok((nonce, sealed))
}

/// Opens the copy of data key `number` made under `key` for `place`.
fn unwrap_copy(
    key: &SecretsKey,
    place: &Place<'_>,
    number: u64,
    object: &[u8],
) -> Result<Plain, StateKeyError> {
    let name = copy_name(number, key.id());
    let (nonce, sealed) = parse_copy(&name, key.id(), object)?;
    let mut data = Zeroizing::new(sealed);
    let opened = wrapping_key(key, place)?
        .open_in_place(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(associated_data(place, number, key.id())),
            data.as_mut_slice(),
        )
        .map_err(|_| StateKeyError::Tampered(name))?;
    let mut plain = Zeroizing::new([0; PLAIN_LEN]);
    plain.copy_from_slice(opened);
    Ok(plain)
}

/// What an app's data keys are used for. It only moves forward.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Use {
    /// Nothing yet: the app is not sealed.
    Unused,
    /// New history is sealed; plain history is still read.
    Sealed,
    /// Plain history is refused.
    SealedOnly,
}

impl Use {
    const ALL: [Self; 3] = [Self::Unused, Self::Sealed, Self::SealedOnly];

    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::Unused => "unused",
            Self::Sealed => "sealed",
            Self::SealedOnly => "sealed-only",
        }
    }
}

/// What `state-keys/current` says, once the app has a data key:
/// "<number:016x> <oldest:016x> <use> <mac>\n". One object, so that a reader
/// never sees a part of a change, and no part can go missing alone.
///
/// The MAC is made with the data key it names. It keeps whoever can write to
/// the bucket from making a line, not from putting an old one back: a node
/// remembers the furthest it saw, and refuses one that [is behind](Self::is_behind).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Current {
    /// The data key new objects are sealed under.
    pub number: u64,
    /// The oldest data key number a history object may be sealed under: a
    /// reader of history refuses one below it. Never above `number`, and it
    /// never goes down. The keys below it stay, and still open here.
    pub oldest: u64,
    /// Whether the app is sealed.
    pub used: Use,
}

impl Current {
    /// Whether anything in it is lower than in `seen`: it went back.
    #[must_use]
    pub fn is_behind(&self, seen: &Self) -> bool {
        self.number < seen.number || self.oldest < seen.oldest || self.used < seen.used
    }

    /// What another node says it checked. `None`: a use that this version does
    /// not know.
    pub(crate) fn seen(seen: &wasmkeep_cluster::sealed_state::Seen) -> Option<Self> {
        Some(Self {
            number: seen.number,
            oldest: seen.oldest,
            used: Use::ALL.into_iter().find(|used| used.word() == seen.used)?,
        })
    }

    /// The line without its MAC.
    pub(crate) fn shown(self) -> String {
        self.text()
    }

    /// Reads [`Self::shown`].
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut words = text.split(' ');
        let current = Self {
            number: parse_object_name(words.next()?)?,
            oldest: parse_object_name(words.next()?)?,
            used: {
                let word = words.next()?;
                Use::ALL.into_iter().find(|used| used.word() == word)?
            },
        };
        let whole = words.next().is_none() && current.oldest <= current.number;
        whole.then_some(current)
    }

    fn text(self) -> String {
        let (number, oldest) = (object_name(self.number), object_name(self.oldest));
        format!("{number} {oldest} {}", self.used.word())
    }

    fn authenticated(self, place: &Place<'_>) -> Vec<u8> {
        let mut data = Vec::new();
        push_field(&mut data, CURRENT_MAC.as_bytes());
        for field in place.fields() {
            push_field(&mut data, field.as_bytes());
        }
        push_field(&mut data, self.text().as_bytes());
        data
    }

    /// The line for the app at `place`, made with `key`, the data key it
    /// names.
    fn sign(self, key: &DataKey, place: &Place<'_>) -> Result<Line, StateKeyError> {
        let key = mac_key(key)?;
        let mac = hmac::sign(&key, &self.authenticated(place));
        Ok(Line {
            current: self,
            mac: mac.as_ref().to_vec(),
        })
    }
}

fn mac_key(key: &DataKey) -> Result<hmac::Key, StateKeyError> {
    key.mac_key(CURRENT_MAC.as_bytes())
        .map_err(|_| StateKeyError::Cipher)
}

/// `current` as it is in the bucket, its MAC not checked yet.
#[derive(Clone, PartialEq, Eq)]
struct Line {
    current: Current,
    mac: Vec<u8>,
}

impl Line {
    fn encode(&self) -> Vec<u8> {
        format!("{} {}\n", self.current.text(), hex(&self.mac)).into_bytes()
    }

    fn decode(body: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(body).ok()?.strip_suffix('\n')?;
        let (current, mac) = text.rsplit_once(' ')?;
        Some(Self {
            current: Current::parse(current)?,
            mac: unhex(mac)?,
        })
    }

    fn check(&self, key: &DataKey, place: &Place<'_>) -> Result<(), StateKeyError> {
        let data = self.current.authenticated(place);
        hmac::verify(&mac_key(key)?, &data, &self.mac).map_err(|_| StateKeyError::Forged)
    }
}

/// What `current` holds: a line, or `None` for [`NONE`]. A field more, or a
/// use this version does not know, is corrupt on purpose: a reader that
/// passed over it could take a stricter setting for none.
fn decode_current(body: &[u8]) -> Result<Option<Line>, StateKeyError> {
    if body == NONE {
        return Ok(None);
    }
    Line::decode(body)
        .map(Some)
        .ok_or_else(|| StateKeyError::Corrupt(CURRENT.into()))
}

/// What the bucket holds of one number, by the names listed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listed {
    /// Its reservation is there.
    pub reserved: bool,
    /// The ids of the secrets keys it is wrapped under.
    pub under: BTreeSet<String>,
}

/// What [`StateKeys::wrap_again`] found and did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct WrappedAgain {
    /// Numbers that open under the secrets key now, and did not before.
    pub wrapped: Vec<u64>,
    /// Numbers that already did.
    pub already: Vec<u64>,
    /// Numbers that do not, and why. While there is one, no other secrets
    /// key may be given up. [`StateKeyError::Unwrapped`] is one too: its
    /// command may still be about to wrap it, under the key it was given,
    /// or its copies were deleted. Below `current` no command can use it any
    /// more, so it is harmless there if no object names it.
    pub lacking: Vec<(u64, StateKeyError)>,
}

/// What one read of `state-keys/current` finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Glance {
    /// It is not there. Whether the app has data keys all the same takes a
    /// listing: [`StateKeys::current`].
    Absent,
    /// It says that the app has no data key yet.
    NoKey,
    /// How the app stands, as written.
    Stands(Current),
}

/// How an app stands, and the data key that its line names, or why that does
/// not open: see [`StateKeys::stand`].
pub(crate) type Stand = (Current, Result<DataKey, StateKeyError>);

/// An app's data keys in the bucket.
#[derive(Debug, Clone)]
pub struct StateKeys {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    tenant: String,
    app: String,
    /// How old a reservation without a copy, or a probe, is before its command
    /// is taken for dead: [`retire::DEAD_AFTER`], and a field for the tests.
    dead_after: Duration,
}

impl StateKeys {
    /// App `tenant/app` under the bucket key prefix `prefix` (may be empty;
    /// slashes around it are ignored).
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str, tenant: &str, app: &str) -> Self {
        Self {
            store: crate::counted_store::counted(store),
            prefix: prefix.trim_matches('/').to_owned(),
            tenant: tenant.to_owned(),
            app: app.to_owned(),
            dead_after: retire::DEAD_AFTER,
        }
    }

    fn place(&self) -> Place<'_> {
        Place::new(&self.prefix, &self.tenant, &self.app)
    }

    fn base(&self) -> String {
        let slash = if self.prefix.is_empty() { "" } else { "/" };
        format!(
            "{}{slash}formats/{}/{}/state-keys",
            self.prefix, self.tenant, self.app
        )
    }

    /// The error of a request that asked for `doing` in the app's folder.
    fn failed(&self, doing: &'static str) -> impl Fn(object_store::Error) -> StateKeyError {
        bucket(doing, self.base())
    }

    /// Where the app's data keys are in the bucket.
    #[must_use]
    pub fn folder(&self) -> String {
        format!("{}/", self.base())
    }

    fn path(&self, name: &str) -> StorePath {
        StorePath::from(format!("{}/{name}", self.base()))
    }

    /// How the app stands, **as it is written**: what a reader without a key
    /// can say. Its MAC is not checked; [`Self::read_current`] does. `None` if
    /// the app has no data key yet, and so is not sealed.
    ///
    /// # Errors
    /// The bucket's, [`StateKeyError::Corrupt`], and
    /// [`StateKeyError::CurrentGone`].
    pub async fn current(&self) -> Result<Option<Current>, StateKeyError> {
        Ok(self.current_version().await?.0.map(|line| line.current))
    }

    /// [`Self::current`] in one request and no listing, for a reader that
    /// already knows how the app stood and asks whether that changed. The MAC
    /// is not checked: [`Self::read_current`], once it did.
    ///
    /// # Errors
    /// The bucket's, and [`StateKeyError::Corrupt`].
    pub async fn glance(&self) -> Result<Glance, StateKeyError> {
        Ok(match self.fetch(CURRENT).await? {
            None => Glance::Absent,
            Some((body, _)) => {
                decode_current(&body)?.map_or(Glance::NoKey, |line| Glance::Stands(line.current))
            }
        })
    }

    /// What the record of the app's upgrade floor says of its encryption
    /// ([`Self::mark`]), for a node: without a record, that it never was.
    ///
    /// # Errors
    /// [`StateKeyError::Bucket`]: no answer.
    pub(crate) async fn marked(&self) -> Result<Marked, StateKeyError> {
        Ok(self.marked_record().await?.unwrap_or(Marked::Never))
    }

    /// [`Self::marked`]; `None`: there is no record.
    async fn marked_record(&self) -> Result<Option<Marked>, StateKeyError> {
        let key = self.under_prefix(&floor::relative_key(&self.tenant, &self.app));
        let failed = bucket("read", key.as_ref());
        let body = match self.store.get(&key).await {
            Ok(found) => crate::apps::bounded_bytes(found, MAX_OBJECT)
                .await
                .map_err(&failed)?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => match failed(e) {
                StateKeyError::Bucket(NoAnswer::Denied { .. }) => return Ok(Some(Marked::Unclear)),
                e => return Err(e),
            },
        };
        // `None`: longer than any.
        let record = body.map(|body| floor::decode_record(Some(&body)));
        Ok(Some(match record {
            Some(Ok(Some(record))) if record.sealed => Marked::Sealed,
            Some(Ok(_)) => Marked::Never,
            Some(Err(_)) | None => Marked::Unclear,
        }))
    }

    /// Says in the record of the app's upgrade floor that the app is encrypted.
    /// Every line that says `sealed` comes after it, so a node that may not read
    /// that line, and reads the floor, never takes the app for one that is not
    /// encrypted. It stays for good, and the floor as it is.
    async fn mark(&self) -> Result<(), StateKeyError> {
        let bucket = ObjectStoreBucket::new(Arc::clone(&self.store), self.prefix.clone());
        let key = floor::relative_key(&self.tenant, &self.app);
        match floor::mark(&bucket, &key).await {
            Ok(true) => Ok(()),
            // Every command asked for a floor before it got here.
            Ok(false) => Err(StateKeyError::Bucket(
                format!(
                    "the app has no upgrade floor any more ({}): nothing written",
                    self.under_prefix(&key)
                )
                .into(),
            )),
            Err(e) => Err(StateKeyError::Bucket(e.to_string().into())),
        }
    }

    /// The record that every app has by the time a command seals it, as of one
    /// that never had any.
    #[cfg(test)]
    pub(crate) async fn with_floor(self) -> Self {
        let bucket = ObjectStoreBucket::new(Arc::clone(&self.store), self.prefix.clone());
        let key = floor::relative_key(&self.tenant, &self.app);
        let raised = floor::raise(&bucket, &key, floor::ABSENT).await;
        assert!(raised.is_ok(), "{raised:?}");
        self
    }

    /// How the app stands for a node, and the data key that `current` names,
    /// which proves it; or why that does not open. `None`: the app has no data
    /// key. `whole` is [`Self::current`]'s read, and without it
    /// [`Self::glance`]'s: an absent line is then `None`, whatever is beside it.
    /// It has `attempt` for each request that it makes; most answers take one or
    /// three.
    ///
    /// # Errors
    /// The bucket's, and what is wrong with the line alone.
    pub(crate) async fn stand(
        &self,
        keys: &[SecretsKey],
        whole: bool,
        attempt: Duration,
    ) -> Result<Option<Stand>, StateKeyError> {
        let found = within(attempt, 1, self.fetch(CURRENT)).await?;
        let line = match found {
            Some((body, _)) => decode_current(&body)?,
            // The folder, and the line once more.
            None if whole => within(attempt, 2, self.beside(None)).await?.0,
            None => None,
        };
        let Some(line) = line else {
            return Ok(None);
        };
        // Who has no key has nothing to ask for an app that is not sealed.
        let key = if keys.is_empty() && line.current.used == Use::Unused {
            Err(StateKeyError::NoSecretsKey)
        } else {
            // A copy for each secrets key, the reservation, and the listing that
            // says under which keys there is one.
            answered(within(attempt, keys.len() + 2, self.check(keys, &line)).await)?
        };
        Ok(Some((line.current, key)))
    }

    /// [`Self::current`], and the version of the object, if it is there.
    async fn current_version(
        &self,
    ) -> Result<(Option<Line>, Option<UpdateVersion>), StateKeyError> {
        let found = self.fetch(CURRENT).await?;
        self.beside(found).await
    }

    /// The line and its version, `found` being what one read of it gave: absent,
    /// it is so only with nothing beside it.
    async fn beside(
        &self,
        mut found: Option<(Vec<u8>, UpdateVersion)>,
    ) -> Result<(Option<Line>, Option<UpdateVersion>), StateKeyError> {
        if found.is_none() {
            let folder = StorePath::from(self.base());
            let beside = self.store.list(Some(&folder)).try_next().await;
            if beside.map_err(self.failed("list"))?.is_none() {
                return Ok((None, None));
            }
            // It is written before anything else there: read again, in case a
            // first key is being drawn between the two reads.
            found = self.fetch(CURRENT).await?;
        }
        let (body, version) = found.ok_or(StateKeyError::CurrentGone)?;
        Ok((decode_current(&body)?, Some(version)))
    }

    /// Every number the bucket holds something of. A name of another shape
    /// after a number still counts as something of it, so that the number
    /// is not taken again.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn list(&self) -> Result<BTreeMap<u64, Listed>, StateKeyError> {
        let metas: Vec<_> = self
            .store
            .list(Some(&StorePath::from(self.base())))
            .try_collect()
            .await
            .map_err(self.failed("list"))?;
        let mut numbers: BTreeMap<u64, Listed> = BTreeMap::new();
        for meta in &metas {
            let Some((number, suffix)) = meta
                .location
                .filename()
                .and_then(|name| name.split_once('.'))
                .and_then(|(n, suffix)| Some((parse_object_name(n)?, suffix)))
            else {
                continue;
            };
            let listed = numbers.entry(number).or_default();
            if suffix == RESERVATION {
                listed.reserved = true;
            } else if parse_object_name(suffix).is_some() {
                listed.under.insert(suffix.to_owned());
            }
        }
        Ok(numbers)
    }

    /// Data key `number`, opened with `keys`. Every copy that one of them
    /// opens is read, and they must be one key, with the id its reservation
    /// holds. A copy that does not open is passed over, with a warning, if
    /// another does; a reservation that is gone is not missed.
    ///
    /// # Errors
    /// Which copy is wrong, or which secrets keys the number is wrapped
    /// under. Never another number's key.
    pub async fn read(&self, keys: &[SecretsKey], number: u64) -> Result<DataKey, StateKeyError> {
        Ok(data_key(number, &self.open(keys, number).await?))
    }

    /// When data key `number` was drawn, in milliseconds since the epoch, by
    /// the clock of the machine that drew it: see [`age`]. Wrapped with the
    /// key, so that wrapping it again, a restore and a copy keep it.
    ///
    /// # Errors
    /// Those of [`Self::read`].
    pub async fn created_ms(&self, keys: &[SecretsKey], number: u64) -> Result<u64, StateKeyError> {
        Ok(created_ms(&self.open(keys, number).await?))
    }

    async fn open<'k>(
        &self,
        keys: impl IntoIterator<Item = &'k SecretsKey>,
        number: u64,
    ) -> Result<Plain, StateKeyError> {
        let mut opened: Option<Plain> = None;
        let mut failed = None;
        for key in keys {
            let name = copy_name(number, key.id());
            let Some((object, _)) = self.fetch(&name).await? else {
                continue;
            };
            match (
                unwrap_copy(key, &self.place(), number, &object),
                opened.as_ref(),
            ) {
                (Ok(plain), None) => opened = Some(plain),
                (Ok(plain), Some(first)) if plain == *first => {}
                (Ok(_), Some(_)) => return Err(StateKeyError::Differ(number)),
                (Err(e), _) => {
                    failed.get_or_insert(e);
                }
            }
        }
        if let Some(plain) = opened {
            if let Some(reserved) = self.reserved(number).await?
                && reserved != id_of(&plain)
            {
                return Err(StateKeyError::Differ(number));
            }
            if let Some(e) = failed {
                tracing::warn!(number, error = %e, "a wrapped copy of a data key does not open; another does");
            }
            return Ok(plain);
        }
        if let Some(e) = failed {
            return Err(e);
        }
        Err(match self.list().await?.remove(&number) {
            None => StateKeyError::Missing(number),
            Some(listed) if listed.under.is_empty() => StateKeyError::Unwrapped(number),
            Some(listed) => StateKeyError::OtherSecretsKeys {
                number,
                under: listed.under.into_iter().collect(),
            },
        })
    }

    /// The id data key `number` was reserved with.
    async fn reserved(&self, number: u64) -> Result<Option<DataKeyId>, StateKeyError> {
        let name = copy_name(number, RESERVATION);
        let Some((body, _)) = self.fetch(&name).await? else {
            return Ok(None);
        };
        std::str::from_utf8(&body)
            .ok()
            .and_then(|t| t.strip_suffix('\n'))
            .and_then(unhex)
            .and_then(|id| id.try_into().ok())
            .map(|id| Some(DataKeyId::new(id)))
            .ok_or(StateKeyError::Corrupt(name))
    }

    /// How the app stands, checked with the data key that `current` names,
    /// and that key, opened with `keys`; `None` if the app has none. A
    /// `current` whose key does not open is an error, never the number below
    /// it.
    ///
    /// # Errors
    /// Those of [`Self::current`] and [`Self::read`], and
    /// [`StateKeyError::Forged`].
    pub async fn read_current(
        &self,
        keys: &[SecretsKey],
    ) -> Result<Option<(Current, DataKey)>, StateKeyError> {
        match self.current_version().await?.0 {
            Some(line) => Ok(Some((line.current, self.check(keys, &line).await?))),
            None => Ok(None),
        }
    }

    /// The data key `line` names, which proves it.
    async fn check(&self, keys: &[SecretsKey], line: &Line) -> Result<DataKey, StateKeyError> {
        let key = self.read(keys, line.current.number).await?;
        line.check(&key, &self.place())?;
        Ok(key)
    }

    /// The app's current data key, drawn if it has none, wrapped under each
    /// of `keys` and [`Use::Unused`]: this seals nothing. Safe to run again after any failure, and by several
    /// commands at once: they all get one key.
    ///
    /// # Errors
    /// Nothing that was current before is changed by a failure.
    pub async fn first(&self, keys: &[SecretsKey]) -> Result<DataKey, StateKeyError> {
        if self.current().await?.is_none() {
            match self.draw(keys, None).await {
                Err(StateKeyError::Moved(Some(_))) => {}
                drawn => return drawn,
            }
        }
        let current = self.read_current(keys).await?;
        // The command that moved it may have died before it said so.
        self.announce().await?;
        current
            .map(|(_, key)| key)
            .ok_or(StateKeyError::Moved(None))
    }

    /// Draws the next data key, wraps it under each of `keys` and makes it
    /// current, in place of number `from`. The oldest number accepted and the
    /// use stay as they are. `keys` must have every secrets key that the
    /// current number is wrapped under. Of several at once from one number, whoever runs
    /// them, one draws and the others are told that `current` moved.
    ///
    /// # Errors
    /// [`StateKeyError::Uncovered`] for a secrets key that is not given;
    /// [`StateKeyError::Moved`] if `from` is not current any more. The
    /// current key stays as it was, but after a failed announcement, which
    /// says so.
    pub async fn rotate(&self, keys: &[SecretsKey], from: u64) -> Result<DataKey, StateKeyError> {
        self.draw(keys, Some(from)).await
    }

    async fn draw(&self, keys: &[SecretsKey], from: Option<u64>) -> Result<DataKey, StateKeyError> {
        if keys.is_empty() {
            return Err(StateKeyError::NoSecretsKey);
        }
        self.check_bucket().await?;
        let mut given_up = None;
        for _ in 0..ATTEMPTS {
            let (before, version) = self.current_version().await?;
            // What is carried on must be authentic first.
            if let Some(line) = &before {
                self.check(keys, line).await?;
            }
            let stands = before.as_ref().map(|line| line.current);
            let current = stands.map(|current| current.number);
            if current != from {
                return Err(StateKeyError::Moved(current));
            }
            let Some(version) = version else {
                // Before anything else is written, so that nothing here is
                // ever without it.
                self.create(CURRENT, NONE).await?;
                continue;
            };
            // After everything there is, whatever became of it.
            let listed = self.list().await?;
            covered(&listed, keys, current)?;
            let highest = listed.into_keys().next_back().max(current);
            if highest > current && highest != given_up {
                // Another command took a number: its work, if it lives.
                self.wait_while(from).await?;
                given_up = highest;
                continue;
            }
            let number = match highest {
                None => 0,
                Some(n) => n
                    .checked_add(1)
                    .ok_or_else(|| StateKeyError::LastNumber(object_name(n)))?,
            };
            let plain = new_key()?;
            let reservation = format!("{}\n", id_of(&plain)).into_bytes();
            let name = copy_name(number, RESERVATION);
            if !self.create(&name, &reservation).await? {
                continue; // another command was faster
            }
            for key in keys {
                self.add_copy(key, number, &plain).await?;
            }
            // Again, now that this number can be seen: a command that wraps
            // every number under another secrets key either sees it, or is
            // seen here.
            covered(&self.list().await?, keys, current)?;
            let next = Current {
                number,
                oldest: stands.map_or(0, |stands| stands.oldest),
                used: stands.map_or(Use::Unused, |stands| stands.used),
            };
            let key = data_key(number, &plain);
            let next = next.sign(&key, &self.place())?;
            self.replace_current(before, version, next).await?;
            self.announce().await?;
            return Ok(key);
        }
        Err(StateKeyError::Busy)
    }

    /// Waits as long as `current` names `from`, for [`GRACE`] at most.
    async fn wait_while(&self, from: Option<u64>) -> Result<(), StateKeyError> {
        let until = tokio::time::Instant::now() + GRACE;
        while tokio::time::Instant::now() < until {
            tokio::time::sleep(PAUSE).await;
            let current = self.current().await?.map(|current| current.number);
            if current != from {
                return Err(StateKeyError::Moved(current));
            }
        }
        Ok(())
    }

    /// Wraps every data key of the app under `with`, each opened with
    /// `keys`. Nothing is removed. One key that cannot be wrapped does not
    /// stop the others: read [`WrappedAgain::lacking`].
    ///
    /// # Errors
    /// The bucket's.
    pub async fn wrap_again(
        &self,
        keys: &[SecretsKey],
        with: &SecretsKey,
    ) -> Result<WrappedAgain, StateKeyError> {
        self.check_bucket().await?;
        // Without a `current` that can be read too: the keys are what must not
        // be lost.
        let current = answered(self.current().await)?.ok().flatten();
        let current = current.map(|current| current.number);
        let mut numbers: BTreeSet<u64> = self.list().await?.into_keys().chain(current).collect();
        let mut seen = BTreeSet::new();
        let mut done = WrappedAgain::default();
        while let Some(number) = numbers.pop_first() {
            seen.insert(number);
            let one = async {
                // Opened with all the keys there are, so that copies which
                // differ are found.
                let other = keys.iter().all(|key| key.id() != with.id());
                let every = keys.iter().chain(other.then_some(with));
                let plain = self.open(every, number).await?;
                let name = copy_name(number, with.id());
                let already = self.fetch(&name).await?.is_some();
                self.add_copy(with, number, &plain).await?;
                Ok(already)
            };
            match answered(one.await)? {
                Ok(true) => done.already.push(number),
                Ok(false) => done.wrapped.push(number),
                Err(e) => done.lacking.push((number, e)),
            }
            if numbers.is_empty() {
                // One drawn meanwhile, under fewer secrets keys.
                numbers = self.list().await?.into_keys().collect();
                numbers.retain(|number| !seen.contains(number));
            }
        }
        Ok(done)
    }

    /// Makes the copy of `plain` under `key`, if there is none, and proves
    /// the one there: read from the bucket, it opens as `plain`.
    async fn add_copy(
        &self,
        key: &SecretsKey,
        number: u64,
        plain: &Plain,
    ) -> Result<(), StateKeyError> {
        let name = copy_name(number, key.id());
        let object = wrap(key, &self.place(), number, plain)?;
        // Another command may have made it: with another nonce, but of the
        // same key.
        self.create(&name, &object).await?;
        let (stored, _) = self
            .fetch(&name)
            .await?
            .ok_or(StateKeyError::Missing(number))?;
        if unwrap_copy(key, &self.place(), number, &stored)? != *plain {
            return Err(StateKeyError::Differ(number));
        }
        Ok(())
    }

    /// Moves the app on: to a later use, or to a higher oldest number, of the
    /// data key that is current, opened with `keys`. Whether it may is the
    /// caller's to know.
    ///
    /// # Errors
    /// Those of [`Self::read_current`]; [`StateKeyError::Moved`] if `current` is not `from` any more, and
    /// [`StateKeyError::Backward`] for anything but a step forward.
    pub async fn advance(
        &self,
        keys: &[SecretsKey],
        from: Current,
        to: Current,
    ) -> Result<(), StateKeyError> {
        if to.number != from.number || to.is_behind(&from) || to.oldest > to.number {
            return Err(StateKeyError::Backward);
        }
        let (before, version) = self.current_version().await?;
        let (Some(line), Some(version)) = (&before, version) else {
            return Err(StateKeyError::Moved(None));
        };
        let key = self.check(keys, line).await?;
        // Already there: a command run again.
        if line.current != to {
            if line.current != from {
                return Err(StateKeyError::Moved(Some(line.current.number)));
            }
            let next = to.sign(&key, &self.place())?;
            self.replace_current(before, version, next).await?;
        }
        self.announce().await
    }

    /// Writes `next` in place of `before`, as read in `version`; the
    /// [mark](Self::mark) first, if it says `sealed`.
    async fn replace_current(
        &self,
        before: Option<Line>,
        version: UpdateVersion,
        next: Line,
    ) -> Result<(), StateKeyError> {
        if next.current.used > Use::Unused {
            self.mark().await?;
        }
        let mut last = None;
        for sent in 0..SENDS {
            tokio::time::sleep(PAUSE * sent).await;
            let mode = PutMode::Update(version.clone());
            let Err(e) = self.put(CURRENT, &next.encode(), mode).await else {
                return Ok(());
            };
            last = Some(e);
            match self.current_version().await {
                Ok((Some(now), _)) if now == next => return Ok(()),
                // Not landed, or not yet: the same write, on the same
                // condition, is safe to send again.
                Ok((now, _)) if now == before => {}
                Ok((now, _)) => {
                    return Err(StateKeyError::Moved(now.map(|now| now.current.number)));
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or(StateKeyError::Busy))
    }

    /// Creates `name` with `body`, never over an object that is there:
    /// `false` if one is, holding something else.
    async fn create(&self, name: &str, body: &[u8]) -> Result<bool, StateKeyError> {
        let mut last = None;
        for sent in 0..SENDS {
            tokio::time::sleep(PAUSE * sent).await;
            let Err(e) = self.put(name, body, PutMode::Create).await else {
                return Ok(true);
            };
            // Refused or not answered: it may have landed all the same (the
            // client sends a request again after a 5xx, and then meets its
            // own object).
            last = Some(e);
            match self.fetch(name).await {
                Ok(Some((found, _))) => return Ok(found == body),
                Ok(None) => {}
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or(StateKeyError::Busy))
    }

    async fn put(&self, name: &str, body: &[u8], mode: PutMode) -> Result<(), StateKeyError> {
        let options = PutOptions {
            mode,
            ..PutOptions::default()
        };
        self.store
            .put_opts(&self.path(name), PutPayload::from(body.to_vec()), options)
            .await
            .map(drop)
            .map_err(self.failed("write"))
    }

    async fn fetch(&self, name: &str) -> Result<Option<(Vec<u8>, UpdateVersion)>, StateKeyError> {
        match self.store.get(&self.path(name)).await {
            Ok(found) => {
                let version = UpdateVersion {
                    e_tag: found.meta.e_tag.clone(),
                    version: found.meta.version.clone(),
                };
                let body = crate::apps::bounded_bytes(found, MAX_OBJECT)
                    .await
                    .map_err(self.failed("read"))?
                    .ok_or_else(|| StateKeyError::Corrupt(name.to_owned()))?;
                Ok(Some((body, version)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(self.failed("read")(e)),
        }
    }

    /// Proves, on objects under `probe/state-keys/`, that the bucket refuses
    /// what every rule above counts on being refused, as a node does at its
    /// start, and that it shows an object as soon as it is written: these
    /// commands may run where no node ever did.
    async fn check_bucket(&self) -> Result<(), StateKeyError> {
        let bucket = ObjectStoreBucket::new(Arc::clone(&self.store), self.prefix.clone());
        let key = probe_key();
        let checked = check_conditional_writes(&bucket, &key).await;
        let _ = self.store.delete(&self.under_prefix(&key)).await;
        match checked {
            Ok(()) => self.probe().await.map(drop),
            Err(CheckError::Unsafe(why)) => Err(StateKeyError::Unsafe(why)),
            Err(CheckError::Unavailable(why)) => {
                // Its error does not say whether the request was denied. The
                // probe reads and writes in the same folder, and does.
                self.probe().await?;
                // The step is this crate's own words; what follows may be the
                // provider's.
                let step = why.split(": ").next().unwrap_or_default();
                Err(StateKeyError::Bucket(
                    format!("the check of its conditional writes did not pass ({step})").into(),
                ))
            }
        }
    }

    fn under_prefix(&self, key: &str) -> StorePath {
        let slash = if self.prefix.is_empty() { "" } else { "/" };
        StorePath::from(format!("{}{slash}{key}", self.prefix))
    }

    /// An object written just now: its time is what the bucket's clock says.
    /// And the proof that a HEAD sees that object though one right before it did not. A
    /// store that remembers that an object was absent would hide the mark of an
    /// opposite [`Self::retire_other_keys`], and both copies would go.
    async fn probe(&self) -> Result<ObjectMeta, StateKeyError> {
        let at = self.under_prefix(&probe_key());
        let seen = self.probe_at(&at).await;
        let _ = self.store.delete(&at).await;
        let now = seen?;
        // What an earlier command could not delete. Best effort.
        let folder = self.under_prefix(PROBES);
        let left: Vec<_> = self
            .store
            .list(Some(&folder))
            .try_collect()
            .await
            .unwrap_or_default();
        for one in left {
            let age = (now.last_modified - one.last_modified)
                .to_std()
                .unwrap_or_default();
            if age >= self.dead_after {
                let _ = self.store.delete(&one.location).await;
            }
        }
        Ok(now)
    }

    async fn probe_at(&self, at: &StorePath) -> Result<ObjectMeta, StateKeyError> {
        let folder = self.under_prefix(PROBES);
        let failed = |doing| bucket(doing, folder.as_ref());
        match self.store.head(at).await {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(failed("read")(e)),
        }
        let options = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        let body = PutPayload::from_static(b"probe\n");
        let put = self.store.put_opts(at, body, options).await;
        match (self.store.head(at).await, put) {
            // Landed, whatever its answer was.
            (Ok(meta), _) => Ok(meta),
            (_, Err(e)) => Err(failed("write")(e)),
            (Err(object_store::Error::NotFound { .. }), Ok(_)) => Err(StateKeyError::Unsafe(
                "a HEAD does not see an object that was just written, after one that found it \
                 absent (a cache in front of the bucket keeps that answer?)"
                    .into(),
            )),
            (Err(e), Ok(_)) => Err(failed("read")(e)),
        }
    }

    /// Tells the app's nodes to read `current` again.
    async fn announce(&self) -> Result<(), StateKeyError> {
        crate::apps::announce_change(self.store.as_ref(), &self.prefix, &self.tenant, &self.app)
            .await
            .map_err(|e| {
                let why = format!(
                    "state-keys/current is written; only the write of the app's change marker \
                     failed ({}), so its nodes may take up to a minute to read it",
                    bucket_description(&e)
                );
                StateKeyError::Bucket(why.into())
            })
    }
}

#[cfg(test)]
mod tests;
