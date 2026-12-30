//! How a reader without a lease opens an app's history: sealed objects with
//! the app's data keys, plain ones only while the app may still have some
//! ([ADR 0051](../../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! sections 4 and 8).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use tokio::sync::Mutex;
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::Error;
use crate::sealed::{self, Accept, DataKey, Form, ObjectName, Opened, SealedError};
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, Glance, NoAnswer, StateKeyError, StateKeys, Use};

/// Opens the history of one app. It reads how the app stands
/// (`state-keys/current`) before the first object, once: use one per command
/// or poll, not for longer.
///
/// - **Without a secrets key**, it looks at `current` in one request. An app
///   that is not sealed is read; one that is, is refused, naming the secrets
///   key it takes.
/// - **With one**, it checks `current` with the data key it names. If
///   `current` is absent, that takes one listing more: with data keys beside
///   it, the app is refused.
///
/// Without a secrets key, credentials that may not read `current` pass for an
/// app that is not sealed, with a [`warning`](Opener::warning): they may be
/// those of before, for the history alone. With one, that is an error.
///
/// Either way, a sealed object found in an app that is not sealed refuses the
/// app: what said that it is sealed is gone.
pub struct Opener {
    root: StateRoot,
    keys: StateKeys,
    secrets: Vec<SecretsKey>,
    seen: Mutex<Option<Seen>>,
}

/// Its app and the ids of the secrets keys. The bucket's client is left out: it
/// may show what it holds.
impl std::fmt::Debug for Opener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Opener")
            .field("app", &self.app())
            .field("secrets", &self.secrets)
            .finish_non_exhaustive()
    }
}

/// Where an object is read, for what may be read there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// The live app: a number below the oldest it accepts is refused, and a
    /// plain file once it takes only sealed ones.
    Live,
    /// A backup that the operator named, which may be older than a rotation
    /// or than the app's conversion (ADR 0051, section 7): neither is.
    Archive,
}

/// How the app stood when it was last read, and the data keys opened so far.
#[derive(Debug, Default)]
struct Seen {
    /// `None` for an app that is not sealed.
    current: Option<Current>,
    /// The credentials may not read it: nobody knows.
    denied: bool,
    held: BTreeMap<u64, Arc<DataKey>>,
}

/// What an object that an app takes no more is, and what to do with it: for every command
/// that meets one and does not go on without it.
pub const TAKEN_NO_MORE: &str = "It came after `--finish` had looked: from a machine whose clock \
                                 had stood still, or from somebody who may write to the bucket. An \
                                 actor opens without it, or stays closed if it may hold an \
                                 acknowledged write: a node's log says which. Copy it to a safe \
                                 place, then move it away";

/// Whether a plain file is taken: the one place that says so, from how the
/// app stands and nothing else.
const fn accept(current: Option<&Current>) -> Accept {
    match current {
        Some(Current {
            used: Use::SealedOnly,
            ..
        }) => Accept::SealedOnly,
        // Not converted yet, or not sealed.
        Some(Current {
            used: Use::Sealed | Use::Unused,
            ..
        })
        | None => Accept::PlainToo,
    }
}

impl Opener {
    /// For the app of `root` in `store`, with the secrets keys the operator
    /// gave, if any.
    #[must_use]
    pub fn new(store: &Arc<dyn ObjectStore>, root: &StateRoot, secrets: Vec<SecretsKey>) -> Self {
        Self {
            keys: StateKeys::new(Arc::clone(store), root.prefix(), root.tenant(), root.app()),
            root: root.clone(),
            secrets,
            seen: Mutex::new(None),
        }
    }

    /// For the app of `root`, its data keys at `keys` and not where its history
    /// is: those that a backup run carries.
    #[must_use]
    pub fn with_keys(keys: StateKeys, root: &StateRoot, secrets: Vec<SecretsKey>) -> Self {
        Self {
            keys,
            root: root.clone(),
            secrets,
            seen: Mutex::new(None),
        }
    }

    /// The app whose history it opens.
    pub const fn root(&self) -> &StateRoot {
        &self.root
    }

    /// Reads how the app stands, if that was not done yet, and says whether
    /// it is sealed. A command calls it before it writes a file.
    ///
    /// # Errors
    /// [`Error::NeedsKey`], [`Error::Refused`] and the bucket's.
    pub async fn look(&self) -> Result<bool, Error> {
        let mut seen = self.seen.lock().await;
        if seen.is_none() {
            *seen = Some(self.read(false).await?);
        }
        Ok(seen.as_ref().is_some_and(|seen| seen.current.is_some()))
    }

    /// What `current` said at the [`look`](Self::look), if the app is sealed:
    /// checked, since that takes a secrets key.
    pub async fn stands(&self) -> Option<Current> {
        self.seen.lock().await.as_ref()?.current
    }

    /// Why nothing is known of how the app stands, if the
    /// [`look`](Self::look) was denied.
    pub async fn denied(&self) -> Option<String> {
        let seen = self.seen.lock().await;
        let denied = seen.as_ref().is_some_and(|seen| seen.denied);
        denied.then(|| format!("the credentials may not read {}", self.folder()))
    }

    /// What to tell the operator, once, after the [`look`](Self::look), of an app read as one that is not
    /// sealed: that nobody could check, for want of permission, or that the
    /// secrets key given says otherwise.
    pub async fn warning(&self) -> Option<String> {
        let seen = self.seen.lock().await;
        let seen = seen.as_ref().filter(|seen| seen.current.is_none())?;
        if seen.denied {
            return Some(format!(
                "the credentials may not read {}, so whether {} is encrypted in the bucket was not \
                 checked: a plain object is accepted, even if the app takes only encrypted ones",
                self.folder(),
                self.app()
            ));
        }
        (!self.secrets.is_empty()).then(|| {
            format!(
                "a secrets key was given, but {}current does not say that {} is encrypted in the \
                 bucket: it is read as an app that is not, and a plain object is accepted",
                self.folder(),
                self.app()
            )
        })
    }

    /// How the app stands. Without a secrets key that is a glance, or, with
    /// `whole`, the answer to whether `current` alone is gone.
    async fn read(&self, whole: bool) -> Result<Seen, Error> {
        if self.secrets.is_empty() {
            let current = if whole {
                self.keys.current().await
            } else {
                self.keys.glance().await.map(|glance| match glance {
                    Glance::Absent | Glance::NoKey => None,
                    Glance::Stands(current) => Some(current),
                })
            };
            let current = match current {
                Err(StateKeyError::Bucket(NoAnswer::Denied { .. })) => {
                    return Ok(Seen {
                        denied: true,
                        ..Seen::default()
                    });
                }
                current => current.map_err(|e| self.refused(e))?,
            };
            // Nothing is sealed under an unused key: the app is read as
            // before, by whoever cannot check the line too.
            return match current.filter(|current| current.used > Use::Unused) {
                None => Ok(Seen::default()),
                Some(current) => Err(self.without(current.number).await),
            };
        }
        match self.keys.read_current(&self.secrets).await {
            Ok(None) => Ok(Seen::default()),
            Ok(Some((current, key))) => Ok(Seen {
                current: (current.used > Use::Unused).then_some(current),
                denied: false,
                held: BTreeMap::from([(key.number(), Arc::new(key))]),
            }),
            // Whatever the line says: nothing here can check it.
            Err(e) => Err(self.refused(e)),
        }
    }

    /// Why data key `number` does not open without a secrets key.
    async fn without(&self, number: u64) -> Error {
        match self.keys.list().await {
            Err(StateKeyError::Bucket(NoAnswer::Denied { .. })) => Error::Denied(format!(
                "{} is encrypted in the bucket and no secrets key was given; which one it takes \
                 is not known, since the credentials may not list {}",
                self.app(),
                self.folder()
            )),
            Err(e) => self.refused(e),
            Ok(mut listed) => match listed.remove(&number) {
                None => self.refused(StateKeyError::Missing(number)),
                Some(at) if at.under.is_empty() => self.refused(StateKeyError::Unwrapped(number)),
                Some(at) => self.refused(StateKeyError::OtherSecretsKeys {
                    number,
                    under: at.under.into_iter().collect(),
                }),
            },
        }
    }

    fn app(&self) -> String {
        format!("{}/{}", self.root.tenant(), self.root.app())
    }

    /// Where the app's data keys are.
    fn folder(&self) -> String {
        format!("{}formats/{}/state-keys/", self.root.prefix(), self.app())
    }

    fn refused(&self, e: StateKeyError) -> Error {
        match e {
            StateKeyError::Bucket(NoAnswer::Denied { .. }) => Error::Denied(format!(
                "{} cannot be read: the credentials may not read {}, which says how it is \
                 encrypted",
                self.app(),
                self.folder()
            )),
            StateKeyError::Bucket(e) => Error::Bucket(format!("state-keys: {e}")),
            StateKeyError::OtherSecretsKeys { number, under } => Error::NeedsKey {
                app: self.app(),
                number,
                under: under.join(" or "),
                given: match self.secrets.as_slice() {
                    [] => "none was given".into(),
                    keys => {
                        let ids: Vec<_> = keys.iter().map(SecretsKey::id).collect();
                        format!("not with what was given ({})", ids.join(" and "))
                    }
                },
            },
            StateKeyError::CurrentGone => self.keys_gone("its state-keys/current is missing"),
            e => Error::Refused(format!("{} cannot be read: {e}", self.app())),
        }
    }

    fn keys_gone(&self, what: &str) -> Error {
        Error::Refused(format!(
            "{} cannot be read: {what}. The app's data keys are kept under \
             {}, and a copy of the bucket may have them",
            self.app(),
            self.folder(),
        ))
    }

    /// Opens the object read at `path`, as `name`. `limit` is the longest LTX
    /// file the caller takes, and `place` where it was read.
    ///
    /// # Errors
    /// [`Error::Corrupt`] for the object alone; [`Error::Refused`],
    /// [`Error::Denied`] and [`Error::NeedsKey`] for the app.
    pub(super) async fn open(
        &self,
        name: &ObjectName,
        path: &StorePath,
        object: Bytes,
        limit: u64,
        place: Place,
    ) -> Result<Opened, Error> {
        let corrupt = |e: String| Error::Corrupt(format!("{path}: {e}"));
        let (accept, key, later) = match sealed::peek(&object) {
            Ok(Form::Sealed { number, .. }) => {
                let (current, key) = self.key(path, number, place).await?;
                (accept(Some(&current)), Some(key), number > current.number)
            }
            // Of a plain one, how the app stands now says nothing.
            _ if place == Place::Archive => (Accept::PlainToo, None, false),
            // Not a file this opens, for `sealed::open` to say.
            other => {
                let sealed = matches!(
                    other,
                    Err(SealedError::LaterForm(_) | SealedError::CutShort(_))
                );
                (self.taken(path, sealed).await?, None, false)
            }
        };
        let opened = sealed::open(key.as_deref(), name, object.into(), limit, accept);
        let opened = opened.map_err(|e| match e {
            // As the read itself says it of a longer one.
            SealedError::TooLong { limit, .. } => {
                corrupt(format!("object exceeds {limit} byte cap"))
            }
            // Only of the live app is one refused for being plain.
            e @ SealedError::NotSealed => corrupt(format!("{e}. {TAKEN_NO_MORE}")),
            e => corrupt(e.to_string()),
        })?;
        if later {
            return Err(self.put_back(path));
        }
        Ok(opened)
    }

    /// For an authentic object under a number that `current` does not name
    /// yet: nothing is sealed under one before. What else the line says is as
    /// old.
    fn put_back(&self, path: &StorePath) -> Error {
        self.keys_gone(&format!(
            "{path} is sealed under a later data key than its state-keys/current names: an older \
             one was put back"
        ))
    }

    /// Opens a history object that was read whole, at `place`: `object`
    /// (`wal/...` or `snapshot/...`) of the actor of `class` whose encoded
    /// name is `encoded`. What is returned is an LTX file of at most `limit`
    /// bytes, its pages not checked yet.
    ///
    /// # Errors
    /// [`Error::Corrupt`] for the object alone; [`Error::Refused`],
    /// [`Error::Denied`], [`Error::NeedsKey`] and [`Error::Bucket`] for the
    /// app and its keys.
    pub async fn open_read(
        &self,
        (class, encoded, object): (&str, &str, &str),
        bytes: Bytes,
        limit: u64,
        place: Place,
    ) -> Result<Bytes, Error> {
        let name = ObjectName::history(&self.root, class, encoded, object);
        let path = self.history_key(class, encoded, object);
        let opened = self.open(&name, &path, bytes, limit, place).await?;
        Ok(match opened {
            Opened::Plain(ltx) | Opened::Sealed { ltx, .. } => ltx.into(),
        })
    }

    /// Whether an object is sealed, for one that is not read again because a
    /// backup holds it already, and says that its form is `form`. One whose
    /// data key is not there, or does not open with what was given, is an
    /// error, as when the object is opened.
    ///
    /// # Errors
    /// As [`Self::open_read`].
    pub async fn account(
        &self,
        (class, encoded, object): (&str, &str, &str),
        form: Form,
        place: Place,
    ) -> Result<bool, Error> {
        let path = self.history_key(class, encoded, object);
        let corrupt = |e: SealedError| Error::Corrupt(format!("{path}: {e}"));
        let Form::Sealed { number, id } = form else {
            let taken = match place {
                Place::Live => self.taken(&path, false).await?,
                Place::Archive => Accept::PlainToo,
            };
            return match taken {
                Accept::PlainToo => Ok(false),
                Accept::SealedOnly => Err(corrupt(SealedError::NotSealed)),
            };
        };
        let (current, key) = self.key(&path, number, place).await?;
        if key.id() != id {
            return Err(corrupt(SealedError::OtherKey {
                number,
                sealed: id,
                held: key.id(),
            }));
        }
        if number > current.number {
            return Err(self.put_back(&path));
        }
        Ok(true)
    }

    fn history_key(&self, class: &str, encoded: &str, object: &str) -> StorePath {
        let tail = format!("{class}/{encoded}/{object}");
        StorePath::from(self.root.bucket_key(Family::History, &tail))
    }

    /// What is accepted of an object without a data key number: `sealed` if
    /// it is one all the same.
    async fn taken(&self, path: &StorePath, sealed: bool) -> Result<Accept, Error> {
        self.look().await?;
        let mut seen = self.seen.lock().await;
        let seen = seen.get_or_insert_default();
        if sealed && seen.current.is_none() {
            self.again(path, seen).await?;
        }
        Ok(accept(seen.current.as_ref()))
    }

    /// How the app stands, and the data key of the number that the object at
    /// `path` names.
    async fn key(
        &self,
        path: &StorePath,
        number: u64,
        place: Place,
    ) -> Result<(Current, Arc<DataKey>), Error> {
        self.look().await?;
        let mut seen = self.seen.lock().await;
        let seen = seen.get_or_insert_default();
        // One drawn, or an app sealed, since the look.
        if seen.current.is_none_or(|current| number > current.number) {
            self.again(path, seen).await?;
        }
        let Some(current) = seen.current else {
            return Err(self.keys_gone("nothing says that it is sealed"));
        };
        if place == Place::Live && number < current.oldest {
            return Err(Error::Corrupt(format!(
                "{path}: sealed under data key {number}, and the app takes none below {}. \
                 {TAKEN_NO_MORE}",
                current.oldest
            )));
        }
        let key = match seen.held.get(&number) {
            Some(key) => Arc::clone(key),
            None => {
                let key = match self.keys.read(&self.secrets, number).await {
                    Ok(key) => Arc::new(key),
                    // It was in use, and its copies are gone.
                    Err(StateKeyError::Unwrapped(_)) if number <= current.number => {
                        return Err(self.keys_gone(&format!(
                            "{path} is sealed under data key {number}, which has no wrapped copy \
                             left"
                        )));
                    }
                    // Nothing was ever sealed under it: the number is altered.
                    Err(e @ (StateKeyError::Missing(_) | StateKeyError::Unwrapped(_))) => {
                        return Err(Error::Corrupt(format!("{path}: altered, or {e}")));
                    }
                    Err(e) => return Err(self.refused(e)),
                };
                seen.held.insert(number, Arc::clone(&key));
                key
            }
        };
        Ok((current, key))
    }

    /// Reads again how the app stands, for the sealed object at `path` that
    /// what was read does not explain.
    async fn again(&self, path: &StorePath, seen: &mut Seen) -> Result<(), Error> {
        let now = self.read(true).await.map_err(|e| match e {
            Error::Refused(why) => Error::Refused(format!("{why}. {path} is sealed")),
            Error::Denied(why) => Error::Denied(format!("{why}. {path} is sealed")),
            e => e,
        })?;
        if now.denied {
            return Err(Error::Denied(format!(
                "{} cannot be read: {path} is sealed, no secrets key was given, and the \
                 credentials may not read {}, where the app's data keys are",
                self.app(),
                self.folder()
            )));
        }
        let Some(current) = now.current else {
            return Err(self.keys_gone(&format!(
                "{path} is sealed, and nothing says that the app is: its data keys, or its \
                 state-keys/current, are missing"
            )));
        };
        if seen
            .current
            .is_some_and(|before| current.is_behind(&before))
        {
            return Err(self.keys_gone("its state-keys/current went back while it was read"));
        }
        seen.current = Some(current);
        seen.denied = false;
        seen.held.extend(now.held);
        Ok(())
    }
}
