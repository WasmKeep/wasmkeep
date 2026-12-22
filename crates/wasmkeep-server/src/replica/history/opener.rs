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
use wasmkeep_cluster::state_root::StateRoot;

use super::Error;
use crate::sealed::{self, Accept, DataKey, Form, ObjectName, Opened, SealedError};
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, Glance, StateKeyError, StateKeys, Use};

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

/// How the app stood when it was last read, and the data keys opened so far.
#[derive(Debug, Default)]
struct Seen {
    /// `None` for an app that is not sealed.
    current: Option<Current>,
    held: BTreeMap<u64, Arc<DataKey>>,
}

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

    pub(super) const fn root(&self) -> &StateRoot {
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
            let current = current.map_err(|e| self.refused(e))?;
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
                held: BTreeMap::from([(key.number(), Arc::new(key))]),
            }),
            Err(e @ StateKeyError::OtherSecretsKeys { .. }) => {
                let current = self.keys.current().await.map_err(|e| self.refused(e))?;
                match current {
                    None => Ok(Seen::default()),
                    Some(current) if current.used == Use::Unused => Ok(Seen::default()),
                    Some(_) => Err(self.refused(e)),
                }
            }
            Err(e) => Err(self.refused(e)),
        }
    }

    /// Why data key `number` does not open without a secrets key.
    async fn without(&self, number: u64) -> Error {
        match self.keys.list().await {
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

    fn refused(&self, e: StateKeyError) -> Error {
        match e {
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
             {}formats/{}/state-keys/, and a copy of the bucket may have them",
            self.app(),
            self.root.prefix(),
            self.app(),
        ))
    }

    /// Opens the object read at `path`, as `name`. `limit` is the longest LTX
    /// file the caller takes.
    ///
    /// # Errors
    /// [`Error::Corrupt`] for the object alone; [`Error::Refused`] and
    /// [`Error::NeedsKey`] for the app.
    pub(super) async fn open(
        &self,
        name: &ObjectName,
        path: &StorePath,
        object: Bytes,
        limit: u64,
    ) -> Result<Opened, Error> {
        let corrupt = |e: String| Error::Corrupt(format!("{path}: {e}"));
        let (accept, key, later) = match sealed::peek(&object) {
            Ok(Form::Sealed { number, .. }) => {
                let (current, key) = self.key(path, number).await?;
                (accept(Some(&current)), Some(key), number > current.number)
            }
            // Not a file this opens, for `sealed::open` to say.
            other => {
                let sealed = matches!(
                    other,
                    Err(SealedError::LaterForm(_) | SealedError::CutShort(_))
                );
                (self.stands(path, sealed).await?, None, false)
            }
        };
        let opened = sealed::open(key.as_deref(), name, object.into(), limit, accept);
        let opened = opened.map_err(|e| match e {
            // As the read itself says it of a longer one.
            SealedError::TooLong { limit, .. } => {
                corrupt(format!("object exceeds {limit} byte cap"))
            }
            e => corrupt(e.to_string()),
        })?;
        if later {
            // Nothing is sealed under a number before `current` names it, and
            // this one is authentic. What else the line says is as old.
            return Err(self.keys_gone(&format!(
                "{path} is sealed under a later data key than its state-keys/current names: an \
                 older one was put back"
            )));
        }
        Ok(opened)
    }

    /// What is accepted of an object without a data key number: `sealed` if
    /// it is one all the same.
    async fn stands(&self, path: &StorePath, sealed: bool) -> Result<Accept, Error> {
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
    async fn key(&self, path: &StorePath, number: u64) -> Result<(Current, Arc<DataKey>), Error> {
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
        if number < current.oldest {
            return Err(Error::Corrupt(format!(
                "{path}: sealed under data key {number}, and the app takes none below {}",
                current.oldest
            )));
        }
        let key = match seen.held.get(&number) {
            Some(key) => Arc::clone(key),
            None => {
                let key = match self.keys.read(&self.secrets, number).await {
                    Ok(key) => Arc::new(key),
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
            e => e,
        })?;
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
        seen.held.extend(now.held);
        Ok(())
    }
}
