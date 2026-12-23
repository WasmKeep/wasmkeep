//! An app's data keys in a backup run, and in the app that a run is restored
//! into ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 7).
//!
//! A run keeps the objects of `state-keys/` as they are, by name: a key stays
//! wrapped, and nothing here writes one in the clear. They open as those of
//! the prefix the run was made from, so [`StateKeys::carried`] puts them back
//! under it, in memory, and every reader of an app's keys reads them there.
//!
//! What a restore writes only ever adds to an app, and every step of it can be
//! run again:
//!
//! - everything that can be refused is refused by [`StateKeys::plan_adoption`],
//!   which writes nothing;
//! - each data key of the run is reserved in the target under its own number
//!   and id, wrapped under each secrets key given and read back, before
//!   `current` names one of them, and all that before any history object;
//! - `current` never goes back, and never to `sealed-only`: the restore that
//!   undoes this one may hold plain history.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::{
    CURRENT, Current, Listed, MAX_OBJECT, NONE, Plain, RESERVATION, StateKeyError, StateKeys, Use,
    answered, copy_name, covered, id_of, parse_copy, parse_object_name, unhex,
};
use crate::sealed::{DataKey, DataKeyId};
use crate::secrets::SecretsKey;

/// The objects under an app's `state-keys/` that a backup run keeps, by name.
pub type Carried = BTreeMap<String, String>;

/// What a restore brings to an app: see [`StateKeys::adopt`].
#[derive(Debug, Clone, Copy)]
pub struct Bring<'a> {
    /// The run's data keys, from [`StateKeys::carried`].
    pub run: &'a StateKeys,
    /// The secrets keys that open them.
    pub opens: &'a [SecretsKey],
    /// The numbers that the history to be restored is sealed under.
    pub needed: &'a BTreeSet<u64>,
    /// The target is not the app the run was made from, but a copy of it: it
    /// gets a data key of its own, so that what it writes does not open there.
    pub copy: bool,
}

/// What [`StateKeys::adopt`] does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Adoption {
    /// How the target stood; `None`: not sealed, and without a data key.
    pub before: Option<Current>,
    /// How it stands after, but for the number if one [is drawn](Self::draws).
    pub after: Current,
    /// How the app stood when the run was made.
    pub run: Current,
    /// Whether the target then draws the next number, for itself alone.
    pub draws: bool,
    /// Data keys of the run that no object to be restored needs, and that do
    /// not open: they are not brought.
    pub left_out: Vec<(u64, StateKeyError)>,
}

/// [`Adoption`], and the keys it brings.
struct Look {
    adoption: Adoption,
    keys: Vec<(u64, Plain)>,
}

/// Whether a run may hold an object of this name under `state-keys/`.
fn is_named(name: &str) -> bool {
    name == CURRENT
        || name.split_once('.').is_some_and(|(number, suffix)| {
            let suffix = suffix == RESERVATION || parse_object_name(suffix).is_some();
            parse_object_name(number).is_some() && suffix
        })
}

impl StateKeys {
    /// Everything of the app's data keys that a backup must keep, and how the
    /// app stands, checked with `keys`. For a run whose history was copied
    /// before this is called: a number is current, and has its copies, before
    /// anything is sealed under it, so each one that history names is in here.
    ///
    /// A copy that has not the form of one is left out, with a warning: another
    /// of its number is what opens it, and the caller checks that one does.
    ///
    /// # Errors
    /// Those of [`Self::read_current`]; [`StateKeyError::CurrentGone`] too if
    /// the app has no data key.
    pub async fn carry(&self, keys: &[SecretsKey]) -> Result<(Current, Carried), StateKeyError> {
        // The line before the listing: what it names is listed then.
        let (line, _) = self.current_version().await?;
        let line = line.ok_or(StateKeyError::CurrentGone)?;
        self.check(keys, &line).await?;
        let corrupt = |name: &str| StateKeyError::Corrupt(name.to_owned());
        let text = |name: &str, body| String::from_utf8(body).map_err(|_| corrupt(name));
        let mut carried = Carried::new();
        carried.insert(CURRENT.into(), text(CURRENT, line.encode())?);
        for (number, listed) in self.list().await? {
            // Its form is checked. One that is gone is not missed.
            if listed.reserved
                && let Some(id) = self.reserved(number).await?
            {
                carried.insert(copy_name(number, RESERVATION), format!("{id}\n"));
            }
            for id in listed.under {
                let name = copy_name(number, &id);
                let body = match answered(self.fetch(&name).await)? {
                    Ok(Some((body, _))) => body,
                    // Since the listing: a secrets key was given up.
                    Ok(None) => continue,
                    Err(e) => {
                        tracing::warn!(number, error = %e, "a damaged copy of a data key is not in the backup");
                        continue;
                    }
                };
                match parse_copy(&name, &id, &body) {
                    Ok(_) => drop(carried.insert(name.clone(), text(&name, body)?)),
                    Err(e @ StateKeyError::LaterForm(_)) => return Err(e),
                    Err(e) => {
                        tracing::warn!(number, error = %e, "a damaged copy of a data key is not in the backup");
                    }
                }
            }
        }
        Ok((line.current, carried))
    }

    /// The data keys that a run of `tenant/app` carries, in memory: `prefix`
    /// is the one of the bucket the run was made from, wherever its archive is
    /// now. Nothing of them is checked but their names.
    ///
    /// # Errors
    /// [`StateKeyError::Corrupt`] for an object that a run does not hold, and
    /// [`StateKeyError::CurrentGone`].
    pub async fn carried(
        prefix: &str,
        tenant: &str,
        app: &str,
        carried: &Carried,
    ) -> Result<Self, StateKeyError> {
        let keys = Self::new(Arc::new(InMemory::new()), prefix, tenant, app);
        if !carried.contains_key(CURRENT) {
            return Err(StateKeyError::CurrentGone);
        }
        for (name, body) in carried {
            if !is_named(name) || body.len() > MAX_OBJECT {
                return Err(StateKeyError::Corrupt(name.clone()));
            }
            let body = PutPayload::from(body.clone().into_bytes());
            let put = keys.store.put(&keys.path(name), body).await;
            put.map_err(keys.failed("write"))?;
        }
        Ok(keys)
    }

    /// Wraps again, in a run's data keys (`self`, in memory), each one that
    /// `secrets` do not open and that `live`, the app the run is of, still has
    /// under one of them. So a run made before a secrets key was given up opens
    /// without that key, as long as the app is there. Only a key of the same
    /// number and the same data key id is the same one. Nothing is written to
    /// `live`.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn borrow_from(
        &self,
        live: &Self,
        secrets: &[SecretsKey],
    ) -> Result<(), StateKeyError> {
        let Some(with) = secrets.first() else {
            return Ok(());
        };
        for number in self.list().await?.into_keys() {
            let Err(StateKeyError::OtherSecretsKeys { .. }) = self.open(secrets, number).await
            else {
                continue;
            };
            let Ok(Some(id)) = self.reserved(number).await else {
                continue;
            };
            if let Ok(plain) = answered(live.open(secrets, number).await)?
                && id_of(&plain) == id
            {
                self.add_copy(with, number, &plain).await?;
            }
        }
        Ok(())
    }

    /// What [`Self::adopt`] would do to this app, or why it would refuse.
    /// Writes nothing.
    ///
    /// # Errors
    /// Those of [`Self::adopt`].
    pub async fn plan_adoption(
        &self,
        secrets: &[SecretsKey],
        bring: Bring<'_>,
    ) -> Result<Adoption, StateKeyError> {
        Ok(self.look_at(secrets, bring).await?.adoption)
    }

    async fn look_at(
        &self,
        secrets: &[SecretsKey],
        bring: Bring<'_>,
    ) -> Result<Look, StateKeyError> {
        if secrets.is_empty() {
            return Err(StateKeyError::NoSecretsKey);
        }
        for key in secrets {
            if self.is_retired(key).await? {
                return Err(StateKeyError::Retired(key.id().to_owned()));
            }
        }
        let run = bring.run.read_current(bring.opens).await?;
        let (run, _) = run.ok_or(StateKeyError::CurrentGone)?;
        // What is carried on must be authentic first.
        let (line, _) = self.current_version().await?;
        if let Some(line) = &line {
            self.check(secrets, line).await?;
        }
        let before = line.map(|line| line.current);
        let mut here = self.list().await?;
        covered(&here, secrets, before.map(|current| current.number))?;

        let mut keys = Vec::new();
        let mut left_out = Vec::new();
        let there = bring.run.list().await?;
        if let Some(gone) = bring.needed.iter().find(|n| !there.contains_key(n)) {
            return Err(StateKeyError::Missing(*gone));
        }
        for number in there.into_keys() {
            match answered(bring.run.open(bring.opens, number).await)? {
                Ok(plain) => {
                    let listed = here.remove(&number);
                    self.free_or_same(secrets, number, &plain, listed).await?;
                    keys.push((number, plain));
                }
                Err(e) if bring.needed.contains(&number) => return Err(e),
                Err(e) => left_out.push((number, e)),
            }
        }
        // Whatever the run's line says, `sealed` at least, since its history
        // is, and no more than that: see the module.
        let after = match before {
            None => Current {
                used: Use::Sealed,
                ..run
            },
            Some(before) => Current {
                number: before.number.max(run.number),
                oldest: before.oldest.max(run.oldest),
                used: before.used.max(Use::Sealed),
            },
        };
        let draws = bring.copy && keys.iter().any(|(number, _)| *number == after.number);
        let adoption = Adoption {
            before,
            after,
            run,
            draws,
            left_out,
        };
        Ok(Look { adoption, keys })
    }

    /// Whether data key `number` is `plain` here, or nothing yet.
    async fn free_or_same(
        &self,
        secrets: &[SecretsKey],
        number: u64,
        plain: &Plain,
        listed: Option<Listed>,
    ) -> Result<(), StateKeyError> {
        if listed.is_none() {
            return Ok(());
        }
        let reserved = self.reserved(number).await?;
        if reserved.is_some_and(|id| id != id_of(plain)) {
            return Err(StateKeyError::Taken(number));
        }
        match self.open(secrets, number).await {
            Ok(here) if here == *plain => Ok(()),
            Ok(_) => Err(StateKeyError::Taken(number)),
            // The id says that it is the same one: its copies come back, or
            // one more is made.
            Err(StateKeyError::Unwrapped(_) | StateKeyError::OtherSecretsKeys { .. })
                if reserved.is_some() =>
            {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Brings the data keys of a backup run to this app, wrapped under each of
    /// `secrets`, and moves `current` on: field by field, the higher number, the
    /// higher oldest number and the later use, `sealed` at least, and
    /// `sealed-only` only if it said so here already. A [copy](Bring::copy)
    /// then draws a number of its own, unless it has one above the run's.
    ///
    /// Called with no node serving the app, and before anything of the run's
    /// history is written. Run again after any failure, it goes on. What it
    /// returns last is how the app stands now, and its current data key.
    ///
    /// # Errors
    /// [`StateKeyError::Taken`] if a number is another key here;
    /// [`StateKeyError::Missing`], [`StateKeyError::OtherSecretsKeys`] and the
    /// others of [`Self::read`] for a needed key that does not open;
    /// [`StateKeyError::Uncovered`] and [`StateKeyError::Retired`] for
    /// `secrets` that are not those of this app; those of
    /// [`Self::read_current`] for either.
    pub async fn adopt(
        &self,
        secrets: &[SecretsKey],
        bring: Bring<'_>,
    ) -> Result<(Adoption, Current, DataKey), StateKeyError> {
        let Look { adoption, keys } = self.look_at(secrets, bring).await?;
        self.check_bucket().await?;
        if self.current_version().await?.1.is_none() {
            // Before anything else there, as when a first key is drawn.
            self.create(CURRENT, NONE).await?;
        }
        for (number, plain) in &keys {
            let id = format!("{}\n", id_of(plain)).into_bytes();
            if !self.create(&copy_name(*number, RESERVATION), &id).await? {
                return Err(StateKeyError::Taken(*number));
            }
            for key in secrets {
                self.add_copy(key, *number, plain).await?;
            }
        }
        // Again, now that these can be seen, as when a key is drawn.
        let before = adoption.before.map(|current| current.number);
        covered(&self.list().await?, secrets, before)?;

        let (line, version) = self.current_version().await?;
        let stands = line.as_ref().map(|line| line.current);
        if stands != Some(adoption.after) {
            let Some(version) = version.filter(|_| stands == adoption.before) else {
                return Err(StateKeyError::Moved(before));
            };
            let key = self.read(secrets, adoption.after.number).await?;
            let next = adoption.after.sign(&key, &self.place())?;
            self.replace_current(line, version, next).await?;
        }
        if adoption.draws {
            self.rotate(secrets, adoption.after.number).await?;
        } else {
            self.announce().await?;
        }
        let stands = self.read_current(secrets).await?;
        let (current, key) = stands.ok_or(StateKeyError::CurrentGone)?;
        Ok((adoption, current, key))
    }
}

impl DataKeyId {
    /// The id that is written so: 32 lowercase hex digits, as `Display` does.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let id = Self::new(unhex(text)?.try_into().ok()?);
        (id.to_string() == text).then_some(id)
    }
}
