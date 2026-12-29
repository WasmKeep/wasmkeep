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
//! - only the data keys that something restored needs are brought. Each is
//!   reserved in the target under its own number and id, wrapped under each
//!   secrets key given and read back, before `current` moves, and all that
//!   before any history object;
//! - where the target has another key of a number, its own stays. The objects
//!   of that number are sealed again as they are written
//!   ([`Adoption::seals_again`]), so an app and its copy can both draw keys and
//!   the copy still be made anew from the app;
//! - a copy never seals under a key that it was brought, not even if the restore
//!   stops: the number it draws for itself is reserved, wrapped and proven
//!   before `current` moves, straight to it;
//! - `current` never goes back, and never to `sealed-only`: the restore that
//!   undoes this one may hold plain history.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::{
    ATTEMPTS, CURRENT, Current, FilesUse, Listed, MAX_OBJECT, NONE, OfFiles, Plain, Proven as _,
    RESERVATION, StateKeyError, StateKeys, Turn, Use, answered, copy_name, covered, id_of, new_key,
    object_name, parse_copy, parse_object_name, unhex,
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
    /// The numbers that the history to be restored is sealed under, and its files.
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
    /// How it stands after. The number may be a higher one if it
    /// [is drawn](Self::draws).
    pub after: Current,
    /// How the app stood when the run was made.
    pub run: Current,
    /// Whether that number is a new one, that the target draws for itself.
    pub draws: bool,
    /// Needed numbers that are another key in the target, or that it cannot
    /// tell: they are not brought.
    pub other: BTreeSet<u64>,
}

impl Adoption {
    /// Whether an object of the run sealed under `number` is sealed again under
    /// the target's current data key: the target has another key of that number,
    /// or takes it no more.
    #[must_use]
    pub fn seals_again(&self, number: u64) -> bool {
        number < self.after.oldest || self.other.contains(&number)
    }

    /// Whether a file of the run sealed under `number` (`None`: in the clear) opens in the
    /// target as it is. One that does not is not to be written: no file is sealed again.
    #[must_use]
    pub fn takes_file(&self, number: Option<u64>) -> bool {
        match (number, self.after.files) {
            (None, files) => files.is_none_or(|files| files.used < FilesUse::SealedOnly),
            // It would be handed out as it lies there.
            (Some(_), None) => false,
            (Some(number), Some(files)) => number >= files.oldest && !self.other.contains(&number),
        }
    }
}

/// [`Adoption`], and the keys it brings.
struct Look {
    adoption: Adoption,
    keys: BTreeMap<u64, Plain>,
}

/// What the target has of a number of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Here {
    /// Nothing.
    Nothing,
    /// The same key, or what is left of it: its copies come back.
    Same,
    /// Another key, something that cannot be told to be the same one, or one of
    /// which a copy is damaged.
    Other,
}

/// What the target's line says of files once `run` is brought there. As strict as the stricter
/// of the two: a run of an app that takes no file in the clear holds none. `apart`: the two drew
/// data keys of their own, so the run's oldest number says nothing of the target's.
fn files_after(before: Option<Current>, run: Current, apart: bool) -> Option<OfFiles> {
    let here = before.and_then(|before| before.files);
    let Some(theirs) = run.files else { return here };
    let oldest = match (before, here) {
        (Some(_), Some(here)) if apart => here.oldest,
        (Some(_), None) if apart => 0,
        (_, here) => here.map_or(0, |here| here.oldest).max(theirs.oldest),
    };
    Some(OfFiles {
        used: here.map_or(theirs.used, |here| here.used.max(theirs.used)),
        oldest,
    })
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
        let before = line.as_ref().map(|line| line.current);
        let here = self.list().await?;
        let there = bring.run.list().await?;
        covered(&here, secrets, before.map(|current| current.number))?;

        // What the app's own place has seen is not forgotten: its run may know of
        // a later number than the target does. Last, and only if it is the app of
        // the run by all the numbers before.
        let latest = !bring.copy && before.is_none_or(|before| run.number >= before.number);
        let mut keys = BTreeMap::new();
        let mut other = BTreeSet::new();
        let needed = bring.needed.iter().map(|number| (*number, true));
        for (number, needed) in needed.chain(latest.then_some((run.number, false))) {
            if !needed && !other.is_empty() {
                continue;
            }
            if !there.contains_key(&number) {
                return Err(StateKeyError::Missing(number));
            }
            let plain = bring.run.open(bring.opens, number).await?;
            let listed = here.contains_key(&number);
            match self.has(secrets, number, &plain, listed).await? {
                Here::Nothing | Here::Same => drop(keys.insert(number, plain)),
                Here::Other => drop(other.insert(number)),
            }
        }
        // The two have drawn keys apart: the run's oldest number is about its
        // own, and says nothing of the target's.
        let apart = bring.copy || !other.is_empty();
        let oldest = match before {
            None => run.oldest,
            Some(before) if apart => before.oldest,
            Some(before) => before.oldest.max(run.oldest),
        };
        // Files are not written again after a rotation: a key below the oldest of history may
        // be that of one.
        let files = files_after(before, run, apart);
        let lowest = files.map_or(oldest, |files| files.oldest.min(oldest));
        keys.retain(|number, _| *number >= lowest);
        let top = keys.keys().next_back().copied();
        let draws = apart
            && match &line {
                None => true,
                Some(line) => {
                    let own = line.current.number;
                    top.is_some_and(|top| top > own)
                        || self.is_in(bring, secrets, &there, own).await?
                }
            };
        let number = if draws {
            let taken = here.keys().chain(there.keys()).copied();
            let highest = taken.chain(before.map(|before| before.number)).max();
            match highest {
                None => 0,
                Some(n) => n
                    .checked_add(1)
                    .ok_or_else(|| StateKeyError::LastNumber(object_name(n)))?,
            }
        } else {
            before.map_or(run.number, |before| before.number.max(top.unwrap_or(0)))
        };
        // Whatever the run's line says, `sealed` at least, since its history
        // is, and no more than that: see the module.
        let after = Current {
            number,
            oldest,
            used: before.map_or(Use::Sealed, |before| before.used.max(Use::Sealed)),
            files,
            // The target's own, while it stands as it stood.
            turn: before
                .filter(|before| before.files == files)
                .map_or_else(Turn::default, |before| before.turn),
        };
        let adoption = Adoption {
            before,
            after,
            run,
            draws,
            other,
        };
        Ok(Look { adoption, keys })
    }

    /// Whether data key `number` of this app is one of the run's, or cannot be
    /// told not to be: the app then draws one, which costs a number.
    async fn is_in(
        &self,
        bring: Bring<'_>,
        secrets: &[SecretsKey],
        there: &BTreeMap<u64, Listed>,
        number: u64,
    ) -> Result<bool, StateKeyError> {
        if !there.contains_key(&number) {
            return Ok(false);
        }
        let theirs = match answered(bring.run.reserved(number).await)? {
            Ok(Some(id)) => Some(id),
            _ => {
                let opened = bring.run.open(bring.opens, number).await;
                answered(opened)?.ok().map(|plain| id_of(&plain))
            }
        };
        let own = answered(self.open(secrets, number).await)?;
        Ok(match (theirs, own) {
            (Some(theirs), Ok(own)) => id_of(&own) == theirs,
            _ => true,
        })
    }

    /// What this app has of data key `number`, which is `plain` in the run.
    async fn has(
        &self,
        secrets: &[SecretsKey],
        number: u64,
        plain: &Plain,
        listed: bool,
    ) -> Result<Here, StateKeyError> {
        if !listed {
            return Ok(Here::Nothing);
        }
        let reserved = answered(self.reserved(number).await)?.ok().flatten();
        if reserved.is_some_and(|id| id != id_of(plain)) {
            return Ok(Here::Other);
        }
        // One copy that opens says which key it is, and another that does not
        // would have to be written over: the number is not relied on.
        for key in secrets {
            let one = self.open(std::slice::from_ref(key), number).await;
            match answered(one)? {
                Ok(_)
                | Err(StateKeyError::Unwrapped(_) | StateKeyError::OtherSecretsKeys { .. }) => {}
                Err(_) => return Ok(Here::Other),
            }
        }
        Ok(match answered(self.open(secrets, number).await)? {
            Ok(here) if here == *plain => Here::Same,
            // The id says that it is the same one: its copies come back, or
            // one more is made.
            Err(StateKeyError::Unwrapped(_) | StateKeyError::OtherSecretsKeys { .. })
                if reserved.is_some() =>
            {
                Here::Same
            }
            // Nothing is written over, and nothing here is needed: what is
            // restored is sealed under another number.
            _ => Here::Other,
        })
    }

    /// Brings to this app the data keys of a backup run that `bring` needs,
    /// wrapped under each of `secrets`, and moves `current` on.
    ///
    /// Where the run was made, that is field by field: the higher number, the
    /// higher oldest number and the later use, `sealed` at least, and
    /// `sealed-only` only if it said so here already. In a
    /// [copy](Bring::copy), or once the app has another key of a needed number,
    /// `current` stays at a number of the app's own, or moves to one that is
    /// drawn for it, above every number of both; and the oldest number of a line
    /// that is there stays.
    ///
    /// Called with no node serving the app, and before anything of the run's
    /// history is written. Run again after any failure, it goes on: at most a
    /// number that nothing uses is left behind. What it returns last is how the
    /// app stands now, and its current data key.
    ///
    /// # Errors
    /// [`StateKeyError::Missing`], [`StateKeyError::OtherSecretsKeys`] and the
    /// others of [`Self::read`] for a needed key that the run does not open;
    /// [`StateKeyError::Uncovered`] and [`StateKeyError::Retired`] for
    /// `secrets` that are not those of this app, and
    /// [`StateKeyError::RetiredMeanwhile`]; those of
    /// [`Self::read_current`] for either; [`StateKeyError::Taken`] if another
    /// command draws keys here meanwhile.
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
            if !self.reserve(secrets, *number, plain).await? {
                return Err(StateKeyError::Taken(*number));
            }
        }
        let mut after = adoption.after;
        if adoption.draws {
            after.number = self.own_number(secrets, after.number).await?;
        }
        // Again, now that these can be seen: whoever gives a secrets key up, or
        // wraps every number under another, either sees them or is seen here.
        for key in secrets {
            if self.is_retired(key).await? {
                return Err(StateKeyError::RetiredMeanwhile(key.id().to_owned()));
            }
        }
        let before = adoption.before.map(|current| current.number);
        covered(&self.list().await?, secrets, before)?;

        let (line, version) = self.current_version().await?;
        let stands = line.as_ref().map(|line| line.current);
        if stands != Some(after) {
            let Some(version) = version.filter(|_| stands == adoption.before) else {
                return Err(StateKeyError::Moved(stands.map(|current| current.number)));
            };
            let key = self.read(secrets, after.number).await?;
            let next = after.sign(&key, &self.place())?;
            self.replace_current(line, version, next).await?;
        }
        self.announce().await?;
        let stands = self.read_current(secrets).await?;
        let (current, key) = stands.ok_or(StateKeyError::CurrentGone)?;
        Ok((adoption, current, key))
    }

    /// Takes `number` for `plain` and wraps it under each of `secrets`, each
    /// copy read back; `false` if the number is another key's.
    async fn reserve(
        &self,
        secrets: &[SecretsKey],
        number: u64,
        plain: &Plain,
    ) -> Result<bool, StateKeyError> {
        let id = format!("{}\n", id_of(plain)).into_bytes();
        if !self.create(&copy_name(number, RESERVATION), &id).await? {
            return Ok(false);
        }
        for key in secrets {
            self.add_copy(key, number, plain).await?;
        }
        Ok(true)
    }

    /// A new data key, under the first free number from `number` on.
    async fn own_number(
        &self,
        secrets: &[SecretsKey],
        mut number: u64,
    ) -> Result<u64, StateKeyError> {
        let plain = new_key()?;
        for _ in 0..ATTEMPTS {
            if self.reserve(secrets, number, &plain).await? {
                return Ok(number);
            }
            number = number
                .checked_add(1)
                .ok_or_else(|| StateKeyError::LastNumber(object_name(number)))?;
        }
        Err(StateKeyError::Busy)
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
