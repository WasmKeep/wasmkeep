//! The end of a change of secrets key, for data keys
//! ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 7): finding every app that has some, and removing the copies made
//! under the key that goes, once each data key opens under the one that is
//! kept. This is the only code that deletes anything of a data key.
//!
//! No run deletes the last copy that opens, another run in the opposite
//! direction included. Before its first delete a run writes, for good, that
//! the other secrets keys are given up (`state-keys-retired/<id>`), and only
//! then reads whether the one it keeps is. If it is not, then an opposite run
//! has yet to write that it is, so will read this run's mark afterwards, and
//! stops. That rests on a HEAD seeing what was written before it, one that was
//! absent a moment ago included: it is tried first, and the run refuses a
//! bucket where it does not. The bucket has no delete on a condition, and a mark that went away
//! again would let a slow run through: so it stays.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, PutPayload};

use super::{
    ATTEMPTS, Listed, PAUSE, RESERVATION, SENDS, StateKeyError, StateKeys, answered, bucket,
    copy_name,
};
use crate::secrets::SecretsKey;

/// A reservation this old, by the bucket's clock, with no copy beside it, is
/// that of a command that died: one that lives writes its copies right after,
/// and gives up on a request after some minutes at most.
pub(super) const DEAD_AFTER: Duration = Duration::from_secs(15 * 60);

/// What [`StateKeys::kept_under`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Kept {
    /// Numbers read from the bucket and opened with the kept key alone.
    pub open: BTreeSet<u64>,
    /// Numbers that do not open with it, and why. While there is one, the
    /// other secrets key may be all that opens it.
    pub lacking: Vec<(u64, StateKeyError)>,
    /// Numbers that were reserved, have no copy, and cannot matter: their
    /// command can use them no more, and no object of the history names them.
    pub unused: BTreeSet<u64>,
}

impl Kept {
    /// Whether the other secrets keys may be given up, for this app.
    #[must_use]
    pub fn is_whole(&self) -> bool {
        self.lacking.is_empty()
    }
}

/// What [`StateKeys::retire_other_keys`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Retired {
    /// Copies under other secrets keys, deleted.
    pub deleted: usize,
    /// Numbers drawn under the key that goes while it ran, and wrapped under
    /// the one that is kept.
    pub wrapped: Vec<u64>,
    /// What it found. Nothing was deleted unless it [is whole](Kept::is_whole)
    /// or a number appeared while it ran.
    pub kept: Kept,
}

impl StateKeys {
    /// Whether the app has anything under `state-keys/`: a data key, one
    /// being drawn, or what is left of one.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn any(&self) -> Result<bool, StateKeyError> {
        let folder = StorePath::from(self.base());
        let first = self.store.list(Some(&folder)).try_next().await;
        Ok(first.map_err(self.failed("list"))?.is_some())
    }

    fn retired_folder(&self) -> String {
        format!("{}-retired", self.base())
    }

    fn retired_path(&self, secrets_key_id: &str) -> StorePath {
        StorePath::from(format!("{}/{secrets_key_id}", self.retired_folder()))
    }

    /// Whether a run of [`Self::retire_other_keys`] gave this secrets key up.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn is_retired(&self, key: &SecretsKey) -> Result<bool, StateKeyError> {
        match self.store.head(&self.retired_path(key.id())).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(bucket("read", self.retired_folder())(e)),
        }
    }

    /// Writes that secrets key `id` is given up, unless that is there. It is
    /// there once this returns.
    pub(super) async fn mark_retired(&self, id: &str) -> Result<(), StateKeyError> {
        let at = self.retired_path(id);
        let mut last = None;
        for sent in 0..SENDS {
            tokio::time::sleep(PAUSE * sent).await;
            let options = PutOptions {
                mode: PutMode::Create,
                ..PutOptions::default()
            };
            let Err(e) = self
                .store
                .put_opts(&at, PutPayload::from_static(b"retired\n"), options)
                .await
            else {
                return Ok(());
            };
            last = Some(bucket("write", self.retired_folder())(e));
            // Refused because it is there, or landed unanswered.
            match self.store.head(&at).await {
                Ok(_) => return Ok(()),
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => last = Some(bucket("read", self.retired_folder())(e)),
            }
        }
        Err(last.unwrap_or(StateKeyError::Busy))
    }

    /// Those of `numbers` whose reservation is so old, by the bucket's clock,
    /// that the command that made it is dead.
    async fn dead(&self, numbers: &BTreeSet<u64>) -> Result<BTreeSet<u64>, StateKeyError> {
        let mut dead = BTreeSet::new();
        if numbers.is_empty() {
            return Ok(dead);
        }
        let now = self.probe().await?.last_modified;
        for &number in numbers {
            let at = self.path(&copy_name(number, RESERVATION));
            match self.store.head(&at).await {
                Ok(meta) => {
                    let age = (now - meta.last_modified).to_std().unwrap_or_default();
                    if age >= self.dead_after {
                        dead.insert(number);
                    }
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(self.failed("read")(e)),
            }
        }
        Ok(dead)
    }

    /// Which data keys open with `keep` alone. With `old`, the keys that go,
    /// each is opened with those too: two copies that differ are no key. It
    /// changes nothing of the app.
    ///
    /// A number that is reserved and has no copy counts as lacking: its
    /// command may be about to wrap it under the key that goes, or its copies
    /// were deleted. Two kinds do not count, once no object of the history
    /// names them: one below `current`, which no command can use any more, and
    /// one whose reservation is older than any command runs ([`DEAD_AFTER`]).
    /// Finding out reads the first bytes of all objects, so it is done only for
    /// such a number.
    ///
    /// # Errors
    /// [`StateKeyError::Retired`] if `keep` itself was given up, and the
    /// bucket's.
    pub async fn kept_under(
        &self,
        keep: &SecretsKey,
        old: &[SecretsKey],
    ) -> Result<Kept, StateKeyError> {
        if self.is_retired(keep).await? {
            return Err(StateKeyError::Retired(keep.id().to_owned()));
        }
        let key = std::slice::from_ref(keep);
        // Only an authentic line, or `none`, says what is not in use.
        let stands = answered(self.read_current(key).await)?.ok();
        let stands = stands.map(|current| current.map(|(line, _)| line.number));
        // What it names must open too, even if nothing is left of it.
        let named = answered(self.current().await)?.ok().flatten();
        let named = named.map(|line| line.number);
        let listed: BTreeSet<u64> = self.list().await?.into_keys().chain(named).collect();
        let mut kept = Kept::default();
        let mut unwrapped = BTreeSet::new();
        for number in listed {
            let mut opened = self.open(key, number).await;
            if opened.is_ok() && !old.is_empty() {
                opened = self.open(key.iter().chain(old), number).await;
            }
            match answered(opened)? {
                Ok(_) => drop(kept.open.insert(number)),
                Err(StateKeyError::Unwrapped(_)) => drop(unwrapped.insert(number)),
                Err(e) => kept.lacking.push((number, e)),
            }
        }
        let below = |n: &u64| stands.flatten().is_some_and(|current| *n < current);
        let above: BTreeSet<u64> = unwrapped.iter().copied().filter(|n| !below(n)).collect();
        let dead = match stands {
            Some(_) => self.dead(&above).await?,
            None => BTreeSet::new(),
        };
        let idle = |n: &u64| below(n) || dead.contains(n);
        let history = if unwrapped.iter().any(idle) {
            Some(self.history(None).await?)
        } else {
            None
        };
        for number in unwrapped {
            // An object that cannot be read may be sealed under any number.
            let named = history
                .as_ref()
                .is_none_or(|h| h.unreadable > 0 || h.sealed.contains_key(&number));
            if idle(&number) && !named {
                kept.unused.insert(number);
            } else {
                kept.lacking
                    .push((number, StateKeyError::Unwrapped(number)));
            }
        }
        kept.lacking.sort_by_key(|(number, _)| *number);
        Ok(kept)
    }

    /// Deletes every copy that is not under `keep`, once each data key of the
    /// app was read from the bucket and opened with it: the last step of a
    /// change of secrets key. While one does not, nothing is deleted, and
    /// [`Kept::lacking`] names it.
    ///
    /// A command that holds the key that goes, and not `keep`, may draw a data
    /// key while this runs, which that key alone would open. So `current` is
    /// read and the numbers are listed again right before each delete, and
    /// after the last. One found then is wrapped under `keep` too if `old`, the
    /// key that goes, is given and opens it, and all is looked at again; else it
    /// is lacking, and nothing more is deleted. The last request is always a
    /// look that found nothing new and nothing left to delete.
    ///
    /// Of two runs that each keep what the other gives up, at least one is
    /// refused before it deletes anything: see the module.
    ///
    /// # Errors
    /// [`StateKeyError::Retired`], [`StateKeyError::StillThere`], and the
    /// bucket's: [`StateKeyError::Stopped`] once it began to mark the keys that
    /// go. The marks stay, since a run the other way may have read them. Run
    /// again, it goes on.
    pub async fn retire_other_keys(
        &self,
        keep: &SecretsKey,
        old: &[SecretsKey],
    ) -> Result<Retired, StateKeyError> {
        let mut retired = Retired::default();
        let mut given_up = BTreeSet::new();
        match self.retire(keep, old, &mut retired, &mut given_up).await {
            Err(StateKeyError::Bucket(why)) if !given_up.is_empty() => {
                Err(StateKeyError::Stopped {
                    why,
                    given_up: given_up.into_iter().collect(),
                    deleted: retired.deleted,
                })
            }
            ended => ended.map(|()| retired),
        }
    }

    /// [`Self::retire_other_keys`], which notes in `retired` what it did, and
    /// in `given_up` the keys it marks, before it does.
    async fn retire(
        &self,
        keep: &SecretsKey,
        old: &[SecretsKey],
        retired: &mut Retired,
        given_up: &mut BTreeSet<String>,
    ) -> Result<(), StateKeyError> {
        retired.kept = self.kept_under(keep, old).await?;
        let mut wrapped_again = 0;
        let mut marked: BTreeSet<String> = BTreeSet::new();
        // Each copy is deleted once: this ends.
        let mut deleted = BTreeSet::new();
        while retired.kept.is_whole() {
            if let Some(listed) = self.look(keep, &mut retired.kept).await? {
                let Some(copy) = other_copy(&listed, &retired.kept, keep) else {
                    return Ok(());
                };
                let ids = listed.into_values().flat_map(|at| at.under);
                let others: BTreeSet<String> = ids
                    .filter(|id| id != keep.id() && !marked.contains(id))
                    .collect();
                if !others.is_empty() {
                    if marked.is_empty() {
                        // The marks rest on what a HEAD sees.
                        self.check_bucket().await?;
                    }
                    for id in &others {
                        given_up.insert(id.clone());
                        self.mark_retired(id).await?;
                    }
                    // Only now, and before any delete.
                    if self.is_retired(keep).await? {
                        return Err(StateKeyError::Retired(keep.id().to_owned()));
                    }
                    marked.extend(others);
                    continue; // look again, right before the delete
                }
                match self.store.delete(&self.path(&copy)).await {
                    Ok(()) => retired.deleted += 1,
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(self.failed("delete")(e)),
                }
                if !deleted.insert(copy.clone()) {
                    return Err(StateKeyError::StillThere(copy));
                }
                continue;
            }
            if old.is_empty() {
                break;
            }
            wrapped_again += 1;
            if wrapped_again > ATTEMPTS {
                return Err(StateKeyError::Busy);
            }
            // An opposite run may be what took the copy: not made again.
            if self.is_retired(keep).await? {
                return Err(StateKeyError::Retired(keep.id().to_owned()));
            }
            let again = self.wrap_again(old, keep).await?;
            retired.wrapped.extend(again.wrapped);
            retired.kept = self.kept_under(keep, old).await?;
        }
        Ok(())
    }

    /// Looks again: a number that was not there, or whose copy under `keep` is
    /// gone, is lacking, the one `current` names included. What is listed, if
    /// there is none. The listing comes last: a key has its copy before
    /// `current` names it.
    async fn look(
        &self,
        keep: &SecretsKey,
        kept: &mut Kept,
    ) -> Result<Option<BTreeMap<u64, Listed>>, StateKeyError> {
        let current = answered(self.current().await)?.ok().flatten();
        let current = current.map(|line| line.number);
        let listed = self.list().await?;
        for number in listed.keys().copied().chain(current) {
            let under = listed.get(&number).map(|listed| &listed.under);
            let open = kept.open.contains(&number) && under.is_some_and(|u| u.contains(keep.id()));
            // For good, unless a copy came after all.
            let unused = kept.unused.contains(&number) && under.is_none_or(BTreeSet::is_empty);
            if open || unused || kept.lacking.iter().any(|(n, _)| *n == number) {
                continue;
            }
            kept.open.remove(&number);
            kept.unused.remove(&number);
            // Proven or not, it was not there before: whoever drew it may still
            // be at work, so all is looked at again.
            let why = match answered(self.open(std::slice::from_ref(keep), number).await)? {
                Ok(_) => StateKeyError::Moved(Some(number)),
                Err(e) => e,
            };
            kept.lacking.push((number, why));
        }
        Ok(kept.is_whole().then_some(listed))
    }
}

/// A copy that is not under `keep`, of a number proven to open with it.
fn other_copy(listed: &BTreeMap<u64, Listed>, kept: &Kept, keep: &SecretsKey) -> Option<String> {
    let mut proven = listed.iter().filter(|(n, _)| kept.open.contains(n));
    proven.find_map(|(number, at)| {
        let other = at.under.iter().find(|id| *id != keep.id())?;
        Some(copy_name(*number, other))
    })
}

/// Every app under `prefix` that has anything under `state-keys/`
/// (`tenant/app`), whether it has secrets, or was deleted, or not. An app
/// whose `current` is lost is one too. One listing for the tenants, one per
/// tenant, and one per app that has anything under `formats/`.
///
/// # Errors
/// The bucket's.
pub async fn apps_with_data_keys(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Vec<(String, String)>, StateKeyError> {
    let prefix = prefix.trim_matches('/');
    let slash = if prefix.is_empty() { "" } else { "/" };
    let root = StorePath::from(format!("{prefix}{slash}formats"));
    let folders = async |of: &StorePath| {
        let listed = store.list_with_delimiter(Some(of)).await;
        let failed = bucket("list", of.as_ref());
        listed.map(|l| l.common_prefixes).map_err(failed)
    };
    let mut out = Vec::new();
    for tenant in folders(&root).await? {
        for app in folders(&tenant).await? {
            let (Some(t), Some(a)) = (tenant.filename(), app.filename()) else {
                continue;
            };
            if StateKeys::new(Arc::clone(store), prefix, t, a)
                .any()
                .await?
            {
                out.push((t.to_owned(), a.to_owned()));
            }
        }
    }
    out.sort();
    Ok(out)
}
