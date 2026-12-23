//! Which data keys an app's history is sealed under, by the first bytes of
//! each object ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! sections 7 and 8). Names and sizes do not tell, so this costs a full
//! listing and a small ranged GET per object. It needs no key, and so proves
//! nothing of an object but what it says of itself.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::{StreamExt as _, TryFutureExt as _, TryStreamExt as _};
use object_store::path::Path as StorePath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::{StateKeyError, StateKeys, bucket};
use crate::sealed::{Form, PEEK_LEN, peek};

/// Ranged GETs under way at once.
const AT_ONCE: usize = 32;
/// Unreadable objects named, of all that were counted.
const NAMED: usize = 5;

/// The objects of an app's history sealed under one data key number.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Under {
    /// How many, by the data key id they name. More than one id: two keys
    /// had this number, or somebody put objects of another app there.
    pub by_id: BTreeMap<String, u64>,
    /// One of them.
    pub example: String,
}

impl Under {
    /// How many, whatever their id.
    #[must_use]
    pub fn count(&self) -> u64 {
        self.by_id.values().sum()
    }
}

/// What an app's history is sealed under.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct History {
    /// Objects that are not sealed.
    pub plain: u64,
    /// The sealed ones, by data key number.
    pub sealed: BTreeMap<u64, Under>,
    /// Objects that are neither, or are of a later form: they may be sealed
    /// under any number.
    pub unreadable: u64,
    /// Some of those, with why.
    pub unreadable_named: Vec<String>,
}

impl History {
    /// How many objects were looked at.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.plain + self.unreadable + self.sealed.values().map(Under::count).sum::<u64>()
    }

    /// How many are sealed under a number below `oldest`.
    #[must_use]
    pub fn below(&self, oldest: u64) -> u64 {
        self.sealed.range(..oldest).map(|(_, u)| u.count()).sum()
    }

    fn add(&mut self, key: &str, form: Result<Form, String>) {
        match form {
            Ok(Form::Plain) => self.plain += 1,
            Ok(Form::Sealed { number, id }) => {
                let under = self.sealed.entry(number).or_default();
                if under.example.is_empty() {
                    key.clone_into(&mut under.example);
                }
                *under.by_id.entry(id.to_string()).or_default() += 1;
            }
            Err(why) => {
                self.unreadable += 1;
                if self.unreadable_named.len() < NAMED {
                    self.unreadable_named.push(format!("{key} ({why})"));
                }
            }
        }
    }
}

impl StateKeys {
    /// What the app's history is sealed under: every object of `actors/`,
    /// and the databases staged under `restores/`. An object that goes away
    /// meanwhile is not counted. `limit`: look at that many at most.
    ///
    /// A witness may hold bytes that are not in the bucket yet; nothing here
    /// sees them.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn history(&self, limit: Option<usize>) -> Result<History, StateKeyError> {
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let [actors, restores] =
            [Family::History, Family::Restores].map(|f| StorePath::from(root.bucket_base(f)));
        let folder = format!("{}{}", root.prefix(), root.bucket());
        let listed = self
            .store
            .list(Some(&actors))
            // Beside the staged databases are the requests, which are text.
            .chain(self.store.list(Some(&restores)).filter(|meta| {
                let other = |m: &ObjectMeta| m.location.extension() != Some("ltx");
                std::future::ready(!meta.as_ref().is_ok_and(other))
            }))
            .take(limit.unwrap_or(usize::MAX));
        let mut found = History::default();
        let mut forms = listed
            .map_err(bucket("list", &folder))
            .map_ok(|meta| {
                first_bytes(Arc::clone(&self.store), meta).map_err(bucket("read", &folder))
            })
            .try_buffer_unordered(AT_ONCE);
        while let Some((key, form)) = forms.try_next().await? {
            if let Some(form) = form {
                found.add(&key, form);
            }
        }
        Ok(found)
    }
}

type Found = (String, Option<Result<Form, String>>);

async fn first_bytes(store: Arc<dyn ObjectStore>, meta: ObjectMeta) -> object_store::Result<Found> {
    let key = meta.location.to_string();
    if meta.size == 0 {
        // No range of an empty object can be asked for.
        return Ok((key, Some(Err("empty".into()))));
    }
    let range = 0..meta.size.min(PEEK_LEN as u64);
    match store.get_range(&meta.location, range).await {
        Ok(first) => Ok((key, Some(peek(&first).map_err(|e| e.to_string())))),
        Err(object_store::Error::NotFound { .. }) => Ok((key, None)),
        Err(e) => Err(e),
    }
}
