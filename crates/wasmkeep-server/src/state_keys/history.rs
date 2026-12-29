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
use wasmkeep_cluster::replication::{Listing, segment_key, snapshot_key};
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::{StateKeyError, StateKeys, bucket};
use crate::sealed::{Form, PEEK_LEN, SealedError, peek};

/// Ranged GETs under way at once.
const AT_ONCE: usize = 32;
/// Unreadable objects named, of all that were counted.
const NAMED: usize = 5;
/// The keys one page of a listing holds on S3.
const PAGE: usize = 1_000;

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
    /// One of them.
    pub plain_example: String,
    /// The sealed ones, by data key number.
    pub sealed: BTreeMap<u64, Under>,
    /// Objects that are neither, or are of a later form: they may be sealed
    /// under any number.
    pub unreadable: u64,
    /// Some of those, with why.
    pub unreadable_named: Vec<String>,
    /// Objects in the actors' folders that are no history by their names: no reader opens
    /// one, and none was looked at. Not in any count above.
    pub other: u64,
    /// Some of those.
    pub other_named: Vec<String>,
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

    pub(super) fn add(&mut self, key: &str, form: Option<Result<Form, String>>) {
        let Some(form) = form else {
            self.other += 1;
            if self.other_named.len() < NAMED {
                self.other_named.push(key.to_owned());
            }
            return;
        };
        match form {
            Ok(Form::Plain) => {
                self.plain += 1;
                if self.plain_example.is_empty() {
                    key.clone_into(&mut self.plain_example);
                }
            }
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
    /// What the app's history is sealed under: every segment and snapshot in
    /// `actors/`, and the databases staged under `restores/`. An object that goes away
    /// meanwhile is not counted. `limit`: look at that many at most.
    ///
    /// A witness may hold bytes that are not in the bucket yet; nothing here
    /// sees them.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn history(&self, limit: Option<usize>) -> Result<History, StateKeyError> {
        let mut found = History::default();
        self.each(limit, |meta, form| found.add(meta.location.as_ref(), form))
            .await?;
        Ok(found)
    }

    /// Calls `on` with each of those objects and its first bytes; `None`: by its name it
    /// is no history, and was not read.
    pub(super) async fn each(
        &self,
        limit: Option<usize>,
        mut on: impl FnMut(&ObjectMeta, Option<Result<Form, String>>),
    ) -> Result<(), StateKeyError> {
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
        let of_actors = format!("{actors}/");
        // `<class>/<name>/<object>`: what the readers' own parser takes for history.
        let is_history = |meta: &ObjectMeta| {
            let Some(key) = meta.location.as_ref().strip_prefix(&of_actors) else {
                return true;
            };
            let object = key.splitn(3, '/').nth(2);
            object.is_some_and(crate::actor::resealing::is_history)
        };
        let mut forms = listed
            .map_err(bucket("list", &folder))
            .map_ok(|meta| {
                let history = is_history(&meta);
                first_bytes(Arc::clone(&self.store), meta, history).map_err(bucket("read", &folder))
            })
            .try_buffer_unordered(AT_ONCE);
        while let Some((meta, form)) = forms.try_next().await? {
            match form {
                Looked::Form(form) => on(&meta, Some(form)),
                Looked::NoHistory => on(&meta, None),
                Looked::Gone => {}
            }
        }
        Ok(())
    }
}

impl StateKeys {
    /// Every file of the app, as its key in the bucket, and whether it is encrypted, by its first
    /// bytes. One that goes away meanwhile is not there.
    fn file_forms(
        &self,
    ) -> impl futures_util::Stream<Item = Result<(String, bool), StateKeyError>> {
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let folder = StorePath::from(format!("{}{}blobs", root.prefix(), root.bucket()));
        let at = folder.to_string();
        let (listed, store) = (self.store.list(Some(&folder)), Arc::clone(&self.store));
        let listed = listed.map_err(bucket("list", at.clone()));
        listed
            .map_ok(move |meta| {
                let (store, at) = (Arc::clone(&store), at.clone());
                async move {
                    let key = meta.location.to_string();
                    // No first byte to ask for.
                    if meta.size == 0 {
                        return Ok(Some((key, false)));
                    }
                    match store.get_range(&meta.location, 0..8).await {
                        Ok(first) => Ok(Some((key, crate::sealed::file::is_sealed(&first)))),
                        Err(object_store::Error::NotFound { .. }) => Ok(None),
                        Err(e) => Err(bucket("read", at)(e)),
                    }
                }
            })
            .try_buffer_unordered(AT_ONCE)
            .try_filter_map(|found| std::future::ready(Ok(found)))
    }

    /// The first of the app's files that is there encrypted; `None`: none is.
    ///
    /// # Errors
    /// The bucket's.
    pub(super) async fn sealed_file(&self) -> Result<Option<String>, StateKeyError> {
        let mut files = std::pin::pin!(self.file_forms());
        while let Some((key, sealed)) = files.try_next().await? {
            if sealed {
                return Ok(Some(key));
            }
        }
        Ok(None)
    }

    /// How many of the app's files are in the clear, and some of them.
    ///
    /// # Errors
    /// The bucket's.
    pub(crate) async fn plain_files(&self) -> Result<(u64, Vec<String>), StateKeyError> {
        let (mut count, mut named) = (0, Vec::new());
        let mut files = std::pin::pin!(self.file_forms());
        while let Some((key, sealed)) = files.try_next().await? {
            if !sealed {
                count += 1;
                if named.len() < NAMED {
                    named.push(key);
                }
            }
        }
        Ok((count, named))
    }

    /// One object of the app's history, by its first bytes, for an app that
    /// nothing says is sealed: the newest of the first actor listed, as far as
    /// one page of the listing goes. The newest, since an app is sealed from
    /// some moment on, and its older objects stay plain until they are
    /// converted. `None` without any history. It shows an app that is sealed;
    /// a plain object does not show one that is not.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn sample(
        &self,
    ) -> Result<Option<(String, Result<Form, SealedError>)>, StateKeyError> {
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let base = StorePath::from(root.bucket_base(Family::History));
        let folder = format!("{base}/");
        // S3's paginated stream must not be polled again after its end.
        let mut listed = self.store.list(Some(&base)).fuse().take(PAGE);
        let mut actor = None;
        let mut objects: BTreeMap<String, ObjectMeta> = BTreeMap::new();
        while let Some(meta) = listed.try_next().await.map_err(bucket("list", &folder))? {
            let key = meta.location.as_ref().strip_prefix(&folder);
            // `<class>/<name>/<object>`; anything else is no actor's.
            let Some((at, object)) = key.and_then(|key| {
                let (class, rest) = key.split_once('/')?;
                let (name, object) = rest.split_once('/')?;
                Some((format!("{class}/{name}"), object.to_owned()))
            }) else {
                continue;
            };
            if *actor.get_or_insert_with(|| at.clone()) != at {
                break;
            }
            // An empty one says nothing of its form.
            if meta.size > 0 {
                objects.insert(object, meta);
            }
        }
        let names = Listing::from_keys(objects.keys().map(String::as_str));
        let segments = names.segments.iter().map(|s| (s.id, segment_key(s)));
        let snapshots = names.snapshots.iter().map(|id| (*id, snapshot_key(*id)));
        let newest = segments
            .chain(snapshots)
            .max_by_key(|(id, _)| (id.txid, id.generation))
            .and_then(|(_, key)| objects.remove(&key));
        let Some(meta) = newest else { return Ok(None) };
        let range = 0..meta.size.min(PEEK_LEN as u64);
        match self.store.get_range(&meta.location, range).await {
            Ok(first) => Ok(Some((meta.location.to_string(), peek(&first)))),
            // Collected since.
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(bucket("read", &folder)(e)),
        }
    }
}

enum Looked {
    Form(Result<Form, String>),
    /// By its name; not read.
    NoHistory,
    Gone,
}

async fn first_bytes(
    store: Arc<dyn ObjectStore>,
    meta: ObjectMeta,
    history: bool,
) -> object_store::Result<(ObjectMeta, Looked)> {
    let looked = if history {
        let form = form_of(store.as_ref(), &meta.location, meta.size).await?;
        form.map_or(Looked::Gone, Looked::Form)
    } else {
        Looked::NoHistory
    };
    Ok((meta, looked))
}

/// What the object of `size` at `location` says it is, by its first bytes, or why it
/// is nothing; `None`: it is gone.
pub(crate) async fn form_of(
    store: &dyn ObjectStore,
    location: &StorePath,
    size: u64,
) -> object_store::Result<Option<Result<Form, String>>> {
    if size == 0 {
        // No range of an empty object can be asked for.
        return Ok(Some(Err("empty".into())));
    }
    let range = 0..size.min(PEEK_LEN as u64);
    match store.get_range(location, range).await {
        Ok(first) => Ok(Some(peek(&first).map_err(|e| e.to_string()))),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}
