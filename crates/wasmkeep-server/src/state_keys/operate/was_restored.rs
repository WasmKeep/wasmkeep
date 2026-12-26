//! `state was-restored`: an operator says that the whole app was restored by a `wasmkeep`
//! before 0.20, which left no word of it ([`wasmkeep_cluster::was_restored`]). Without it,
//! each actor that has not run since keeps a `--finish` from ending: nothing tells it from
//! one that was removed.

use std::collections::BTreeSet;

use futures_util::TryStreamExt as _;
use wasmkeep_cluster::object_store::written_key;
use wasmkeep_cluster::was_restored::{self, WasRestored};

use super::finish::shown;
use super::*;
use crate::actor::resealing::{Unowned, unowned};
use wasmkeep_cluster::replication::Listing;
use wasmkeep_cluster::state_root::Family;

/// Actors named.
const NAMED: usize = 10;

/// The actors without an ownership record whose history opens, and of which nothing says
/// whether they were restored or removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WithoutARecord {
    /// How many.
    pub actors: u64,
    /// Some of them, `<class>/<name>`.
    pub named: Vec<String>,
}

impl Operator {
    /// Lists the app's history and its ownership records. It reads no object of either.
    ///
    /// # Errors
    /// The bucket's, or [`OperateError::NotSealed`]: only then does it matter.
    pub async fn without_a_record(&self) -> Result<WithoutARecord, OperateError> {
        self.check_app().await?;
        if self.keys.current().await?.is_none() {
            return Err(OperateError::NotSealed);
        }
        let floor = self.generation_floor().await?;
        let restored = self.restored().await?.map(|to| to.generation);
        let mut found = Vec::new();
        let mut last: Option<(String, Vec<String>)> = None;
        // An actor's objects come one after another: stores list in key order.
        let base = self.full_root().bucket_base(Family::History);
        let mut listed = self.listed(&base);
        loop {
            let next = listed.try_next().await?;
            let split = next.as_deref().map(|key| {
                let mut parts = key.rsplitn(3, '/');
                let (name, kind) = (parts.next(), parts.next());
                let object = kind.zip(name).map(|(kind, name)| format!("{kind}/{name}"));
                (parts.next().unwrap_or_default().to_owned(), object)
            });
            let same = split.as_ref().map(|(folder, _)| folder) == last.as_ref().map(|(f, _)| f);
            if !same && let Some((folder, keys)) = last.take() {
                let listing = Listing::from_keys(keys.iter().map(String::as_str));
                if unowned(&listing, floor, restored) == Unowned::Removed {
                    found.push(folder);
                }
            }
            let Some((folder, object)) = split else { break };
            let (_, keys) = last.get_or_insert((folder, Vec::new()));
            keys.extend(object);
        }
        drop(listed);
        // After the history: an actor that began meanwhile has one.
        let base = self.full_root().bucket_base(Family::Owners);
        let owned: BTreeSet<String> = self.listed(&base).try_collect().await?;
        found.retain(|folder| !owned.contains(folder));
        let named = found.iter().take(NAMED).map(|folder| shown(folder));
        Ok(WithoutARecord {
            actors: found.len() as u64,
            named: named.collect(),
        })
    }

    /// Says that all of those that are there now are actors' own, and has the nodes look
    /// again. Safe to run again: it then speaks of what is there by then.
    ///
    /// # Errors
    /// As [`Self::without_a_record`], and a restore of the app or of an actor that has not
    /// ended. Nothing is written then.
    pub async fn was_restored(&self) -> Result<WasRestored, OperateError> {
        self.check_no_restore().await?;
        if self.keys.current().await?.is_none() {
            return Err(OperateError::NotSealed);
        }
        let generation = self.generation_floor().await?;
        let at_ms = self.bucket_now().await?;
        let said = WasRestored { generation, at_ms };
        let root = self.full_root();
        let key = root.whole(&was_restored::key(&root));
        let body = said.encode();
        let put = self.store.put(&StorePath::from(key), body.into()).await;
        put.map_err(|e| OperateError::App(format!("the bucket: {e}")))?;
        // A hint: without it they come to it with their next round, within a day.
        let _ = self.ask_to_look_again().await;
        Ok(said)
    }

    /// The keys below the folder `base`, relative to it and as they were written, in the
    /// order the store lists them.
    fn listed<'a>(
        &'a self,
        base: &str,
    ) -> impl futures_util::Stream<Item = Result<String, OperateError>> + Unpin + use<'a> {
        let at = StorePath::from(base);
        let folder = format!("{at}/");
        let listed = self.store.list(Some(&at));
        listed
            .map_ok(move |meta| {
                let key = written_key(&folder, &meta.location);
                key.unwrap_or_else(|| meta.location.to_string())
            })
            .map_err(|e| OperateError::App(format!("listing the app: {e}")))
    }
}
