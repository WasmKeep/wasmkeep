//! Garbage collection of old deploy artifacts (ADR 0012; layout
//! from ADR 0013), and marker-protected static assets (ADR 0030).
//!
//! Asset collection marks before listing deploys, uses bucket time for
//! retention, and reads every remaining version's manifest and index before
//! deleting an unused object. Unknown or unreadable references stop the pass.
//!
//! The first rule takes only versions in the current version's lineage
//! (its `previous` chain), never a directory outside it: one a concurrent
//! deploy is still writing, or one a deploy left behind when it failed, is
//! left to the second rule below. The current version and the [`KEEP_PREVIOUS`] before it are
//! kept, since rollback walks that chain; older ancestors go once their
//! manifest is older than the retention window. Each is deleted manifest
//! first, so a half-deleted version has no manifest and no node loads it.
//!
//! **Versions outside the lineage** (#483): a version a rollback stepped
//! back from, a directory a failed deploy left, the versions behind one
//! whose manifest is gone. A second rule ([`AppRef::collect_orphans_at`])
//! deletes such a directory, only when all of these hold:
//!
//! - the lineage is known to its end: the walk from `current` meets no
//!   manifest that is present but unreadable (perhaps from a newer
//!   WasmKeep, whose `previous` may name it), no id that is not one, and
//!   no cycle; otherwise nothing outside it is deleted;
//! - its name is an id a deploy generates (16 lowercase hex digits), so
//!   nothing else beside the versions (`current`, `secrets`, `_assets`,
//!   the app's markers) is ever a candidate, and it holds only objects
//!   directly under it;
//! - it is not a child of the current version (a manifest whose
//!   `previous` is `current`'s version). A deploy only ever writes, or
//!   finds already written and points `current` at, a version whose
//!   `previous` is the `current` it read (a version id hashes its
//!   `previous`), so the directories a deploy may adopt are exactly those
//!   children. The version just rolled back from is one of them too;
//! - it has a manifest. A directory without one is never collected: its
//!   `previous` cannot be read, and a deploy retried on the same
//!   `current` writes the same id, keeps the components already there
//!   with their old times (`put_once`) and checks only its manifest
//!   before it switches, so no age makes such a directory safe. A deploy
//!   that failed before its manifest stays as residue;
//! - every object in it is older than the retention window;
//! - `current` is the same version and `seq` as when the pass began,
//!   read again before the directory and before each of its deletes.
//!
//! No node needs such a directory: nodes load only the version `current`
//! names, and a rollback walks the lineage. What is left is one race, as
//! for the lineage rule: a rollback that makes the directory's parent
//! current and a deploy that adopts the directory, both between one read
//! of `current` and the delete after it.

use std::collections::HashSet;
use std::time::Duration;

use futures_util::TryStreamExt;
use object_store::ObjectStoreExt;

use super::{AppRef, DeployError, bucket};

/// Versions kept before the current one, for rollbacks.
pub const KEEP_PREVIOUS: usize = 5;

impl AppRef {
    /// Deletes the versions in the current version's lineage beyond the
    /// current one and the `keep_previous` before it, once each stopped
    /// being current more than `retention` ago (when the version after it
    /// was written), and the directories outside the lineage that no deploy
    /// can adopt any more (the module's "Versions outside the lineage"),
    /// then collects unused assets. Returns the version count;
    /// [`Self::collect`] also returns the asset count.
    ///
    /// Run by `wasmkeep deploy` after every deploy and rollback, never by
    /// nodes. The walk follows `previous` while it names a plain version id
    /// and the manifest reads; it stops at a version whose manifest is
    /// missing (a half-deleted one: it is a candidate, its leftovers are
    /// finished off) and before one whose manifest is there but unreadable
    /// (perhaps from a newer WasmKeep: never deleted). Candidates go oldest
    /// first, so a pass cut short leaves only versions no walk reaches.
    /// `current` is read again before each version: if it changed (another
    /// deploy or a rollback), the pass stops.
    pub async fn collect_versions(
        &self,
        keep_previous: usize,
        retention: Duration,
    ) -> Result<usize, DeployError> {
        Ok(self.collect(keep_previous, retention).await?.0)
    }

    async fn collect_versions_at(
        &self,
        keep_previous: usize,
        retention: Duration,
        now_ms: i64,
        start: Option<tokio::time::Instant>,
    ) -> Result<usize, DeployError> {
        let Some(current) = self.current().await? else {
            return Ok(0);
        };
        let mut lineage = Vec::new();
        let mut seen = HashSet::new();
        let mut at = Some(current.version.clone());
        while let Some(version) = at {
            if !is_version_id(&version) || !seen.insert(version.clone()) {
                break; // not a key deploys write, or a cycle: stop
            }
            at = match self.manifest(&version).await {
                Ok(manifest) => manifest.previous,
                Err(DeployError::Corrupt(_)) => {
                    let present = match self.store.head(&self.manifest_path(&version)).await {
                        Ok(_) => true,
                        Err(object_store::Error::NotFound { .. }) => false,
                        Err(e) => return Err(bucket(e)),
                    };
                    if present {
                        break; // unreadable, not missing: keep it
                    }
                    None
                }
                Err(e) => return Err(e),
            };
            lineage.push(version);
        }
        let cutoff =
            now_ms.saturating_sub(i64::try_from(retention.as_millis()).unwrap_or(i64::MAX));
        let mut deleted = 0;
        // Oldest first; each with the version after it (its successor).
        for index in (keep_previous.saturating_add(1)..lineage.len()).rev() {
            if start.is_some_and(expired) {
                break;
            }
            let (version, successor) = (&lineage[index], &lineage[index - 1]);
            match self.current().await? {
                Some(now) if now.version == current.version && now.seq == current.seq => {}
                _ => break, // another deploy or a rollback: stop here
            }
            if !retention.is_zero() {
                // When this version stopped being current: when its
                // successor's manifest was written.
                match self.store.head(&self.manifest_path(successor)).await {
                    Ok(meta) if meta.last_modified.timestamp_millis() <= cutoff => {}
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => continue,
                    Err(e) => return Err(bucket(e)),
                }
            }
            let manifest = self.manifest_path(version);
            let had_manifest = match self.store.head(&manifest).await {
                Ok(_) => true,
                // A pass that stopped after the manifest: no node can load
                // this version, so finishing its deletion is safe.
                Err(object_store::Error::NotFound { .. }) => false,
                Err(e) => return Err(bucket(e)),
            };
            // The manifest first: from here on no node loads this version.
            if start.is_some_and(expired) {
                break;
            }
            match self.store.delete(&manifest).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(bucket(e)),
            }
            let rest: Vec<_> = self
                .store
                .list(Some(&self.path(version)))
                .try_collect()
                .await
                .map_err(bucket)?;
            if !had_manifest && rest.is_empty() {
                continue; // already gone
            }
            for object in rest {
                if start.is_some_and(expired) {
                    return Ok(deleted);
                }
                match self.store.delete(&object.location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(bucket(e)),
                }
            }
            deleted += 1;
        }
        Ok(deleted)
    }

    fn manifest_path(&self, version: &str) -> object_store::path::Path {
        self.path(&format!("{version}/manifest"))
    }

    /// Deletes the version directories outside the current version's
    /// lineage that no deploy can still adopt, once each is older than
    /// `retention`, measured against `now_ms` (see the module's "Versions
    /// outside the lineage"). Returns
    /// how many went. Stops at `start`'s deadline, or once `current`
    /// changes.
    async fn collect_orphans_at(
        &self,
        retention: Duration,
        now_ms: i64,
        start: Option<tokio::time::Instant>,
    ) -> Result<usize, DeployError> {
        let Some(current) = self.current().await? else {
            return Ok(0);
        };
        let Some(lineage) = self.whole_lineage(&current.version).await? else {
            return Ok(0);
        };
        let listed = self
            .store
            .list_with_delimiter(Some(&self.path("")))
            .await
            .map_err(bucket)?;
        let mut orphans: Vec<String> = listed
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(str::to_owned))
            .filter(|id| is_generated_id(id) && !lineage.contains(id))
            .collect();
        orphans.sort();
        let window = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
        let cutoff = now_ms.saturating_sub(window);
        let mut deleted = 0;
        for version in orphans {
            if start.is_some_and(expired) || !self.still_current(&current).await? {
                break;
            }
            let objects: Vec<object_store::ObjectMeta> = self
                .store
                .list(Some(&self.path(&version)))
                .try_collect()
                .await
                .map_err(bucket)?;
            let inside = format!("{}/", self.path(&version));
            // Only objects directly in the directory, as deploys write.
            if objects.is_empty()
                || objects.iter().any(|o| {
                    o.location
                        .as_ref()
                        .strip_prefix(&inside)
                        .is_none_or(|rest| rest.is_empty() || rest.contains('/'))
                })
            {
                continue;
            }
            let manifest = self.manifest_path(&version);
            // Without a manifest: never (a retried deploy may adopt it).
            if !objects.iter().any(|o| o.location == manifest) {
                continue;
            }
            match self.manifest(&version).await {
                // A child of `current`: a deploy may adopt it.
                Ok(m) if m.previous.as_deref() == Some(current.version.as_str()) => continue,
                Ok(_) => {}
                // Unreadable (perhaps newer), or gone since the listing.
                Err(DeployError::Corrupt(_)) => continue,
                Err(e) => return Err(e),
            }
            let newest = objects
                .iter()
                .map(|o| o.last_modified.timestamp_millis())
                .max()
                .unwrap_or(i64::MAX);
            if newest > cutoff {
                continue;
            }
            if start.is_some_and(expired) || !self.still_current(&current).await? {
                break;
            }
            // The manifest first: from here on no deploy finds it written.
            match self.store.delete(&manifest).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(bucket(e)),
            }
            for object in objects.iter().filter(|o| o.location != manifest) {
                if start.is_some_and(expired) || !self.still_current(&current).await? {
                    return Ok(deleted);
                }
                match self.store.delete(&object.location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(bucket(e)),
                }
            }
            deleted += 1;
        }
        Ok(deleted)
    }

    /// Whether `current` is still the version and `seq` read as `then`.
    async fn still_current(&self, then: &super::Current) -> Result<bool, DeployError> {
        Ok(matches!(
            self.current().await?,
            Some(now) if now.version == then.version && now.seq == then.seq
        ))
    }

    /// Every version of `current`'s lineage, if it is known to its end:
    /// `None` if the walk meets a manifest present but unreadable, an id
    /// that is not one, or a cycle. A missing manifest ends it (a version
    /// half deleted: nothing behind it is reachable).
    async fn whole_lineage(&self, current: &str) -> Result<Option<HashSet<String>>, DeployError> {
        let mut lineage = HashSet::new();
        let mut at = Some(current.to_owned());
        while let Some(version) = at {
            if !is_version_id(&version) || !lineage.insert(version.clone()) {
                return Ok(None);
            }
            at = match self.manifest(&version).await {
                Ok(manifest) => manifest.previous,
                Err(DeployError::Corrupt(_)) => {
                    match self.store.head(&self.manifest_path(&version)).await {
                        Ok(_) => return Ok(None),
                        Err(object_store::Error::NotFound { .. }) => None,
                        Err(e) => return Err(bucket(e)),
                    }
                }
                Err(e) => return Err(e),
            };
        }
        Ok(Some(lineage))
    }
}

/// Whether `id` has the shape of the ids deploys generate
/// (`Manifest::version_id`: 16 lowercase hex digits): the only directories
/// collected outside the lineage.
fn is_generated_id(id: &str) -> bool {
    id.len() == 16 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `id` is a key deploys write: one non-empty segment of
/// lowercase letters and digits (ids are hex). Anything else (`/`, an
/// empty string, a hand-edited value) is never used to build a path to
/// delete under.
fn is_version_id(id: &str) -> bool {
    // `secrets` and `current` live beside the versions (ADR 0016): never
    // a version to collect, whatever a manifest's `previous` says.
    !matches!(id, "secrets" | "current")
        && !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use std::collections::BTreeMap;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

    use super::super::{Current, Manifest};
    use super::*;

    /// A bucket with versions `v0` (oldest) to `v{n-1}` (current), each a
    /// manifest naming the one before and a component; plus `orphan`, a
    /// version outside the lineage.
    async fn lineage(n: usize) -> (Arc<dyn ObjectStore>, AppRef) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
        let put = |key: String, body: String| {
            let store = Arc::clone(&store);
            async move {
                store
                    .put(
                        &object_store::path::Path::from(key),
                        PutPayload::from(body.into_bytes()),
                    )
                    .await
                    .unwrap();
            }
        };
        for i in 0..n {
            let manifest = Manifest {
                assets: None,
                previous: (i > 0).then(|| format!("v{}", i - 1)),
                classes: BTreeMap::from([("counter".into(), format!("{i:02}"))]),
                front: None,
                access: BTreeMap::new(),
                config: BTreeMap::new(),
                requires: BTreeMap::new(),
                expire: BTreeMap::new(),
                batched: std::collections::BTreeSet::new(),
                peer_held: std::collections::BTreeSet::new(),
                placing: Default::default(),
                limits: Default::default(),
                connections: BTreeMap::new(),
            };
            put(format!("apps/acme/shop/v{i}/manifest"), manifest.format()).await;
            put(format!("apps/acme/shop/v{i}/counter.wasm"), "wasm".into()).await;
        }
        put(
            "apps/acme/shop/orphan/manifest".into(),
            "wasmkeep-manifest 1\n".into(),
        )
        .await;
        let current = Current {
            version: format!("v{}", n - 1),
            seq: u64::try_from(n).unwrap(),
            marked: false,
            rooted: false,
        };
        put("apps/acme/shop/current".into(), current.format()).await;
        (store, app)
    }

    async fn versions(store: &Arc<dyn ObjectStore>) -> Vec<String> {
        let mut keys: Vec<String> = store
            .list(Some(&object_store::path::Path::from("apps/acme/shop")))
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }

    #[tokio::test]
    async fn the_current_version_and_the_ones_before_it_are_kept() {
        let (store, app) = lineage(8).await;
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 2);
        let keys = versions(&store).await;
        // v0 and v1 went, whole; v2 to v7, the orphan and `current` stay.
        assert!(
            !keys
                .iter()
                .any(|k| k.contains("/v0/") || k.contains("/v1/")),
            "{keys:?}"
        );
        for i in 2..8 {
            assert!(
                keys.contains(&format!("apps/acme/shop/v{i}/manifest")),
                "v{i}: {keys:?}"
            );
            assert!(
                keys.contains(&format!("apps/acme/shop/v{i}/counter.wasm")),
                "v{i}: {keys:?}"
            );
        }
        assert!(keys.contains(&"apps/acme/shop/orphan/manifest".to_owned()));
        assert!(keys.contains(&"apps/acme/shop/current".to_owned()));
        // Nothing more to do.
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn versions_younger_than_the_window_are_kept() {
        let (store, app) = lineage(8).await;
        let before = versions(&store).await;
        assert_eq!(
            app.collect_versions(5, Duration::from_secs(3600))
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, before);
    }

    #[tokio::test]
    async fn a_short_lineage_and_an_empty_app_collect_nothing() {
        let (store, app) = lineage(4).await;
        let before = versions(&store).await;
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
        assert_eq!(versions(&store).await, before);
        let empty = AppRef::new(Arc::new(InMemory::new()), "", "acme", "none");
        assert_eq!(empty.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn the_walk_stops_at_a_version_without_a_manifest() {
        // v3's manifest is gone (a pass stopped half-way, or a hand edit):
        // v0 to v2, behind it, are not reachable and stay.
        let (store, app) = lineage(8).await;
        store
            .delete(&object_store::path::Path::from(
                "apps/acme/shop/v3/manifest",
            ))
            .await
            .unwrap();
        assert_eq!(app.collect_versions(2, Duration::ZERO).await.unwrap(), 2);
        let keys = versions(&store).await;
        // Lineage v7, v6, v5, v4, v3 (no manifest): v4 and v3 beyond the
        // two kept; v3 had no manifest left, its component goes.
        assert!(
            !keys
                .iter()
                .any(|k| k.contains("/v4/") || k.contains("/v3/")),
            "{keys:?}"
        );
        assert!(
            keys.contains(&"apps/acme/shop/v2/manifest".to_owned()),
            "{keys:?}"
        );
    }

    async fn put(store: &Arc<dyn ObjectStore>, key: &str, body: &str) {
        store
            .put(
                &object_store::path::Path::from(key),
                PutPayload::from(body.as_bytes().to_vec()),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_pass_cut_short_leaves_nothing_reachable_behind() {
        // Oldest first: a pass that stopped right after v0's manifest left
        // v0's component, and v1 still links to v0. The next pass finishes
        // v0 and takes v1; nothing older than v2 is stranded.
        let (store, app) = lineage(8).await;
        store
            .delete(&object_store::path::Path::from(
                "apps/acme/shop/v0/manifest",
            ))
            .await
            .unwrap();
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 2);
        let keys = versions(&store).await;
        assert!(
            !keys
                .iter()
                .any(|k| k.contains("/v0/") || k.contains("/v1/")),
            "{keys:?}"
        );
        assert!(keys.contains(&"apps/acme/shop/v2/manifest".to_owned()));
    }

    #[tokio::test]
    async fn a_previous_that_is_not_a_version_id_ends_the_walk() {
        // A hand-edited manifest naming `/` as previous: following it would
        // address the whole app. The walk stops there instead.
        let (store, app) = lineage(8).await;
        let manifest = Manifest {
            assets: None,
            previous: Some("/".into()),
            classes: BTreeMap::from([("counter".into(), "01".into())]),
            front: None,
            access: BTreeMap::new(),
            config: BTreeMap::new(),
            requires: BTreeMap::new(),
            expire: BTreeMap::new(),
            batched: std::collections::BTreeSet::new(),
            peer_held: std::collections::BTreeSet::new(),
            placing: Default::default(),
            limits: Default::default(),
            connections: BTreeMap::new(),
        };
        put(&store, "apps/acme/shop/v1/manifest", &manifest.format()).await;
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 1);
        let keys = versions(&store).await;
        assert!(
            keys.contains(&"apps/acme/shop/current".to_owned()),
            "{keys:?}"
        );
        for i in 2..8 {
            assert!(
                keys.contains(&format!("apps/acme/shop/v{i}/manifest")),
                "v{i}: {keys:?}"
            );
        }
        assert!(
            keys.contains(&"apps/acme/shop/v0/manifest".to_owned()),
            "unreached: {keys:?}"
        );
    }

    #[tokio::test]
    async fn a_manifest_that_cannot_be_read_is_kept() {
        // Perhaps written by a newer WasmKeep: not deleted, and the walk does
        // not go past it.
        let (store, app) = lineage(8).await;
        put(
            &store,
            "apps/acme/shop/v1/manifest",
            "wasmkeep-manifest 9\n",
        )
        .await;
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
        let keys = versions(&store).await;
        assert!(
            keys.contains(&"apps/acme/shop/v1/manifest".to_owned()),
            "{keys:?}"
        );
        assert!(
            keys.contains(&"apps/acme/shop/v0/manifest".to_owned()),
            "{keys:?}"
        );
    }

    #[test]
    fn only_plain_ids_are_followed() {
        assert!(is_version_id("a6d0b3dd3883b630") && is_version_id("v7"));
        for bad in [
            "secrets",
            "current",
            "",
            "/",
            "a/b",
            "..",
            "A6D0",
            "a b",
            &"a".repeat(65),
        ] {
            assert!(!is_version_id(bad), "{bad:?}");
        }
    }

    /// A version directory as a deploy writes it: a component, then a
    /// manifest naming `previous` (none: the directory of a deploy still
    /// uploading, or one that failed before its manifest).
    async fn version_dir(store: &Arc<dyn ObjectStore>, id: &str, previous: Option<Option<&str>>) {
        put(store, &format!("apps/acme/shop/{id}/counter.wasm"), "wasm").await;
        if let Some(previous) = previous {
            let manifest = Manifest {
                assets: None,
                previous: previous.map(str::to_owned),
                classes: BTreeMap::from([("counter".into(), "ff".into())]),
                front: None,
                access: BTreeMap::new(),
                config: BTreeMap::new(),
                requires: BTreeMap::new(),
                expire: BTreeMap::new(),
                batched: std::collections::BTreeSet::new(),
                peer_held: std::collections::BTreeSet::new(),
                placing: Default::default(),
                limits: Default::default(),
                connections: BTreeMap::new(),
            };
            put(
                store,
                &format!("apps/acme/shop/{id}/manifest"),
                &manifest.format(),
            )
            .await;
        }
    }

    fn present(keys: &[String], id: &str) -> bool {
        keys.iter().any(|k| k.contains(&format!("/{id}/")))
    }

    const ROLLED_BACK: &str = "00000000000000a1";
    const STALE: &str = "00000000000000a2";
    const UPLOADING: &str = "00000000000000a3";
    const FIRST: &str = "00000000000000a4";

    /// The lineage `v0` to `v7` (current), and beside it: the version just
    /// rolled back from (a child of `current`), a version a rollback
    /// stepped back from long ago (a child of `v5`), the directory of a
    /// deploy still uploading (no manifest) and a first deploy that failed
    /// (no `previous`).
    async fn with_orphans() -> (Arc<dyn ObjectStore>, AppRef) {
        let (store, app) = lineage(8).await;
        version_dir(&store, ROLLED_BACK, Some(Some("v7"))).await;
        version_dir(&store, STALE, Some(Some("v5"))).await;
        version_dir(&store, UPLOADING, None).await;
        version_dir(&store, FIRST, Some(None)).await;
        (store, app)
    }

    /// #483: past the window, a version outside the lineage goes whole;
    /// the lineage, `current`, the children of `current` (a deploy may
    /// adopt one: its id hashes its `previous`) and anything not shaped
    /// like a generated id stay. A directory without a manifest stays at
    /// any age.
    #[tokio::test]
    async fn versions_outside_the_lineage_go_except_what_a_deploy_may_adopt() {
        let (store, app) = with_orphans().await;
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 4);
        let keys = versions(&store).await;
        // v0 and v1 by the lineage rule, STALE and FIRST by this one.
        for gone in ["v0", "v1", STALE, FIRST] {
            assert!(!present(&keys, gone), "{gone}: {keys:?}");
        }
        for kept in ["v2", "v5", "v7", ROLLED_BACK, UPLOADING, "orphan"] {
            assert!(present(&keys, kept), "{kept}: {keys:?}");
        }
        assert!(keys.contains(&"apps/acme/shop/current".to_owned()));
        assert!(
            keys.contains(&format!("apps/acme/shop/{ROLLED_BACK}/manifest")),
            "{keys:?}"
        );
        // A directory without a manifest stays at any age: a deploy
        // retried on the same `current` writes the same id and keeps the
        // components already there, with their old times.
        let later = crate::alarm::now_ms_i64() + 30 * 24 * 3_600_000;
        assert_eq!(
            app.collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        let keys = versions(&store).await;
        assert!(present(&keys, UPLOADING), "{keys:?}");
        assert!(present(&keys, ROLLED_BACK), "{keys:?}");
        assert!(present(&keys, "v7"), "{keys:?}");
    }

    #[tokio::test]
    async fn versions_outside_the_lineage_younger_than_the_window_stay() {
        let (store, app) = with_orphans().await;
        let before = versions(&store).await;
        let now = crate::alarm::now_ms_i64();
        assert_eq!(
            app.collect_orphans_at(Duration::from_secs(3600), now, None)
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, before);
        // Just past it: the two that no deploy can adopt.
        assert_eq!(
            app.collect_orphans_at(Duration::from_secs(3600), now + 3_600_000 + 60_000, None)
                .await
                .unwrap(),
            2
        );
    }

    /// A manifest present but unreadable in the lineage (perhaps from a
    /// newer WasmKeep): what lies behind it may be a rollback target, so
    /// nothing outside the walk is deleted, by either rule.
    #[tokio::test]
    async fn nothing_outside_the_lineage_goes_while_the_lineage_is_unknown() {
        let (store, app) = with_orphans().await;
        put(
            &store,
            "apps/acme/shop/v6/manifest",
            "wasmkeep-manifest 9\n",
        )
        .await;
        let before = versions(&store).await;
        let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
        assert_eq!(
            app.collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, before);
        // The same for a `previous` that is not an id.
        let (store, app) = with_orphans().await;
        let manifest = Manifest {
            previous: Some("/".into()),
            ..app.manifest("v5").await.unwrap()
        };
        put(&store, "apps/acme/shop/v6/manifest", &manifest.format()).await;
        let before = versions(&store).await;
        assert_eq!(
            app.collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, before);
    }

    /// A directory holding anything a deploy does not write directly
    /// under it, an orphan whose manifest cannot be read, and an app with
    /// nothing deployed: never deleted.
    #[tokio::test]
    async fn unfamiliar_directories_are_kept() {
        let (store, app) = lineage(3).await;
        version_dir(&store, STALE, Some(Some("v0"))).await;
        put(&store, &format!("apps/acme/shop/{STALE}/deeper/x"), "x").await;
        version_dir(&store, FIRST, None).await;
        put(
            &store,
            &format!("apps/acme/shop/{FIRST}/manifest"),
            "wasmkeep-manifest 9\n",
        )
        .await;
        let before = versions(&store).await;
        let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
        assert_eq!(
            app.collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, before);
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        version_dir(&store, STALE, Some(None)).await;
        let empty = AppRef::new(Arc::clone(&store), "", "acme", "shop");
        assert_eq!(
            empty
                .collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert!(present(&versions(&store).await, STALE));
    }

    #[test]
    fn only_generated_ids_are_collected_outside_the_lineage() {
        assert!(is_generated_id("a6d0b3dd3883b630"));
        for bad in [
            "v7",
            "current",
            "secrets",
            "_assets",
            "deleted",
            "A6D0B3DD3883B630",
            "a6d0b3dd3883b63",
            "a6d0b3dd3883b6300",
            "g6d0b3dd3883b630",
        ] {
            assert!(!is_generated_id(bad), "{bad:?}");
        }
    }
}

#[cfg(test)]
#[path = "collect_assets_tests.rs"]
mod asset_tests;

impl AppRef {
    /// Collect old versions, then assets, under one bucket-clock marker.
    /// Returns (versions removed, asset objects removed).
    pub async fn collect(
        &self,
        keep_previous: usize,
        retention: Duration,
    ) -> Result<(usize, usize), DeployError> {
        self.collect_run(Some(keep_previous), retention).await
    }

    /// Collect unused asset objects without removing version manifests.
    pub async fn collect_assets(&self, retention: Duration) -> Result<usize, DeployError> {
        Ok(self.collect_run(None, retention).await?.1)
    }

    async fn collect_run(
        &self,
        keep: Option<usize>,
        retention: Duration,
    ) -> Result<(usize, usize), DeployError> {
        let current = self.current().await?;
        let has_assets = if let Some(c) = &current {
            self.manifest(&c.version).await?.assets.is_some()
        } else {
            false
        };
        let prefix = self.path("_assets");
        if !has_assets
            && self
                .store
                .list(Some(&prefix))
                .try_next()
                .await
                .map_err(bucket)?
                .is_none()
        {
            let versions = match keep {
                Some(n) => {
                    let now = crate::alarm::now_ms_i64();
                    self.collect_versions_at(n, retention, now, None).await?
                        + self.collect_orphans_at(retention, now, None).await?
                }
                None => 0,
            };
            return Ok((versions, 0));
        }
        let key = self.path(&format!(
            "_assets/collecting/{}",
            wasmkeep_cluster::control::new_request_id()
        ));
        let start = tokio::time::Instant::now();
        self.store
            .put_opts(
                &key,
                Vec::new().into(),
                object_store::PutOptions {
                    mode: object_store::PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(bucket)?;
        let result = async {
            let tc = self
                .store
                .head(&key)
                .await
                .map_err(bucket)?
                .last_modified
                .timestamp_millis();
            let deploying: Vec<_> = self
                .store
                .list(Some(&self.path("_assets/deploying")))
                .try_collect()
                .await
                .map_err(bucket)?;
            let mut active = false;
            for marker in deploying {
                // Unknown marker keys are never deleted, and conservatively block.
                if direct_hex(&marker.location, &self.path("_assets/deploying"), 16)
                    && marker.last_modified.timestamp_millis() <= tc.saturating_sub(3_600_000)
                {
                    if !expired(start) {
                        // A concurrent renewal is a reason to stop, not evidence
                        // that the old listing still describes a dead deploy.
                        active |= !self.delete_candidate(&marker, start).await?;
                    }
                } else {
                    active = true;
                }
            }
            if active {
                eprintln!("assets not collected: a deploy is in progress");
                return Ok((0, 0));
            }
            let mut candidates = Vec::new();
            for kind in ["content", "index"] {
                let prefix = self.path(&format!("_assets/{kind}"));
                let objects: Vec<_> = self
                    .store
                    .list(Some(&prefix))
                    .try_collect()
                    .await
                    .map_err(bucket)?;
                candidates.extend(
                    objects
                        .into_iter()
                        .filter(|m| direct_hex(&m.location, &prefix, 64)),
                );
            }
            let prefix = self.path("_assets/collecting");
            let markers: Vec<_> = self
                .store
                .list(Some(&prefix))
                .try_collect()
                .await
                .map_err(bucket)?;
            for marker in markers {
                if marker.location != key
                    && direct_hex(&marker.location, &prefix, 16)
                    && marker.last_modified.timestamp_millis() <= tc.saturating_sub(900_000)
                    && !expired(start)
                {
                    self.delete_candidate(&marker, start).await?;
                }
            }
            if expired(start) {
                return Ok((0, 0));
            }
            let versions = match keep {
                Some(n) => {
                    self.collect_versions_at(n, retention, tc, Some(start))
                        .await?
                        + self.collect_orphans_at(retention, tc, Some(start)).await?
                }
                None => 0,
            };
            let used = self.used_assets().await?;
            let cutoff =
                tc.saturating_sub(i64::try_from(retention.as_millis()).unwrap_or(i64::MAX));
            let mut deleted = 0;
            for candidate in candidates {
                if expired(start) {
                    break;
                }
                if used.contains(&candidate.location)
                    || candidate.last_modified.timestamp_millis() > cutoff
                {
                    continue;
                }
                if deleted % 100 == 0 && self.current().await? != current {
                    break;
                }
                // Check again after reads: a slow HEAD must not extend the deadline.
                if self.delete_candidate(&candidate, start).await? {
                    deleted += 1;
                }
            }
            Ok((versions, deleted))
        }
        .await;
        let cleanup = self.store.delete(&key).await.map_err(bucket);
        match result {
            Err(e) => Err(e),
            Ok(value) => {
                cleanup?;
                Ok(value)
            }
        }
    }

    async fn used_assets(&self) -> Result<HashSet<object_store::path::Path>, DeployError> {
        let current = self.current().await?;
        let prefix = self.path("");
        let objects: Vec<_> = self
            .store
            .list(Some(&prefix))
            .try_collect()
            .await
            .map_err(bucket)?;
        let mut lineage = HashSet::new();
        let mut at = current.as_ref().map(|c| c.version.clone());
        while let Some(version) = at {
            if !is_version_id(&version) || !lineage.insert(version.clone()) {
                break;
            }
            at = match self.manifest(&version).await {
                Ok(manifest) => manifest.previous,
                // Collection can leave a missing ancestor after pruning.
                Err(DeployError::Corrupt(_)) => None,
                Err(e) => return Err(e),
            };
        }
        let mut used = HashSet::new();
        for object in objects {
            let Some(relative) = object.location.as_ref().strip_prefix(&format!("{prefix}/"))
            else {
                continue;
            };
            let Some(version) = relative.strip_suffix("/manifest") else {
                continue;
            };
            if version.contains('/') {
                continue;
            }
            // Read every version directory, even an unfamiliar id; never guess
            // that an unreadable manifest names no assets.
            let manifest = self.manifest(version).await?;
            if !lineage.contains(version) {
                eprintln!("assets retained by orphan directory {version}: manifest is present");
            }
            let Some(hash) = manifest.assets else {
                continue;
            };
            let index_key = self.path(&format!("_assets/index/{hash}"));
            match self.store.head(&index_key).await {
                Err(object_store::Error::NotFound { .. }) => {
                    if current.as_ref().is_some_and(|c| c.version == version) {
                        return Err(DeployError::Refused("assets not collected: the index of the current version is missing; run the deploy again to repair it".into()));
                    }
                    eprintln!("version {version} has lost its assets and cannot be rolled back to");
                    continue;
                }
                Err(e) => return Err(bucket(e)),
                Ok(_) => {}
            }
            let index = self.read_assets_index(&hash).await?;
            used.insert(index_key);
            for file in index.files.values() {
                for content in file.contents() {
                    used.insert(self.path(&format!("_assets/content/{}", content.digest)));
                }
            }
        }
        Ok(used)
    }

    async fn delete_candidate(
        &self,
        candidate: &object_store::ObjectMeta,
        start: tokio::time::Instant,
    ) -> Result<bool, DeployError> {
        match self.store.head(&candidate.location).await {
            Ok(now)
                if now.e_tag == candidate.e_tag
                    && now.size == candidate.size
                    && !expired(start) =>
            {
                // object_store 0.14.2 exposes no conditional delete. The marker
                // protocol is the safety boundary; this HEAD additionally keeps
                // replacements observed since listing. It is not an atomic CAS.
                self.store
                    .delete(&candidate.location)
                    .await
                    .map_err(bucket)?;
                Ok(true)
            }
            Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(bucket(e)),
        }
    }
}
fn expired(start: tokio::time::Instant) -> bool {
    start.elapsed() >= Duration::from_secs(300)
}
fn direct_hex(
    key: &object_store::path::Path,
    prefix: &object_store::path::Path,
    len: usize,
) -> bool {
    key.as_ref()
        .strip_prefix(&format!("{prefix}/"))
        .is_some_and(|tail| {
            tail.len() == len
                && tail
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
