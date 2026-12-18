//! Garbage collection of old deploy artifacts (ADR 0012; layout
//! from ADR 0013), and marker-protected static assets (ADR 0030).
//!
//! Asset collection marks before listing deploys, uses bucket time for
//! retention, and reads every remaining version's manifest and index before
//! deleting an unused object. Unknown or unreadable references stop the pass.
//! Like the version rules below, it reads the app's [`Watch`] when it plans
//! and again right before each object it deletes (#576).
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
//! deletes only a directory that no deploy can ever point `current` at
//! again, whatever happens while the pass runs: the rule does not rest on
//! timing.
//!
//! Why such directories exist and how they are told: a version id hashes
//! the manifest with its `previous` (`Manifest::version_id`), and a deploy
//! writes, or finds already written (`put_once`) and adopts, only the
//! version whose `previous` is the `current` it read. So a directory can
//! become current again only if its `previous` can. `current` itself
//! moves only to a child of `current` (a deploy) or to the `previous` of
//! `current` whose manifest reads (a rollback): what can be current, now
//! or later, is the lineage (every version the walk from `current`
//! reaches), and, by the first rule, any directory whose `previous` can.
//! A pass takes that closure over what the bucket holds:
//!
//! - **can be current again** ("adoptable"): every version of the
//!   lineage; every directory whose `previous` cannot be told (no
//!   manifest, as a deploy still uploading or one that failed before its
//!   manifest, one that cannot be read, a `previous` of none, anything
//!   but objects directly under it); and every directory whose
//!   `previous` is adoptable, again and again until nothing changes;
//! - **collected**: every other directory named like a generated id (16
//!   lowercase hex digits; nothing else beside the versions, such as
//!   `current`, `secrets`, `_assets` or the app's markers, is ever a
//!   candidate), once every object in it is older than the retention
//!   window, manifest first.
//!
//! A collected directory's `previous` is a version that is neither in
//! the lineage nor adoptable: gone (the lineage rule or this one removed
//! it, oldest first, and nothing behind it in the chain can be current),
//! or itself collected. It cannot become current, by the same argument,
//! so no deploy can produce the collected id while the pass deletes it,
//! nor after. Nothing is collected while the lineage is not known to its
//! end (a manifest present but unreadable, perhaps from a newer WasmKeep,
//! an id that is not one, or a cycle). `current` is also read again
//! before each delete, and the pass stops if it changed.
//!
//! That argument covers deploys and rollbacks, the two ways `current`
//! moves. Two commands replace the app instead: `backup restore` (which
//! may write back a version this rule or the lineage rule collects) and
//! `app delete` followed by `deploy --recreate` (whose first version has
//! the id of the app's first version, which the lineage rule collects).
//! Against them (#563), both rules read the app again before each object
//! they delete, not only `current` ([`Watch`]): a pass sends no delete
//! once the app has a tombstone or a restore fence, and plans nothing
//! while it does. `--recreate` waits [`super::LATE_WRITES`] after the
//! tombstone, and a restore that writes the deploy back as long after its
//! fence, so a delete sent before either has landed by the time they
//! write a version. Every writer of `current` (a deploy, a rollback, a
//! restore) then checks that the objects of the version it names are
//! there ([`AppRef::missing_objects`]), and writes a missing one again
//! from its own copy; a rollback, which has none, puts `current` back.
//! This rests on a bound, as the lineage rule always has: a delete lands
//! within that wait of the sending of the read before it, which is why a
//! read slower than [`WATCH_BUDGET`] stops the pass ([`AppRef::unchanged`],
//! #576), and why every delete goes through a client with no retries,
//! is started within [`SEND_BY`] of that read's sending and given up
//! [`DELETE_BUDGET`] after it, by both clocks, and is sent again only
//! behind a fresh read ([`AppRef::guarded_delete`], #577). A process
//! frozen after its last clock check and before its delete leaves is not
//! covered, nor six rollbacks in a row reaching an ancestor while one
//! delete of it is in flight (ADR 0012, amendments for #563 and #577).
//! A command added later that
//! moves `current` any other way must revisit this rule. A pass cut
//! short after a manifest leaves a directory without one, which then
//! stays.
//!
//! No node needs such a directory: nodes load only the version `current`
//! names, and a rollback walks the lineage. A version rolled back from
//! stays while its `previous` is in the lineage, so until the lineage
//! rule has removed that version.

use std::collections::HashSet;
use std::time::Duration;

use futures_util::TryStreamExt;
use object_store::ObjectStoreExt;

use super::{AppRef, DeployError, bucket};

/// Versions kept before the current one, for rollbacks.
pub const KEEP_PREVIOUS: usize = 5;

/// Longest a read of the app's [`Watch`] may take for a delete to follow
/// it ([`AppRef::unchanged`]), from its sending.
const WATCH_BUDGET: Duration = Duration::from_secs(2);

/// Latest a delete may be started after the sending of the read before
/// it, by either clock ([`Stamp`]): past it (a stall, a suspend), the app
/// is read again first.
const SEND_BY: Duration = Duration::from_secs(3);

/// When a delete is given up, counted from the sending of the read
/// before it, whatever the client's own timeout (`AWS_TIMEOUT`) says
/// (#577). With the read's [`WATCH_BUDGET`] inside it, read and delete
/// together take at most 10 s (and up to one [`BUDGET_CHECK`] more):
/// [`super::LATE_WRITES`] (40 s) leaves
/// 30 s for a request given up while the bucket applies it, more than
/// the 10 s margin over a request timeout the wait always had.
const DELETE_BUDGET: Duration = Duration::from_secs(10);

/// How often a pending delete checks [`DELETE_BUDGET`] by both clocks.
const BUDGET_CHECK: Duration = Duration::from_millis(100);

/// How many times a pass sends one delete, each behind its own read: the
/// client it uses retries nothing ([`AppRef::with_collector_store`]).
const DELETE_ATTEMPTS: u32 = 3;

/// How long a pass that wrote an `_assets/collecting` marker may run,
/// by either clock ([`Stamp`]).
const PASS_BUDGET: Duration = Duration::from_secs(300);

/// When something was done, by the monotonic clock and by the wall clock:
/// the monotonic clock stops while the machine is suspended, the wall
/// clock does not. Time since is the longer of the two ([`by_both`]).
#[derive(Debug, Clone, Copy)]
struct Stamp {
    mono: tokio::time::Instant,
    wall: std::time::SystemTime,
}

impl Stamp {
    fn now() -> Self {
        Self {
            mono: tokio::time::Instant::now(),
            wall: wall_now(),
        }
    }

    fn elapsed(&self) -> Duration {
        by_both(
            self.mono.elapsed(),
            wall_now().duration_since(self.wall).ok(),
        )
    }
}

/// Time elapsed by both clocks: the longer of the two. A wall clock that
/// went back (`None`) reads as all of it spent, so a budget counted by it
/// is over and the app is read again.
fn by_both(mono: Duration, wall: Option<Duration>) -> Duration {
    wall.map_or(Duration::MAX, |wall| wall.max(mono))
}

fn wall_now() -> std::time::SystemTime {
    let now = std::time::SystemTime::now();
    #[cfg(test)]
    let now = now + tests::WALL_AHEAD.with(std::cell::Cell::get);
    now
}

/// What the read before a delete checks ([`AppRef::guarded_delete`]).
#[derive(Debug, Clone, Copy)]
enum Guard<'a> {
    /// The app reads as planned ([`AppRef::unchanged`]).
    App(&'a Watch),
    /// The object is still as listed, and with a [`Watch`], the app reads
    /// as planned too, read last.
    Listed(&'a object_store::ObjectMeta, Option<&'a Watch>),
}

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
    /// `current`, the tombstone, the restore fence and the restore and
    /// recreate markers are read again before each object deleted: if one
    /// changed (another deploy, a rollback, a delete or a restore), the
    /// pass stops (#563).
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
        start: Option<Stamp>,
    ) -> Result<usize, DeployError> {
        let watch = self.watch().await?;
        let Some(current) = watch.current.clone().filter(|_| watch.quiet()) else {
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
            // Another deploy, a rollback, a delete or a restore since the
            // pass began: stop here (#563).
            if self
                .guarded_delete(&manifest, Guard::App(&watch), start)
                .await?
                != Outcome::Deleted
            {
                break;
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
                if self
                    .guarded_delete(&object.location, Guard::App(&watch), start)
                    .await?
                    != Outcome::Deleted
                {
                    return Ok(deleted);
                }
            }
            deleted += 1;
        }
        Ok(deleted)
    }

    fn manifest_path(&self, version: &str) -> object_store::path::Path {
        self.path(&format!("{version}/manifest"))
    }

    /// Deletes the version directories that can never be current again
    /// (see the module's "Versions outside the lineage"), once each is
    /// older than `retention`, measured against `now_ms`. Returns how many
    /// went. Stops at `start`'s deadline, or once the app's [`Watch`]
    /// changes.
    async fn collect_orphans_at(
        &self,
        retention: Duration,
        now_ms: i64,
        start: Option<Stamp>,
    ) -> Result<usize, DeployError> {
        let watch = self.watch().await?;
        let Some(current) = watch.current.clone().filter(|_| watch.quiet()) else {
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
        // Each directory's objects and its `previous`, if it can be told.
        let mut dirs: Vec<(String, Vec<object_store::ObjectMeta>, Option<String>)> = Vec::new();
        for version in orphans {
            if start.is_some_and(expired) {
                return Ok(0);
            }
            let objects: Vec<object_store::ObjectMeta> = self
                .store
                .list(Some(&self.path(&version)))
                .try_collect()
                .await
                .map_err(bucket)?;
            let parent = self.parent_of(&version, &objects).await?;
            dirs.push((version, objects, parent));
        }
        let adoptable = adoptable(&lineage, &dirs);
        let window = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
        let cutoff = now_ms.saturating_sub(window);
        let mut deleted = 0;
        for (version, objects, _) in dirs {
            if adoptable.contains(&version) {
                continue;
            }
            let newest = objects
                .iter()
                .map(|o| o.last_modified.timestamp_millis())
                .max()
                .unwrap_or(i64::MAX);
            if newest > cutoff {
                continue;
            }
            let manifest = self.manifest_path(&version);
            // The manifest first: from here on no deploy finds it written.
            if self
                .guarded_delete(&manifest, Guard::App(&watch), start)
                .await?
                != Outcome::Deleted
            {
                break;
            }
            for object in objects.iter().filter(|o| o.location != manifest) {
                if self
                    .guarded_delete(&object.location, Guard::App(&watch), start)
                    .await?
                    != Outcome::Deleted
                {
                    return Ok(deleted);
                }
            }
            deleted += 1;
        }
        Ok(deleted)
    }

    /// The `previous` of the version directory `version` holding
    /// `objects`, if it can be told: `None` for a directory with anything
    /// but objects directly under it, without a manifest, with one that
    /// cannot be read, or naming no previous version (any of which a
    /// deploy may still adopt, see the module's "Versions outside the
    /// lineage").
    async fn parent_of(
        &self,
        version: &str,
        objects: &[object_store::ObjectMeta],
    ) -> Result<Option<String>, DeployError> {
        let inside = format!("{}/", self.path(version));
        let flat = !objects.is_empty()
            && objects.iter().all(|o| {
                o.location
                    .as_ref()
                    .strip_prefix(&inside)
                    .is_some_and(|rest| !rest.is_empty() && !rest.contains('/'))
            });
        let manifest = self.manifest_path(version);
        if !flat || !objects.iter().any(|o| o.location == manifest) {
            return Ok(None);
        }
        match self.manifest(version).await {
            Ok(m) => Ok(m.previous.filter(|p| is_version_id(p))),
            // Unreadable (perhaps newer), or gone since the listing.
            Err(DeployError::Corrupt(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// What a pass reads before it plans and again before each delete it
    /// sends (#563): see [`Watch`].
    async fn watch(&self) -> Result<Watch, DeployError> {
        // The tombstone and the fence by their presence only: a restore's
        // journal, in the fence, can be far larger than a record.
        let (current, deleted, restoring, restored, recreated) = tokio::try_join!(
            self.current(),
            self.exists(super::TOMBSTONE),
            self.exists("restoring"),
            self.get("restored"),
            self.get(super::RECREATED),
        )?;
        Ok(Watch {
            current,
            deleted,
            restoring,
            restored: restored.map(|(body, _)| body),
            recreated: recreated.map(|(body, _)| body),
        })
    }

    /// Whether a delete may follow, and when the read that says so was
    /// sent: the app reads as `planned`, and the read took at most
    /// [`WATCH_BUDGET`] from sending it, by both clocks ([`Stamp`]). A read
    /// that observed the app before a tombstone or a fence may return as
    /// late as a request timeout after it, and a delete after it land as
    /// late again: the budget, and [`DELETE_BUDGET`] counted from the same
    /// sending, keep read and delete together within
    /// [`super::LATE_WRITES`] of the tombstone or fence. A slower read
    /// stops the pass (#576).
    async fn unchanged(&self, planned: &Watch) -> Result<Option<Stamp>, DeployError> {
        let sent = Stamp::now();
        let now = self.watch().await?;
        let took = sent.elapsed();
        if took > WATCH_BUDGET {
            eprintln!(
                "collection stopped: a read of the app took {} ms, over {} ms",
                took.as_millis(),
                WATCH_BUDGET.as_millis()
            );
            return Ok(None);
        }
        Ok((now == *planned).then_some(sent))
    }

    /// Reads what `guard` names, then deletes `path` through the
    /// collector's client ([`Self::with_collector_store`], no retries of
    /// its own), and only while that read holds (#577):
    ///
    /// - the delete is started at most [`SEND_BY`] after the read was
    ///   sent, or the app is read again first (what the client awaits
    ///   before the request leaves may take longer, within the budget);
    /// - it is given up [`DELETE_BUDGET`] after the read was sent
    ///   ([`Self::bounded_delete`]);
    /// - one that failed or was given up is sent again only from here,
    ///   behind a fresh read, [`DELETE_ATTEMPTS`] times in all.
    ///
    /// Every time is measured by both clocks ([`Stamp`]), as is `start`'s
    /// deadline ([`PASS_BUDGET`]). [`Outcome::Kept`] once that deadline
    /// has passed or a listed object changed; [`Outcome::Changed`] once
    /// the app changed, a read of it was slower than [`WATCH_BUDGET`], or
    /// no read could be followed by its delete in time. A delete still
    /// failing after the last attempt is the pass's error.
    async fn guarded_delete(
        &self,
        path: &object_store::path::Path,
        guard: Guard<'_>,
        start: Option<Stamp>,
    ) -> Result<Outcome, DeployError> {
        let mut failure = None;
        for attempt in 0..DELETE_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(500) * attempt).await;
            }
            if start.is_some_and(expired) {
                return Ok(Outcome::Kept);
            }
            let read = match guard {
                Guard::App(watch) => match self.unchanged(watch).await? {
                    Some(read) => read,
                    None => return Ok(Outcome::Changed),
                },
                Guard::Listed(listed, watch) => {
                    let sent = Stamp::now();
                    match self.store.head(&listed.location).await {
                        Ok(now) if now.e_tag == listed.e_tag && now.size == listed.size => {}
                        Ok(_) | Err(object_store::Error::NotFound { .. }) => {
                            return Ok(Outcome::Kept);
                        }
                        Err(e) => return Err(bucket(e)),
                    }
                    match watch {
                        // The app is read last, right before the delete.
                        Some(watch) => match self.unchanged(watch).await? {
                            Some(read) => read,
                            None => return Ok(Outcome::Changed),
                        },
                        None => sent,
                    }
                }
            };
            if start.is_some_and(expired) {
                return Ok(Outcome::Kept);
            }
            let since = read.elapsed();
            if since > SEND_BY {
                eprintln!(
                    "{path}: {} ms since the read before its delete, over {} ms: read again",
                    since.as_millis(),
                    SEND_BY.as_millis()
                );
                continue;
            }
            // object_store 0.14.2 has no conditional delete: the read above
            // and the budget are the guard, not a precondition.
            match self.bounded_delete(path, read).await {
                Some(Ok(()) | Err(object_store::Error::NotFound { .. })) => {
                    return Ok(Outcome::Deleted);
                }
                Some(Err(e)) => {
                    eprintln!("{path}: delete failed, read again before another: {e}");
                    failure = Some(bucket(e));
                }
                None => {
                    let e = format!(
                        "{path}: delete given up {} ms after the read before it",
                        DELETE_BUDGET.as_millis()
                    );
                    eprintln!("{e}, read again before another");
                    failure = Some(DeployError::Bucket(e));
                }
            }
        }
        match failure {
            Some(e) => Err(e),
            // No read could be followed by its delete in time.
            None => Ok(Outcome::Changed),
        }
    }

    /// Deletes `path` through the collector's client, given up (`None`)
    /// once [`DELETE_BUDGET`] has passed since `read` by either clock:
    /// checked before every poll of the request, which a timer wakes at
    /// least every [`BUDGET_CHECK`], not by a monotonic timer alone, which
    /// a suspend stops. Whatever the client awaits before the request
    /// leaves (credentials, a connection) counts against the budget too.
    async fn bounded_delete(
        &self,
        path: &object_store::path::Path,
        read: Stamp,
    ) -> Option<object_store::Result<()>> {
        use std::future::Future as _;
        let mut delete = std::pin::pin!(self.deletes.delete(path));
        let mut check = tokio::time::interval(BUDGET_CHECK);
        std::future::poll_fn(|cx| {
            if read.elapsed() >= DELETE_BUDGET {
                return std::task::Poll::Ready(None);
            }
            if let std::task::Poll::Ready(result) = delete.as_mut().poll(cx) {
                return std::task::Poll::Ready(Some(result));
            }
            // Wakes this again within `BUDGET_CHECK`.
            while check.poll_tick(cx).is_ready() {}
            std::task::Poll::Pending
        })
        .await
    }

    /// Whether the app holds `key`.
    async fn exists(&self, key: &str) -> Result<bool, DeployError> {
        match self.store.head(&self.path(key)).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(bucket(e)),
        }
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

/// What a collection pass reads of the app before it plans, and again
/// before each delete it sends (#563): `current`, the tombstone (`app
/// delete`), the restore fence (`backup restore`), and the markers a
/// restore (`restored`) and a recreate (`recreated`) leave. A pass sends a
/// delete only while all five read as they did when it planned, and plans
/// nothing while the app has a tombstone or a restore fence. `app delete`
/// writes its tombstone, and a restore its fence, before either removes or
/// writes anything of the app, and `--recreate` is refused until
/// [`super::LATE_WRITES`] after the tombstone, a restore copies no version
/// until as long after its fence: a delete a pass sent before either has
/// landed by then, and none is sent after.
#[derive(Debug, PartialEq, Eq)]
struct Watch {
    current: Option<super::Current>,
    deleted: bool,
    restoring: bool,
    restored: Option<Vec<u8>>,
    recreated: Option<Vec<u8>>,
}

impl Watch {
    /// Whether a pass may plan: neither deleted nor being restored.
    fn quiet(&self) -> bool {
        !self.deleted && !self.restoring
    }
}

/// The directories of `dirs` (id, objects, `previous` if it can be told)
/// that may be current again: those whose `previous` cannot be told, and,
/// until nothing changes, those whose `previous` is in `lineage` or
/// already among them. With the lineage itself.
fn adoptable(
    lineage: &HashSet<String>,
    dirs: &[(String, Vec<object_store::ObjectMeta>, Option<String>)],
) -> HashSet<String> {
    let mut adoptable = lineage.clone();
    loop {
        let mut grew = false;
        for (id, _, parent) in dirs {
            if !adoptable.contains(id) && parent.as_ref().is_none_or(|p| adoptable.contains(p)) {
                adoptable.insert(id.clone());
                grew = true;
            }
        }
        if !grew {
            return adoptable;
        }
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
    // `secrets`, `current` and `changed` live beside the versions (ADR
    // 0016; `wasmkeep_cluster::app_changed`): never a version to collect,
    // whatever a manifest's `previous` says.
    !matches!(id, "secrets" | "current" | "changed")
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

    thread_local! {
        /// How far this thread's wall clock is set ahead ([`wall_now`]): a
        /// suspend, which the monotonic clock does not count.
        pub(super) static WALL_AHEAD: std::cell::Cell<Duration> =
            const { std::cell::Cell::new(Duration::ZERO) };
    }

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
            "changed",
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
    const OLD_BRANCH: &str = "00000000000000a2";
    const UPLOADING: &str = "00000000000000a3";
    const FIRST: &str = "00000000000000a4";
    const ON_UPLOADING: &str = "00000000000000a5";
    const STRANDED: &str = "00000000000000b1";
    const ON_STRANDED: &str = "00000000000000b2";
    const ON_V0: &str = "00000000000000c1";
    /// A version id nothing in the bucket holds any more.
    const GONE: &str = "00000000000000ff";

    /// The lineage `v0` to `v7` (current), and beside it:
    /// - may be current again: the version just rolled back from (a child
    ///   of `current`), one a rollback stepped back from long ago (a child
    ///   of `v5`), a deploy still uploading (no manifest), a first deploy
    ///   that failed (no `previous`), and a child of that upload;
    /// - can never be: a child of a version long gone and its own child,
    ///   and a child of `v0` once the lineage rule has removed `v0`.
    async fn with_orphans() -> (Arc<dyn ObjectStore>, AppRef) {
        let (store, app) = lineage(8).await;
        version_dir(&store, ROLLED_BACK, Some(Some("v7"))).await;
        version_dir(&store, OLD_BRANCH, Some(Some("v5"))).await;
        version_dir(&store, UPLOADING, None).await;
        version_dir(&store, FIRST, Some(None)).await;
        version_dir(&store, ON_UPLOADING, Some(Some(UPLOADING))).await;
        version_dir(&store, STRANDED, Some(Some(GONE))).await;
        version_dir(&store, ON_STRANDED, Some(Some(STRANDED))).await;
        version_dir(&store, ON_V0, Some(Some("v0"))).await;
        (store, app)
    }

    const MAY_BE_CURRENT: [&str; 5] = [ROLLED_BACK, OLD_BRANCH, UPLOADING, FIRST, ON_UPLOADING];

    /// #483: a directory goes only if it can never be current again: its
    /// `previous` is neither in the lineage nor a directory that may be
    /// current again. The lineage, `current`, every such directory and
    /// anything not shaped like a generated id stay, at any age.
    #[tokio::test]
    async fn only_versions_that_can_never_be_current_again_go() {
        let (store, app) = with_orphans().await;
        // v0 and v1 by the lineage rule; then ON_V0 (its parent gone with
        // them), STRANDED and ON_STRANDED.
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 5);
        let keys = versions(&store).await;
        for gone in ["v0", "v1", ON_V0, STRANDED, ON_STRANDED] {
            assert!(!present(&keys, gone), "{gone}: {keys:?}");
        }
        for kept in ["v2", "v5", "v7", "orphan"]
            .into_iter()
            .chain(MAY_BE_CURRENT)
        {
            assert!(present(&keys, kept), "{kept}: {keys:?}");
        }
        assert!(keys.contains(&"apps/acme/shop/current".to_owned()));
        // At any age, nothing more.
        let later = crate::alarm::now_ms_i64() + 30 * 24 * 3_600_000;
        assert_eq!(
            app.collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert_eq!(versions(&store).await, keys);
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
        // Just past it: the two stranded ones (`v0` is still there).
        assert_eq!(
            app.collect_orphans_at(Duration::from_secs(3600), now + 3_600_000 + 60_000, None)
                .await
                .unwrap(),
            2
        );
    }

    /// A manifest present but unreadable in the lineage (perhaps from a
    /// newer WasmKeep): what lies behind it may be a rollback target, so
    /// nothing outside the walk is deleted.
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

    /// A bucket whose first delete under the app waits until the test
    /// lets it go: the collector paused after its last read of `current`
    /// and before a delete. Every delete is recorded.
    #[derive(Debug, Default, Clone)]
    struct PausedDelete {
        inner: Arc<InMemory>,
        armed: Arc<std::sync::atomic::AtomicBool>,
        reached: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
        deleted: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl std::fmt::Display for PausedDelete {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "paused-delete bucket")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PausedDelete {
        async fn put_opts(
            &self,
            p: &object_store::path::Path,
            b: PutPayload,
            o: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(p, b, o).await
        }
        async fn put_multipart_opts(
            &self,
            p: &object_store::path::Path,
            o: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(p, o).await
        }
        async fn get_opts(
            &self,
            p: &object_store::path::Path,
            o: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(p, o).await
        }
        fn delete_stream(
            &self,
            paths: futures_util::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            // Applied one by one, after the pause if armed.
            let this = self.clone();
            futures_util::StreamExt::boxed(futures_util::StreamExt::then(paths, move |p| {
                let this = this.clone();
                async move {
                    let p = p?;
                    if this.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        this.reached.notify_one();
                        this.resume.notified().await;
                    }
                    this.deleted.lock().unwrap().push(p.to_string());
                    this.inner.delete(&p).await?;
                    Ok(p)
                }
            }))
        }
        fn list(
            &self,
            p: Option<&object_store::path::Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(
            &self,
            a: &object_store::path::Path,
            b: &object_store::path::Path,
            o: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(a, b, o).await
        }
    }

    /// The interleaving the collector must survive: it reads `current`,
    /// and before its delete, a rollback makes `v5` current and a deploy
    /// adopts `v5`'s old child (same content, same `previous`, so the same
    /// id: `put_once` finds every object there, the manifest reads back
    /// equal) and points `current` at it. The version `current` names is
    /// whole afterwards, and the collector never deleted anything of it.
    #[tokio::test]
    async fn a_rollback_and_an_adopting_deploy_during_the_pass_leave_current_whole() {
        let (fixture, _) = with_orphans().await;
        let paused = PausedDelete::default();
        paused
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        for key in versions(&fixture).await {
            let path = object_store::path::Path::from(key);
            let bytes = fixture.get(&path).await.unwrap().bytes().await.unwrap();
            paused.inner.put(&path, bytes.into()).await.unwrap();
        }
        let store: Arc<dyn ObjectStore> = Arc::new(paused.clone());
        let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
        let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
        let collector = tokio::spawn({
            let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
            async move { app.collect_orphans_at(Duration::ZERO, later, None).await }
        });
        // Paused at its first delete, past its last read of `current`
        // (if it deletes nothing, the interleaving runs after it).
        let reached = tokio::time::timeout(Duration::from_secs(5), paused.reached.notified())
            .await
            .is_ok();
        // The rollback to `v5`, then the deploy that adopts OLD_BRANCH.
        let (read, at) = app.read_current().await.unwrap().unwrap();
        app.swap_current(Some(at), "v5", read.seq + 1)
            .await
            .unwrap();
        for key in ["counter.wasm", "manifest"] {
            let path = format!("{OLD_BRANCH}/{key}");
            let (bytes, _) = app.get(&path).await.unwrap().expect("adopted object");
            app.put_once(&path, bytes.to_vec()).await.unwrap();
        }
        let (read, at) = app.read_current().await.unwrap().unwrap();
        app.swap_current(Some(at), OLD_BRANCH, read.seq + 1)
            .await
            .unwrap();
        paused.resume.notify_one();
        collector.await.unwrap().unwrap();
        // `current` names OLD_BRANCH, and all of it is there.
        let now = app.current().await.unwrap().unwrap();
        assert_eq!(now.version, OLD_BRANCH);
        let manifest = app.manifest(OLD_BRANCH).await.unwrap();
        assert_eq!(manifest.previous.as_deref(), Some("v5"));
        for class in manifest.classes.keys() {
            assert!(
                app.get(&format!("{OLD_BRANCH}/{class}.wasm"))
                    .await
                    .unwrap()
                    .is_some(),
                "{class}.wasm of the current version is gone"
            );
        }
        let deleted = paused.deleted.lock().unwrap().clone();
        assert!(reached, "the pass deleted nothing: {deleted:?}");
        assert!(
            deleted.iter().all(|k| !k.contains(OLD_BRANCH)),
            "{deleted:?}"
        );
    }

    /// A directory holding anything a deploy does not write directly
    /// under it, an orphan whose manifest cannot be read, and an app with
    /// nothing deployed: never deleted.
    #[tokio::test]
    async fn unfamiliar_directories_are_kept() {
        let (store, app) = lineage(3).await;
        version_dir(&store, STRANDED, Some(Some(GONE))).await;
        put(&store, &format!("apps/acme/shop/{STRANDED}/deeper/x"), "x").await;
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
        version_dir(&store, STRANDED, Some(Some(GONE))).await;
        let empty = AppRef::new(Arc::clone(&store), "", "acme", "shop");
        assert_eq!(
            empty
                .collect_orphans_at(Duration::ZERO, later, None)
                .await
                .unwrap(),
            0
        );
        assert!(present(&versions(&store).await, STRANDED));
    }

    /// #563: the lineage rule reads the app again before each object it
    /// deletes, not once per version: a tombstone or a restore fence
    /// written while it deletes a version's objects stops it at the next
    /// one, and a pass that finds either plans nothing, orphans included.
    /// Each larger than a record, as a restore's journal can be: told by
    /// its presence, never an error.
    #[tokio::test]
    async fn a_tombstone_or_a_restore_fence_stops_a_pass_at_its_next_delete() {
        let body = "x".repeat(200_000);
        for marker in ["deleted", "restoring"] {
            let (fixture, _) = lineage(7).await;
            let paused = PausedDelete::default();
            paused
                .armed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            for key in versions(&fixture).await {
                let path = object_store::path::Path::from(key);
                let bytes = fixture.get(&path).await.unwrap().bytes().await.unwrap();
                paused.inner.put(&path, bytes.into()).await.unwrap();
            }
            let store: Arc<dyn ObjectStore> = Arc::new(paused.clone());
            let collector = tokio::spawn({
                let app = AppRef::new(Arc::clone(&store), "", "acme", "shop");
                async move { app.collect_versions(5, Duration::ZERO).await }
            });
            tokio::time::timeout(Duration::from_secs(5), paused.reached.notified())
                .await
                .expect("the pass deletes v0");
            put(&store, &format!("apps/acme/shop/{marker}"), &body).await;
            paused.resume.notify_one();
            assert_eq!(collector.await.unwrap().unwrap(), 0, "{marker}");
            assert_eq!(
                paused.deleted.lock().unwrap().clone(),
                vec!["apps/acme/shop/v0/manifest".to_owned()],
                "{marker}"
            );
            assert!(
                versions(&store)
                    .await
                    .contains(&"apps/acme/shop/v0/counter.wasm".to_owned())
            );
            // A pass that starts with the marker there deletes nothing.
            let (store, app) = lineage(7).await;
            version_dir(&store, STRANDED, Some(Some(GONE))).await;
            put(&store, &format!("apps/acme/shop/{marker}"), &body).await;
            let before = versions(&store).await;
            let later = crate::alarm::now_ms_i64() + 2 * 24 * 3_600_000;
            assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
            assert_eq!(
                app.collect_orphans_at(Duration::ZERO, later, None)
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(versions(&store).await, before, "{marker}");
        }
    }

    /// What [`Faulty`] does to the first delete it is sent.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        /// Answered 503 Service Unavailable.
        Unavailable,
        /// Never answered.
        Hangs,
        /// Never answered, and the machine is suspended for a minute
        /// while it is pending: the wall clock moves, the monotonic one
        /// does not.
        HangsAcrossSuspend,
    }

    /// How long each read of the restore fence takes through [`Faulty`]
    /// (paused clock): within [`WATCH_BUDGET`], so that a budget counted
    /// from the delete rather than from the read's sending shows.
    const READ_TAKES: Duration = Duration::from_millis(1500);

    /// The collector's client of a bucket (no retries, as
    /// [`AppRef::with_collector_store`] is given): its first delete
    /// meets `fault`, after `app delete` has written the app's tombstone
    /// if `tombstone`. Every delete sent is recorded, with when it was
    /// sent and, if it was given up, when.
    #[derive(Debug, Clone)]
    struct Faulty {
        inner: Arc<dyn ObjectStore>,
        fault: Arc<std::sync::Mutex<Option<Fault>>>,
        tombstone: bool,
        sent: Arc<std::sync::Mutex<Vec<(String, tokio::time::Instant)>>>,
        given_up: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
    }

    impl Faulty {
        fn new(inner: &Arc<dyn ObjectStore>, fault: Fault, tombstone: bool) -> Self {
            Self {
                inner: Arc::clone(inner),
                fault: Arc::new(std::sync::Mutex::new(Some(fault))),
                tombstone,
                sent: Arc::default(),
                given_up: Arc::default(),
            }
        }

        fn sent(&self) -> Vec<String> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .map(|(k, _)| k.clone())
                .collect()
        }
    }

    impl std::fmt::Display for Faulty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "faulty bucket")
        }
    }

    /// Records when the delete it is dropped with was given up.
    struct OnDrop(Option<Arc<std::sync::Mutex<Option<tokio::time::Instant>>>>);

    impl Drop for OnDrop {
        fn drop(&mut self) {
            if let Some(at) = self.0.take() {
                *at.lock().unwrap() = Some(tokio::time::Instant::now());
            }
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Faulty {
        async fn put_opts(
            &self,
            p: &object_store::path::Path,
            b: PutPayload,
            o: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(p, b, o).await
        }
        async fn put_multipart_opts(
            &self,
            p: &object_store::path::Path,
            o: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(p, o).await
        }
        async fn get_opts(
            &self,
            p: &object_store::path::Path,
            o: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if p.as_ref().ends_with("/restoring") {
                tokio::time::sleep(READ_TAKES).await;
            }
            self.inner.get_opts(p, o).await
        }
        fn delete_stream(
            &self,
            paths: futures_util::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            let this = self.clone();
            futures_util::StreamExt::boxed(futures_util::StreamExt::then(paths, move |p| {
                let this = this.clone();
                async move {
                    let p = p?;
                    this.sent
                        .lock()
                        .unwrap()
                        .push((p.to_string(), tokio::time::Instant::now()));
                    let fault = this.fault.lock().unwrap().take();
                    if fault.is_some() && this.tombstone {
                        put(&this.inner, "apps/acme/shop/deleted", "{}").await;
                    }
                    match fault {
                        Some(Fault::Unavailable) => Err(object_store::Error::Generic {
                            store: "faulty",
                            source: "503 Service Unavailable".into(),
                        }),
                        Some(fault @ (Fault::Hangs | Fault::HangsAcrossSuspend)) => {
                            let _given_up = OnDrop(Some(Arc::clone(&this.given_up)));
                            if fault == Fault::HangsAcrossSuspend {
                                WALL_AHEAD.with(|a| a.set(a.get() + Duration::from_secs(60)));
                            }
                            std::future::pending().await
                        }
                        None => {
                            this.inner.delete(&p).await?;
                            Ok(p)
                        }
                    }
                }
            }))
        }
        fn list(
            &self,
            p: Option<&object_store::path::Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(
            &self,
            a: &object_store::path::Path,
            b: &object_store::path::Path,
            o: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(a, b, o).await
        }
    }

    /// The lineage `v0` to `v6`, `v0` beyond the five kept: collected
    /// through [`Faulty`], the collector's client, whose first delete
    /// meets `fault`.
    async fn collect_with(
        fault: Fault,
        tombstone: bool,
    ) -> (Arc<dyn ObjectStore>, Faulty, Result<usize, DeployError>) {
        let (store, _) = lineage(7).await;
        let faulty = Faulty::new(&store, fault, tombstone);
        let app = AppRef::new(Arc::new(faulty.clone()), "", "acme", "shop")
            .with_collector_store(Arc::new(faulty.clone()));
        let deletes = faulty;
        let result = tokio::time::timeout(
            Duration::from_secs(600),
            app.collect_versions(5, Duration::ZERO),
        )
        .await
        .expect("the pass ends");
        (store, deletes, result)
    }

    /// #577: a delete answered 503 is not resent by the client (it has no
    /// retries) but by the pass, behind a fresh read of the app: a
    /// tombstone written before that read stops it, and no second delete
    /// is sent. Without the tombstone, the pass sends it again and goes on.
    #[tokio::test(start_paused = true)]
    async fn a_delete_answered_503_is_sent_again_only_behind_a_fresh_read() {
        let (store, deletes, result) = collect_with(Fault::Unavailable, true).await;
        assert_eq!(result.unwrap(), 0);
        assert_eq!(
            deletes.sent(),
            vec!["apps/acme/shop/v0/manifest".to_owned()]
        );
        assert!(
            versions(&store)
                .await
                .contains(&"apps/acme/shop/v0/manifest".to_owned())
        );

        let (store, deletes, result) = collect_with(Fault::Unavailable, false).await;
        assert_eq!(result.unwrap(), 1);
        assert_eq!(
            deletes.sent(),
            vec![
                "apps/acme/shop/v0/manifest".to_owned(),
                "apps/acme/shop/v0/manifest".to_owned(),
                "apps/acme/shop/v0/counter.wasm".to_owned(),
            ]
        );
        assert!(!present(&versions(&store).await, "v0"));
    }

    /// #577: a delete with no answer is given up [`DELETE_BUDGET`] after
    /// the sending of the read before it, whatever the client's own
    /// timeout; like a failed one, it is sent again only behind a fresh
    /// read, which a tombstone written meanwhile stops.
    #[tokio::test(start_paused = true)]
    async fn a_delete_over_its_budget_is_given_up_and_sent_again_only_behind_a_fresh_read() {
        let (store, deletes, result) = collect_with(Fault::Hangs, true).await;
        assert_eq!(result.unwrap(), 0);
        assert_eq!(
            deletes.sent(),
            vec!["apps/acme/shop/v0/manifest".to_owned()]
        );
        let sent = deletes.sent.lock().unwrap()[0].1;
        let given_up = deletes.given_up.lock().unwrap().expect("given up");
        // The read before it was sent `READ_TAKES` before the delete.
        let taken = given_up - sent;
        assert!(
            taken + READ_TAKES <= DELETE_BUDGET + BUDGET_CHECK,
            "{taken:?}"
        );
        assert!(taken + READ_TAKES >= DELETE_BUDGET, "{taken:?}");
        assert!(
            versions(&store)
                .await
                .contains(&"apps/acme/shop/v0/manifest".to_owned())
        );

        let (store, deletes, result) = collect_with(Fault::Hangs, false).await;
        assert_eq!(result.unwrap(), 1);
        assert_eq!(deletes.sent().len(), 3, "{:?}", deletes.sent());
        assert!(!present(&versions(&store).await, "v0"));
    }

    /// #577: a pending delete is given up by the wall clock too: a suspend
    /// while it is pending, which the monotonic clock does not count,
    /// spends its budget, and the next check gives it up.
    #[tokio::test(start_paused = true)]
    async fn a_suspend_while_a_delete_is_pending_gives_it_up() {
        let (_, deletes, result) = collect_with(Fault::HangsAcrossSuspend, true).await;
        assert_eq!(result.unwrap(), 0);
        assert_eq!(
            deletes.sent(),
            vec!["apps/acme/shop/v0/manifest".to_owned()]
        );
        let sent = deletes.sent.lock().unwrap()[0].1;
        let given_up = deletes.given_up.lock().unwrap().expect("given up");
        assert!(given_up - sent <= BUDGET_CHECK, "{:?}", given_up - sent);
    }

    /// A bucket whose reads of the restore fence set this thread's wall
    /// clock a minute ahead, as a suspend of the machine during the read
    /// would: the monotonic clock does not see it.
    #[derive(Debug, Clone)]
    struct Suspends(Arc<dyn ObjectStore>);

    impl std::fmt::Display for Suspends {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "suspending bucket")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Suspends {
        async fn put_opts(
            &self,
            p: &object_store::path::Path,
            b: PutPayload,
            o: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.0.put_opts(p, b, o).await
        }
        async fn put_multipart_opts(
            &self,
            p: &object_store::path::Path,
            o: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(p, o).await
        }
        async fn get_opts(
            &self,
            p: &object_store::path::Path,
            o: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if p.as_ref().ends_with("/restoring") {
                WALL_AHEAD.with(|a| a.set(a.get() + Duration::from_secs(60)));
            }
            self.0.get_opts(p, o).await
        }
        fn delete_stream(
            &self,
            paths: futures_util::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.0.delete_stream(paths)
        }
        fn list(
            &self,
            p: Option<&object_store::path::Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.0.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.0.list_with_delimiter(p).await
        }
        async fn copy_opts(
            &self,
            a: &object_store::path::Path,
            b: &object_store::path::Path,
            o: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(a, b, o).await
        }
    }

    /// #577: a read of the app counts as slow by the wall clock too (the
    /// monotonic clock stops across a suspend): no delete follows it.
    #[tokio::test]
    async fn a_read_slow_by_the_wall_clock_alone_stops_the_pass() {
        let (store, _) = lineage(7).await;
        let before = versions(&store).await;
        let app = AppRef::new(Arc::new(Suspends(Arc::clone(&store))), "", "acme", "shop");
        assert_eq!(app.collect_versions(5, Duration::ZERO).await.unwrap(), 0);
        assert_eq!(versions(&store).await, before);
    }

    /// Time since a [`Stamp`] is the longer of the two clocks; a wall
    /// clock that went back spends it all. The pass's deadline uses the
    /// same rule.
    #[test]
    fn time_since_counts_the_longer_clock() {
        let (s, m) = (Duration::from_secs(1), Duration::from_millis(1));
        assert_eq!(by_both(s, Some(m)), s);
        assert_eq!(by_both(m, Some(s)), s);
        assert_eq!(by_both(m, None), Duration::MAX);
        let start = Stamp::now();
        assert!(!expired(start));
        WALL_AHEAD.with(|a| a.set(PASS_BUDGET));
        assert!(expired(start));
        assert!(start.elapsed() > SEND_BY);
        WALL_AHEAD.with(|a| a.set(Duration::ZERO));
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
    /// Returns (versions removed, asset objects removed). Commands give
    /// the app a client without retries for the deletes first
    /// ([`AppRef::with_collector_store`]); with any client, each delete
    /// is given up [`DELETE_BUDGET`] after the read before it.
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
        // Read again right before each asset delete (#576), as the version
        // rules do (#563): nothing is planned while the app has a tombstone
        // or a restore fence.
        let watch = self.watch().await?;
        if !watch.quiet() {
            eprintln!("nothing collected: the app is being deleted or restored");
            return Ok((0, 0));
        }
        let current = watch.current.clone();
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
        let start = Stamp::now();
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
                        active |=
                            self.delete_candidate(&marker, start, None).await? != Outcome::Deleted;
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
                    self.delete_candidate(&marker, start, None).await?;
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
                // The app is read again after the HEAD, right before the
                // delete; a slow HEAD must not extend the deadline either.
                match self
                    .delete_candidate(&candidate, start, Some(&watch))
                    .await?
                {
                    Outcome::Deleted => deleted += 1,
                    Outcome::Kept => {}
                    Outcome::Changed => break,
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

    /// Deletes `candidate` if it is still as listed and `start`'s deadline
    /// has not passed ([`Self::guarded_delete`]). With `watch`, the app is
    /// read last, right before the delete is sent, and nothing is deleted
    /// if it changed (#576). The HEAD is not an atomic compare-and-delete:
    /// the marker protocol is the safety boundary; the HEAD keeps
    /// replacements observed since listing.
    async fn delete_candidate(
        &self,
        candidate: &object_store::ObjectMeta,
        start: Stamp,
        watch: Option<&Watch>,
    ) -> Result<Outcome, DeployError> {
        self.guarded_delete(
            &candidate.location,
            Guard::Listed(candidate, watch),
            Some(start),
        )
        .await
    }
}

/// What [`AppRef::guarded_delete`] did.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Deleted,
    /// Changed or gone since listed, or past the pass's deadline.
    Kept,
    /// The app's [`Watch`] changed: the pass stops.
    Changed,
}
/// Whether the pass begun at `start` is past [`PASS_BUDGET`], by either
/// clock.
fn expired(start: Stamp) -> bool {
    start.elapsed() >= PASS_BUDGET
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
