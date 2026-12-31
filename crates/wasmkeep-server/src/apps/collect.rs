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
//! **Ids** (#578). A version's id is drawn for the deploy or the rollback
//! that writes it, and never used again; a rollback writes a copy of the
//! version it goes back to. So `current` only ever moves to a directory
//! that its own command has just written, from the `current` that command
//! read. A pass that sends a delete in the lineage's version V planned with
//! V behind `current`: V was written and current before, and no command
//! makes `current` name V again. However late the delete lands, it takes
//! nothing of the version `current` names, of a rollback's copy, nor of an
//! app deleted and created again. A rollback that copies V meanwhile makes
//! the whole copy before it writes `current`, or fails.
//!
//! What rests on time is what writes an id again: `backup restore`, which
//! puts back the ids it saved, and a `wasmkeep` before 0.19, whose ids are
//! hashes of the content and whose rollback names V itself. Against them,
//! see "What a delete rests on" below.
//!
//! **Versions outside the lineage** (#483): a version a rollback stepped
//! back from or copied, a directory a deploy or a rollback left when it
//! stopped, the versions behind one whose manifest is gone. A second rule
//! ([`AppRef::collect_orphans_at`]) deletes only a directory that no
//! command from 0.19 on can ever point `current` at again, whatever
//! happens while the pass runs, whatever the retention and however late a
//! delete lands. A collection by an older `wasmkeep` does not know this
//! rule's exception for a version before `current` that lost its manifest:
//! beside one, only the retention protects a rollback's copy then.
//!
//! A directory's `previous` tells. The command that wrote it switches
//! `current` only from the version it read there. For a deploy that is the
//! directory's `previous`; for a rollback it is a version whose `previous`
//! has the directory's `previous`. A deploy before 0.19 may also adopt a
//! directory whose `previous` is current, and its rollback name the
//! `previous` of `current`. So a directory can become current only if its
//! `previous` is in the lineage (every version the walk from `current`
//! reaches), or can itself. A pass takes that closure over what the bucket
//! holds:
//!
//! - **can be current** ("adoptable"): every version of the lineage; every
//!   directory whose `previous` cannot be told (no manifest, one that
//!   cannot be read, anything but objects directly under it); every
//!   directory that names no `previous`, while the lineage goes back to
//!   such a version too (a rollback to it may be under way; a first deploy
//!   needs an app without `current`); and every directory whose `previous`
//!   is adoptable, again and again until nothing changes;
//! - **collected**: every other directory named like a generated id (16
//!   lowercase hex digits; nothing else beside the versions, such as
//!   `current`, `secrets`, `_assets` or the app's markers, is ever a
//!   candidate), once every object in it is older than the retention
//!   window, manifest first.
//!
//! The version before `current` is always in the lineage and kept
//! ([`KEEP_PREVIOUS`] is at least one), so the version a rollback under way
//! copies, and the `previous` of its copy, are known. Not if a delete sent
//! before that version was this close to `current` lands late and takes its
//! manifest: nothing outside the lineage is collected then, until a deploy
//! puts another version there. Nor is anything
//! while the lineage is not known to its end (a manifest present but
//! unreadable, perhaps from a newer WasmKeep, an id that is not one, or a
//! cycle). `current` is also read again before each delete, and the pass
//! stops if it changed.
//!
//! **What a delete rests on**, against a restore and beside an older
//! `wasmkeep` (#563): both rules read the app again before each object
//! they delete, not only `current` ([`Watch`]): a pass sends no delete
//! once the app has a tombstone or a restore fence, and plans nothing
//! while it does. `--recreate` waits [`super::LATE_WRITES`] after the
//! tombstone, and a restore that writes the deploy back as long after its
//! fence, so a delete sent before either has landed by the time they
//! write a version. Every writer of `current` (a deploy, a rollback, a
//! restore) then checks that the objects of the version it names are
//! there ([`AppRef::missing_objects`]), and writes a missing one again.
//! This rests on a bound: a delete lands
//! within that wait of the sending of the read before it, which is why a
//! read slower than [`WATCH_BUDGET`] stops the pass ([`AppRef::unchanged`],
//! #576), and why every delete goes through a client with no retries,
//! is started within [`SEND_BY`] of that read's sending and given up
//! [`DELETE_BUDGET`] after it, by both clocks, and is sent again only
//! behind a fresh read ([`AppRef::guarded_delete`], #577). A process
//! frozen after its last clock check and before its delete leaves is not
//! covered (ADR 0012, amendments for #563, #577 and #578).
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

use super::{AppRef, DeployError, provider};

/// Versions kept before the current one, for rollbacks. A pass keeps at
/// least one: a rollback under way copies it (the module's "Versions
/// outside the lineage").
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
    /// pass stops (#563). A `keep_previous` of zero keeps one.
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
        let keep_previous = keep_previous.max(1);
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
                        Err(e) => return Err(provider(e)),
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
                    Err(e) => return Err(provider(e)),
                }
            }
            let manifest = self.manifest_path(version);
            let had_manifest = match self.store.head(&manifest).await {
                Ok(_) => true,
                // A pass that stopped after the manifest: no node can load
                // this version, so finishing its deletion is safe.
                Err(object_store::Error::NotFound { .. }) => false,
                Err(e) => return Err(provider(e)),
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
                .map_err(provider)?;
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

    /// Removes what is left of the version `lost`, which had no manifest
    /// when a deploy replaced it with `now`: its directory says nothing of
    /// what it was, so no pass would ever take it. No command names it
    /// again, nor copies it: no manifest names it as `previous`. Behind the
    /// same reads as a pass's deletes, and only while `now` is current; not
    /// if its manifest is there after all.
    pub(super) async fn remove_replaced(
        &self,
        lost: &str,
        now: &super::Current,
    ) -> Result<(), DeployError> {
        let watch = self.watch().await?;
        let left: Vec<_> = self
            .store
            .list(Some(&self.path(lost)))
            .try_collect()
            .await
            .map_err(provider)?;
        let manifest = self.manifest_path(lost);
        if !watch.quiet()
            || watch.current.as_ref() != Some(now)
            || !is_version_id(lost)
            || left.iter().any(|object| object.location == manifest)
        {
            return Ok(());
        }
        for object in left {
            let guard = Guard::App(&watch);
            if self.guarded_delete(&object.location, guard, None).await? != Outcome::Deleted {
                break;
            }
        }
        Ok(())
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
            .map_err(provider)?;
        let mut orphans: Vec<String> = listed
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(str::to_owned))
            .filter(|id| is_generated_id(id) && !lineage.versions.contains(id))
            .collect();
        orphans.sort();
        let mut dirs: Vec<Directory> = Vec::new();
        for version in orphans {
            if start.is_some_and(expired) {
                return Ok(0);
            }
            let objects: Vec<object_store::ObjectMeta> = self
                .store
                .list(Some(&self.path(&version)))
                .try_collect()
                .await
                .map_err(provider)?;
            let parent = self.parent_of(&version, &objects).await?;
            dirs.push(Directory {
                version,
                objects,
                parent,
            });
        }
        let adoptable = adoptable(&lineage, &dirs);
        let window = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
        let cutoff = now_ms.saturating_sub(window);
        let mut deleted = 0;
        for Directory {
            version, objects, ..
        } in dirs
        {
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
    /// `objects`, if it can be told: [`Parent::Untold`] for a directory
    /// with anything but objects directly under it, without a manifest, or
    /// with one that cannot be read.
    async fn parent_of(
        &self,
        version: &str,
        objects: &[object_store::ObjectMeta],
    ) -> Result<Parent, DeployError> {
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
            return Ok(Parent::Untold);
        }
        match self.manifest(version).await {
            Ok(m) => Ok(match m.previous {
                None => Parent::First,
                Some(p) if is_version_id(&p) => Parent::Version(p),
                Some(_) => Parent::Untold,
            }),
            // Unreadable (perhaps newer), or gone since the listing.
            Err(DeployError::Corrupt(_)) => Ok(Parent::Untold),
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
                        Err(e) => return Err(provider(e)),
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
                    let error = provider(e);
                    eprintln!("{path}: delete failed, read again before another: {error}");
                    failure = Some(error);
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
    pub(super) async fn exists(&self, key: &str) -> Result<bool, DeployError> {
        match self.store.head(&self.path(key)).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(provider(e)),
        }
    }

    /// Every version of `current`'s lineage, if it is known to its end:
    /// `None` if the walk meets a manifest present but unreadable, an id
    /// that is not one, or a cycle, or if the manifest of `current` or of
    /// the version before it is missing. Further back a missing manifest
    /// ends it (a version half deleted: nothing behind it is reachable).
    async fn whole_lineage(&self, current: &str) -> Result<Option<Lineage>, DeployError> {
        let mut lineage = HashSet::new();
        let mut to_first = false;
        let mut at = Some(current.to_owned());
        while let Some(version) = at {
            if !is_version_id(&version) || !lineage.insert(version.clone()) {
                return Ok(None);
            }
            at = match self.manifest(&version).await {
                Ok(manifest) => {
                    to_first = manifest.previous.is_none();
                    manifest.previous
                }
                Err(DeployError::Corrupt(_)) => {
                    match self.store.head(&self.manifest_path(&version)).await {
                        Ok(_) => return Ok(None),
                        // The version before `current` (or `current` itself)
                        // lost its manifest: a rollback that read it before
                        // may be writing its copy, whose `previous` this can
                        // no longer tell.
                        Err(object_store::Error::NotFound { .. }) if lineage.len() <= 2 => {
                            return Ok(None);
                        }
                        Err(object_store::Error::NotFound { .. }) => None,
                        Err(e) => return Err(provider(e)),
                    }
                }
                Err(e) => return Err(e),
            };
        }
        Ok(Some(Lineage {
            versions: lineage,
            to_first,
        }))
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

/// The versions the walk from `current` reaches.
struct Lineage {
    versions: HashSet<String>,
    /// Whether it goes back to a version that names no `previous`.
    to_first: bool,
}

/// A version directory outside the lineage.
struct Directory {
    version: String,
    objects: Vec<object_store::ObjectMeta>,
    parent: Parent,
}

/// What a directory's manifest says of the version before it.
enum Parent {
    Version(String),
    /// None: a first version, or a rollback's copy of one.
    First,
    /// It cannot be told.
    Untold,
}

/// The versions that may be current, now or later: the lineage, and of
/// `dirs`, until nothing changes, those the module's "Versions outside the
/// lineage" says.
fn adoptable(lineage: &Lineage, dirs: &[Directory]) -> HashSet<String> {
    let mut adoptable = lineage.versions.clone();
    loop {
        let mut grew = false;
        for dir in dirs {
            let may = match &dir.parent {
                Parent::Version(p) => adoptable.contains(p),
                Parent::First => lineage.to_first,
                Parent::Untold => true,
            };
            if may && adoptable.insert(dir.version.clone()) {
                grew = true;
            }
        }
        if !grew {
            return adoptable;
        }
    }
}

/// Whether `id` has the shape of the ids deploys generate (16 lowercase
/// hex digits): the only directories
/// collected outside the lineage.
fn is_generated_id(id: &str) -> bool {
    id.len() == 16 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `id` is a key deploys write: one non-empty segment of
/// lowercase letters and digits (ids are hex). Anything else (`/`, an
/// empty string, a hand-edited value) is never used to build a path to
/// delete under.
fn is_version_id(id: &str) -> bool {
    // `secrets`, `tls`, `current` and `changed` live beside the versions (ADR
    // 0016; `crate::https::bucket`; `wasmkeep_cluster::app_changed`): never a
    // version to collect, whatever a manifest's `previous` says.
    !matches!(id, "secrets" | "tls" | "current" | "changed")
        && !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fence_tests;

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
                .map_err(provider)?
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
            .map_err(provider)?;
        let result = async {
            let tc = self
                .store
                .head(&key)
                .await
                .map_err(provider)?
                .last_modified
                .timestamp_millis();
            let deploying: Vec<_> = self
                .store
                .list(Some(&self.path("_assets/deploying")))
                .try_collect()
                .await
                .map_err(provider)?;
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
                    .map_err(provider)?;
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
                .map_err(provider)?;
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
        let cleanup = self.store.delete(&key).await.map_err(provider);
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
            .map_err(provider)?;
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
                Err(e) => return Err(provider(e)),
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
