//! The removal of ended actors' records ([ADR 0054], sections 2, 4 and 5),
//! the actor's side: the removal job, which runs in the actor's mailbox
//! and no guest code, and the removal pass that starts it.
//!
//! **The job** ([`ActorState::remove_ended`]): the record acquired only as
//! listed and naming nobody (`Owners::acquire_unchanged`), the actor
//! restored and judged ended ([`ActorState::judge_ended`]: a delete's own
//! database at its head with nothing older left, or an empty history; no
//! alarm; no operator delete or move pending; the record unwritten for
//! `ended_record_age` and the skew bound). Not ended: its entries at or
//! below the hold's generation are deleted and it is released as usual.
//! Ended: the hold is taken out of its cell (this node stops acting as the
//! owner, no upload of it is acknowledged), then steps 3 to 7 of
//! `wasmkeep_cluster::removal::remove`: the generation floor, the mark,
//! the history, the mark's delete, the entries. A removal stopped before
//! its mark releases the hold; one stopped after it leaves the mark for a
//! finisher. The node's local files of the actor go, as after a delete;
//! other nodes' copies go by their own sweep (`reclaim.rs`, amendment 25).
//! Idle expiry runs the same steps inline, under the hold its job already
//! has, when it finds a deleted actor whose record is old enough
//! ([`ActorState::remove_under_hold`]).
//!
//! **The pass** ([`removal_loop`]), on the app's collecting node (the
//! lowest-id live node of 0.15 or later), every expiry period (or
//! `ended_record_age`, if shorter, as in tests), once the
//! gate reads open: the ended index listed from a cursor kept in memory,
//! at most [`PAGES_PER_PASS`] pages, and per actor listed one read of its
//! record (an actor whose record segment is shortened with a hash is
//! named by an entry's body, or left: ADR 0054, amendment 18). Absent:
//! its entries go. A stale mark: finished. Held, carrying
//! a pointer, or written within `ended_record_age`: left for a later pass.
//! Otherwise a job, [`PARALLEL`] at a time, at most [`MAX_PER_PASS`] a
//! pass, none started once the pass period has passed.
//!
//! [ADR 0054]: ../../../../docs/adr/0054-ownership-records-that-are-removed.md

use object_store::ObjectStoreExt as _;

use super::*;
use crate::cluster::RECORD_CHANGED;
use wasmkeep_cluster::expiry::deleted_at_head;
use wasmkeep_cluster::removal::{Mark, Removed};
use wasmkeep_cluster::replication::{EMPTY, Listing, SegmentId};

/// Pages of the ended index a pass lists, at most.
pub(crate) const PAGES_PER_PASS: usize = 10;

/// Removals a pass starts, at most.
pub(crate) const MAX_PER_PASS: usize = 1_000;

/// Removal jobs at once.
pub(crate) const PARALLEL: usize = 4;

/// How long a pass waits for one job.
const REMOVE_WAIT: Duration = Duration::from_secs(60);

/// What a removal job did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Removal {
    /// The record, the history and the entries are gone, or the mark is
    /// left for a finisher.
    Removed,
    /// Judged not ended (why): its entries cleared, released as usual.
    NotEnded(&'static str),
    /// Not taken: the record changed since it was listed, or names a
    /// holder or a pointer.
    Changed,
    /// Not taken: the actor is in use here (`active`, `socket`).
    Kept(&'static str),
    /// Not done: refused or failed.
    Refused(String),
}

impl ActorState {
    /// The removal job of the actor whose record was listed at `listed`
    /// (its `ETag`), last written at `modified_ms` (the bucket's clock).
    pub(super) async fn remove_ended(&mut self, listed: String, modified_ms: u64) -> Removal {
        let Some(cluster) = self.cluster.clone() else {
            return Removal::Refused("not in a cluster".into());
        };
        if !cluster.records_removed_gate(false).await {
            return Removal::Refused("the gate of records-removed is closed".into());
        }
        if self.held.is_some() || self.live.is_some() {
            return Removal::Kept("active");
        }
        if cluster.is_parked(&self.address) || self.sockets.reserved_by(&self.address) > 0 {
            return Removal::Kept("socket");
        }
        self.owner_hint = None;
        match self
            .ensure_owner_with(Some((&listed, modified_ms)), false)
            .await
        {
            Ok(()) => {}
            Err(OwnershipError::Refused(why)) if why == RECORD_CHANGED => {
                return Removal::Changed;
            }
            Err(OwnershipError::NotOwner { .. }) => return Removal::Changed,
            Err(
                OwnershipError::Unavailable(e)
                | OwnershipError::Refused(e)
                | OwnershipError::Broken(e),
            ) => return Removal::Refused(e),
            Err(OwnershipError::Elsewhere { .. }) => {
                return Removal::Refused("this node is draining or moving the actor".into());
            }
        }
        let Some(generation) = self.hold_generation() else {
            return Removal::Refused("the actor is not held".into());
        };
        match self.judge_ended(&cluster, modified_ms).await {
            Ok(Ok(history)) => self.remove_under_hold(&cluster, history, "pass").await,
            Ok(Err("erase")) => self.erase_again().await,
            Ok(Err(why)) => {
                // A hint proved wrong (woken and written since): its
                // entries go, the actor is released as usual. One not old
                // enough yet, or with a request pending, is judged again
                // by a later pass.
                if matches!(why, "written" | "alarm" | "local") {
                    cluster.judged_not_ended(&cluster.owner_key(&self.address), generation);
                    let record = wasmkeep_storage::encode_segment(self.address.name());
                    cluster
                        .clear_ended(self.address.class(), &record, generation)
                        .await;
                }
                Removal::NotEnded(why)
            }
            Err(e) => Removal::Refused(e),
        }
    }

    /// A deleted actor whose history still holds objects older than its
    /// delete's reset, this long after the delete (its second erase was
    /// lost: it is owed in memory only): deleted again under this hold, as
    /// idle expiry deletes such an actor (ADR 0054, amendment 16). The new
    /// delete's reset and snapshot are of this hold's generation, so its
    /// own erase, at once, takes every older object, whatever the class's
    /// idle limit; its release writes a new entry, and a later pass
    /// removes the actor. The old entries stay until then. Not done: the
    /// entries stay, and the next pass judges it again.
    async fn erase_again(&mut self) -> Removal {
        let (marker, stale, alarm) = match self.delete_marks().await {
            Ok(read) => read,
            Err(e) => return Removal::Refused(format!("reading the database: {e}")),
        };
        if alarm.is_some() {
            return Removal::NotEnded("alarm");
        }
        // The operator delete's marker is carried over, as the expiry's
        // delete carries it.
        match self.delete_recorded(stale, marker, true).await {
            Ok(()) => {
                tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), "removal: deleted again to erase what its lost second erase left");
                Removal::NotEnded("erase")
            }
            Err(e) => Removal::Refused(format!("deleting again to erase: {e}")),
        }
    }

    /// ADR 0054, section 2, judged under the hold this job has, after its
    /// restore: `Ok(Ok(history))`, the history keys (relative to the
    /// actor's prefix) to delete, if the actor has ended; `Ok(Err(why))`
    /// if it has not.
    pub(super) async fn judge_ended(
        &mut self,
        cluster: &Arc<Cluster>,
        modified_ms: u64,
    ) -> Result<Result<Vec<String>, &'static str>, String> {
        let skew = cluster.lease_config.max_skew_ms();
        let age = u64::try_from(cluster.ended_record_age().as_millis()).unwrap_or(u64::MAX);
        if now_ms() <= modified_ms.saturating_add(age).saturating_add(skew) {
            return Ok(Err("young"));
        }
        let pending =
            |class: &str, name: &str| class == self.address.class() && name == self.address.name();
        if cluster.deletes().iter().any(|d| pending(&d.class, &d.name))
            || cluster.moves().iter().any(|m| pending(&m.class, &m.name))
        {
            return Ok(Err("requested"));
        }
        let head = match self.replica() {
            Some(slot) => slot.lock().await.head(),
            None => return Err("no replication for the actor".into()),
        };
        if head == EMPTY {
            // Nothing in the bucket: ended only if nothing is on this
            // node's disk either. A local database the restore adopted
            // (one from before the node joined a cluster, or whose first
            // snapshot never landed) is the actor's data: not ended, and
            // nothing is opened or created here.
            let path = self
                .storage
                .db_path(self.address.class(), self.address.name());
            let local = tokio::task::spawn_blocking(move || {
                let files = wasmkeep_storage::ActorFiles::new(&path);
                [path.clone(), files.with(wasmkeep_storage::files::WAL)]
                    .iter()
                    .any(|p| std::fs::symlink_metadata(p).is_ok())
            })
            .await
            .map_err(|e| e.to_string())?;
            if local {
                return Ok(Err("local"));
            }
            let history = history_keys(cluster, &self.address).await?;
            return Ok(ended_shape(head, None, history));
        }
        let (_, indexed, alarm) = self
            .delete_marks()
            .await
            .map_err(|e| format!("reading the database: {e}"))?;
        if indexed.is_some() || alarm.is_some() {
            return Ok(Err("alarm"));
        }
        let replaced = self
            .restore_meta("replaced")
            .await
            .map_err(|e| format!("reading the database: {e}"))?;
        let history = history_keys(cluster, &self.address).await?;
        Ok(ended_shape(head, replaced.as_deref(), history))
    }

    /// Steps 3 to 7 of a removal under the hold this job has (ADR 0054,
    /// section 4), the actor judged ended over `history`. `by` labels the
    /// count (`pass`, `expiry`).
    pub(super) async fn remove_under_hold(
        &mut self,
        cluster: &Arc<Cluster>,
        history: Vec<String>,
        by: &'static str,
    ) -> Removal {
        // A whole-app restore or a delete of the app under way: nothing
        // is written (the requests are also fenced by the app's gate).
        if let Err(why) = cluster.fresh_app_epoch_ok().await {
            return Removal::Refused(why);
        }
        self.live = None;
        self.db = None;
        self.cancel_periodic_upload();
        let Some(held) = self.held.take() else {
            return Removal::Refused("the actor is not held".into());
        };
        let Some((hold, epoch)) = held.take_for_removal() else {
            return Removal::Refused("the hold ended".into());
        };
        // A delete's own database is all the local files hold; over an
        // empty history they may hold a database from before the node
        // joined a cluster, never uploaded: kept, and set aside by the
        // next restore (the floor is above 0 from step 3 on).
        let local_is_reset = !history.is_empty();
        let removed = cluster
            .run_removal(&self.address, &hold, epoch, &history)
            .await;
        match removed {
            Err(e) => {
                // Nothing written over the record (or a write without an
                // answer, which the release then finds): released.
                cluster.release_taken(hold);
                Removal::Refused(e.to_string())
            }
            // The mark's condition failed: another node took the actor, or
            // this mark landed unanswered and a retry met it. Released as
            // a dropped hold would be: superseded either way (a mark that
            // landed is finished once stale).
            Ok(Removed::Changed) => {
                cluster.release_taken(hold);
                Removal::Changed
            }
            Ok(outcome @ (Removed::Done | Removed::Unfinished)) => {
                cluster.removal_ended(&hold);
                // The node's own files go, as after a delete: an empty
                // history never adopts them again.
                if local_is_reset && let Err(e) = self.remove_files().await {
                    tracing::warn!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), error = %e, "removing a removed actor's local files failed");
                }
                if outcome == Removed::Done {
                    crate::metrics::record_removed(by);
                    tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), generation = hold.generation, "removed an ended actor's record and history");
                } else {
                    tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), generation = hold.generation, "a removal stopped after its mark; the mark is finished once stale");
                }
                Removal::Removed
            }
        }
    }
}

/// The keys of `address`'s history, relative to its prefix.
pub(super) async fn history_keys(
    cluster: &Cluster,
    address: &ActorAddress,
) -> Result<Vec<String>, String> {
    let prefix = format!("{}/", cluster.history_key(address));
    let listed = crate::replica::list_listed(&cluster.store, &prefix, Some(cluster.lease_attempt))
        .await
        .map_err(|e| format!("listing the history: {e}"))?;
    Ok(listed.into_iter().map(|(key, _)| key).collect())
}

/// Whether a restored actor at `head`, whose database's `replaced` meta is
/// `replaced`, with `history` in the bucket, is empty by construction
/// (ADR 0054, section 2): the history empty and the head the empty
/// database (it never wrote), or a delete's own database at its head and
/// nothing in the history but the reset and the snapshot at it. A
/// compacted idle actor has the same two objects; only its database
/// tells it apart.
pub(super) fn ended_shape(
    head: SegmentId,
    replaced: Option<&str>,
    history: Vec<String>,
) -> Result<Vec<String>, &'static str> {
    if history.is_empty() {
        return if head == EMPTY {
            Ok(history)
        } else {
            Err("written")
        };
    }
    if !deleted_at_head(replaced, head) {
        return Err("written");
    }
    let listing = Listing::from_keys(history.iter().map(String::as_str));
    let compact = history.len() == listing.segments.len() + listing.snapshots.len()
        && listing.segments.iter().all(|s| s.id == head)
        && listing.snapshots.iter().all(|s| *s == head);
    if compact { Ok(history) } else { Err("erase") }
}

/// Every pass period, while this node removes for its app: one pass.
/// Runs until the service is dropped or stops.
pub(super) async fn removal_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    if !cluster.removal_pass {
        return;
    }
    // The expiry's period, or the age if shorter (a test's).
    let every = cluster
        .expiry_every
        .min(cluster.ended_record_age())
        .max(Duration::from_millis(100));
    // Where the next pass lists the ended index from (a key), or the
    // start.
    let mut cursor: Option<String> = None;
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if cluster.app_refusal().is_some()
            || inner
                .deploy_behind
                .load(std::sync::atomic::Ordering::Acquire)
            || !cluster.collects_removals()
            || !cluster.records_removed_gate(true).await
        {
            continue;
        }
        cursor = removal_pass(&inner, &cluster, cursor).await;
    }
}

/// One pass from `cursor`; where the next one starts. The actors listed
/// are examined in key order, [`PARALLEL`] at a time, until
/// [`MAX_PER_PASS`] jobs were started or the pass period passed; the next
/// pass goes on from the last actor examined, so entries not old enough
/// yet never hold back the ones after them for long.
async fn removal_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    cursor: Option<String>,
) -> Option<String> {
    let started = tokio::time::Instant::now();
    let mut from = cursor;
    let mut started_jobs = 0;
    for _ in 0..PAGES_PER_PASS {
        let (entries, page_next) = match cluster.list_ended_page(from.as_deref()).await {
            Ok(page) => page,
            Err(e) => {
                tracing::warn!(error = %e, "removal pass: listing the ended index failed");
                return from;
            }
        };
        // One per actor, at its highest entry, in key order.
        let mut actors: Vec<(String, String, u64)> = Vec::new();
        for e in entries {
            match actors.last_mut() {
                Some(last) if last.0 == e.class && last.1 == e.record => {
                    last.2 = last.2.max(e.generation);
                }
                _ => actors.push((e.class, e.record, e.generation)),
            }
        }
        for batch in actors.chunks(PARALLEL) {
            if started_jobs >= MAX_PER_PASS || started.elapsed() >= cluster.expiry_every {
                return from;
            }
            let examined =
                futures_util::future::join_all(batch.iter().map(|(class, record, generation)| {
                    examine(inner, cluster, class, record, *generation)
                }))
                .await;
            started_jobs += examined.into_iter().filter(|started| *started).count();
            if let Some((class, record, generation)) = batch.last() {
                from = Some(cluster.ended_entry_key(class, record, *generation));
            }
        }
        match page_next {
            Some(next) => from = Some(next),
            // The end of the index: the next pass starts again.
            None => return None,
        }
    }
    from
}

/// One actor of the ended index, by its class and record segment: whether
/// a job was started for it.
async fn examine(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    class: &str,
    record: &str,
    generation: u64,
) -> bool {
    if !read(&inner.classes).contains_key(class) {
        return false;
    }
    // A long name shortened with a hash: told back by an entry's body
    // (#610), or left.
    let name = match wasmkeep_storage::decode_segment(record) {
        Some(name) => name,
        None => match cluster.name_from_entries(class, record).await {
            Some(name) => name,
            None => return false,
        },
    };
    let Ok(address) = ActorAddress::new(&inner.tenant, class, &name) else {
        return false;
    };
    candidate(inner, cluster, &address, record, generation).await
}

/// One actor of the ended index, its highest entry at `generation`:
/// whether a job was started for it.
async fn candidate(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    record: &str,
    generation: u64,
) -> bool {
    let path = object_store::path::Path::from(format!(
        "{}{}",
        cluster.state_root().prefix(),
        cluster.owner_key(address)
    ));
    let read = tokio::time::timeout(cluster.lease_attempt, async {
        match cluster.store.get(&path).await {
            Ok(got) => {
                let meta = got.meta.clone();
                got.bytes().await.map(|b| Some((meta, b)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    })
    .await;
    let (meta, body) = match read {
        Ok(Ok(Some(found))) => found,
        // Removed already (or never written): the entries are left over.
        Ok(Ok(None)) => {
            cluster
                .clear_ended(address.class(), record, generation)
                .await;
            return false;
        }
        _ => return false,
    };
    if let Some(mark) = Mark::decode(&body) {
        let version = wasmkeep_cluster::lease::Version(format!(
            "{}\n{}",
            meta.e_tag.as_deref().unwrap_or_default(),
            meta.version.as_deref().unwrap_or_default()
        ));
        if mark.stale(now_ms(), &cluster.lease_config) {
            cluster.finish_removal(address, mark, &version).await;
        }
        return false;
    }
    let Some(owner) = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body) else {
        return false;
    };
    if owner.holder.is_some() || owner.carries() {
        return false;
    }
    let modified_ms = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
    let age = u64::try_from(cluster.ended_record_age().as_millis()).unwrap_or(u64::MAX);
    if now_ms()
        <= modified_ms
            .saturating_add(age)
            .saturating_add(cluster.lease_config.max_skew_ms())
    {
        return false;
    }
    if inner.mailboxes.contains(address)
        || cluster.holds_here(address)
        || cluster.is_parked(address)
        || inner.sockets.has_open(address)
    {
        return false;
    }
    let Some(etag) = meta.e_tag.clone() else {
        return false;
    };
    let job =
        inner
            .mailboxes
            .submit_wait(address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.remove_ended(etag, modified_ms))
            });
    let outcome = match tokio::time::timeout(REMOVE_WAIT, job).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(e)) => Removal::Refused(e.to_string()),
        Err(_) => Removal::Refused("the removal did not finish in time".into()),
    };
    if let Removal::Refused(why) = &outcome {
        tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), %why, "removal: not removed");
    }
    if !matches!(outcome, Removal::Kept("active")) {
        inner.mailboxes.hibernate(address);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmkeep_cluster::replication::{Segment, segment_key, snapshot_key};

    #[test]
    fn only_an_empty_database_by_construction_has_ended() {
        let head = SegmentId {
            generation: 4,
            txid: 9,
        };
        let reset = segment_key(&Segment {
            id: head,
            parent_generation: 3,
        });
        let snap = snapshot_key(head);
        let delete = Some("delete 9 1700000000000 4");
        // Never wrote.
        assert_eq!(ended_shape(EMPTY, None, vec![]), Ok(vec![]));
        // A delete's own database, nothing older left.
        assert_eq!(
            ended_shape(head, delete, vec![reset.clone(), snap.clone()]),
            Ok(vec![reset.clone(), snap.clone()])
        );
        // A compacted idle actor: the same two objects, no delete label.
        assert_eq!(
            ended_shape(head, None, vec![reset.clone(), snap.clone()]),
            Err("written")
        );
        // Written since the delete.
        let later = SegmentId {
            generation: 5,
            txid: 10,
        };
        assert_eq!(
            ended_shape(later, delete, vec![reset.clone(), snap.clone()]),
            Err("written")
        );
        // The erase not finished.
        let older = segment_key(&Segment {
            id: SegmentId {
                generation: 2,
                txid: 3,
            },
            parent_generation: 2,
        });
        assert_eq!(
            ended_shape(head, delete, vec![older, reset, snap]),
            Err("erase")
        );
        // Restored from data that the history no longer holds.
        assert_eq!(ended_shape(head, delete, vec![]), Err("written"));
    }
}
