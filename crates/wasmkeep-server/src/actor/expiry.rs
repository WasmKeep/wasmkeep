//! Idle expiry ([ADR 0028](../../../../docs/adr/0028-actors-that-end.md),
//! section 4): a class may say how long its actors may stay idle before
//! they are deleted.
//!
//! One node of the app collects: the lowest-id live node that serves and
//! announces `ends`, once every pass period (ten minutes). It lists a part
//! of the app's `alarms/`, at most
//! [`ALARM_PAGES_PER_PASS`](wasmkeep_cluster::expiry::ALARM_PAGES_PER_PASS)
//! pages from where the previous pass stopped, and per class with a limit a
//! window of `owners/<class>/` (keys, last-modified times and `ETag`s): at
//! most [`PAGES_PER_PASS`](wasmkeep_cluster::expiry::PAGES_PER_PASS) pages
//! from the class's cursor, which survives passes and wraps at the
//! class's end (ADR 0054, section 6; #479); a collector's first pass of a
//! class starts at a point drawn among its records, so restarts spread
//! over the class (#599). It takes as candidates the
//! records of the window last written more than the limit ago whose actor
//! has no alarm entry in the part read, and whose record is not the
//! version a job here left after finding an alarm in the actor's database
//! (#633, #634), in key order, at most
//! [`MAX_PER_PASS`](wasmkeep_cluster::expiry::MAX_PER_PASS) per pass,
//! [`PARALLEL`](wasmkeep_cluster::expiry::PARALLEL) at a time, and starts
//! none once the pass period has passed, except a first round if it has
//! visited nobody yet: a pass whose listings alone outlast the period
//! still gets on. A pass cut short lists again,
//! next time, from just after the last candidate it visited
//! ([`next_cursor`](wasmkeep_cluster::expiry::next_cursor)); the classes
//! take turns being first.
//! Each candidate's job runs in the actor's mailbox and no guest code: an
//! acquisition that takes the record only if it names nobody and is still
//! the version listed (a wake since then rewrote it, so the expiry loses),
//! a restore, a check of the restored database for a pending alarm and for
//! the tables of a sharded map (its shards, keeper and directory never
//! expire), then the delete routine of `delete-self`. The first check is
//! what keeps an actor with an alarm: the index is best effort and read
//! only in part, and an alarm set since the listing was set by an event under a hold, which
//! rewrote the record (the acquisition then finds it changed) or still
//! holds it. Once the job holds the actor, an
//! event arriving elsewhere is forwarded here and queued after it: it finds
//! a new, empty actor. An actor resident here, parked here, or with a
//! socket here is never a candidate's job's victim: those are activity.
//!
//! A deleted actor keeps its ownership record (ADR 0028), which names
//! nobody and so looks idle again one limit later. A job that restores a
//! delete's own empty database, nothing written since, and finds its
//! history down to the reset and the snapshot at it, deletes nothing
//! (`Kept("deleted")`); the version the release of that hold writes is
//! remembered ([`DeletedRecords`]), once the gate of `records-removed` is
//! open, and later passes skip the record while it is that version. A history with more left (an erase that failed or
//! was lost, an upload that landed after it) is deleted again: for a class
//! with an idle limit, which the idle sweep leaves out, that visit is the
//! retry.
//!
//! The memory is lost with a restart or a change of collecting node, and
//! deleted records keep their old idle origin, so they sort first. Visits
//! that find an actor deleted therefore have a cap of their own
//! ([`Budget`], 1,000 a pass) and do not consume the 1,000 expiries
//! (#521), and so do visits that keep an actor for an alarm in its
//! database (#702): the pass takes its candidates in rounds, as many as
//! every cap still allows, until a cap is spent or no candidate is left.
//! The memory holds 100,000 records; past that the one noted longest ago
//! is forgotten, one at a time (#702). Each pass
//! also sets the gauge `wasmkeep_expiry_due`, the records past their limit
//! in the windows it listed (#479).

use std::collections::{BTreeSet, HashMap, HashSet};

use super::*;
use crate::cluster::RECORD_CHANGED;
use wasmkeep_cluster::expiry::{
    Budget, Listed, PAGES_PER_PASS, PARALLEL, VISITS_PER_ROUND, deleted_at_head, due, next_cursor,
    surely_idle_ms,
};
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::replication::{Listing, SegmentId};
use wasmkeep_cluster::state_root::Family;

/// How long a pass waits for one job (the events queued before it, an
/// acquire and a restore).
const EXPIRE_WAIT: Duration = Duration::from_secs(60);

/// Records an earlier pass found changed or held, kept at most this many
/// (then forgotten, and listed again).
const SKIPPED_MAX: usize = 100_000;

/// Records remembered as an empty, deleted actor's, at most this many
/// (then forgotten, each found deleted again once).
const DELETED_MAX: usize = 100_000;

/// What [`DeletedRecords`] knows of one ownership record.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Mark {
    /// The expiry job of the hold at `generation` found the actor deleted
    /// and its history compact: the release of that hold is remembered if
    /// it acknowledged nothing of its own.
    Expect { generation: u64 },
    /// The version the release of the hold at `generation` wrote, its
    /// database the delete's: idle expiry skips the record while it is
    /// listed so.
    Released { version: String, generation: u64 },
}

/// Ownership records of actors this node's idle expiry deleted or found
/// deleted (#471), by record key: in memory, so after a restart each is
/// found deleted once more, at the cost of an acquisition and a restore.
/// At [`DELETED_MAX`] the record noted longest ago is forgotten, one at a
/// time (#702): forgetting one only costs its next visit, which judges
/// the actor again.
#[derive(Debug, Default)]
pub(crate) struct DeletedRecords {
    marks: std::sync::Mutex<Memory>,
}

/// The records [`DeletedRecords`] remembers, and the order they were
/// noted in.
#[derive(Debug, Default)]
struct Memory {
    /// By record key: when it was noted (an increasing count), and what.
    by_key: HashMap<String, (u64, Mark)>,
    /// Keys in the order they were noted, each with its count; one whose
    /// key was forgotten or noted again since is stale.
    order: std::collections::VecDeque<(String, u64)>,
    /// The next count.
    next: u64,
}

impl Memory {
    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_key.len()
    }

    fn get(&self, key: &str) -> Option<&Mark> {
        self.by_key.get(key).map(|(_, mark)| mark)
    }

    #[cfg(test)]
    fn contains_key(&self, key: &str) -> bool {
        self.by_key.contains_key(key)
    }

    fn remove(&mut self, key: &str) {
        self.by_key.remove(key);
    }

    /// Notes `key` as `mark`, now: at the cap, the record noted longest
    /// ago goes first.
    fn note(&mut self, key: String, mark: Mark) {
        if !self.by_key.contains_key(&key) {
            while self.by_key.len() >= DELETED_MAX {
                let Some((old, at)) = self.order.pop_front() else {
                    break;
                };
                if self.by_key.get(&old).is_some_and(|(noted, _)| *noted == at) {
                    self.by_key.remove(&old);
                }
            }
        }
        let at = self.next;
        self.next = self.next.wrapping_add(1);
        self.order.push_back((key.clone(), at));
        self.by_key.insert(key, (at, mark));
        // Stale order entries are dropped once they outnumber the records.
        if self.order.len() > DELETED_MAX.saturating_mul(2) {
            let by_key = &self.by_key;
            self.order
                .retain(|(k, at)| by_key.get(k).is_some_and(|(noted, _)| noted == at));
        }
    }

    /// Replaces the mark of a remembered `key`, keeping when it was noted.
    fn replace(&mut self, key: &str, mark: Mark) {
        if let Some(entry) = self.by_key.get_mut(key) {
            entry.1 = mark;
        }
    }
}

impl DeletedRecords {
    fn lock(&self) -> std::sync::MutexGuard<'_, Memory> {
        self.marks.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn expect(&self, key: String, generation: u64) {
        self.lock().note(key, Mark::Expect { generation });
    }

    /// Whether `key` is remembered (tests).
    #[cfg(test)]
    fn knows(&self, key: &str) -> bool {
        self.lock().contains_key(key)
    }

    /// Whether `listed` (a listing's `ETag`) is the version a release of
    /// `key` wrote while its actor was deleted.
    pub(crate) fn is_deleted(&self, key: &str, listed: &str) -> bool {
        matches!(
            self.lock().get(key),
            Some(Mark::Released { version, .. }) if crate::cluster::same_version(listed, version)
        )
    }

    /// A release of `hold` landed, `written` the version it wrote. For a
    /// remembered record: the version is kept if the actor is surely still
    /// the delete's, and the record forgotten otherwise. Surely: the hold
    /// acknowledged nothing of its own and keeps no tail, and it is the
    /// hold the job expected, or the very next acquisition after the
    /// remembered release (generation one more: nobody held the actor in
    /// between, so nothing was written since), as a delete's second erase
    /// is. A hold of a later generation may follow writes by another node,
    /// or by this one with a release whose answer was lost.
    pub(crate) fn released(&self, hold: &Hold, written: Option<&wasmkeep_cluster::lease::Version>) {
        let mut marks = self.lock();
        let Some(mark) = marks.get(&hold.key) else {
            return;
        };
        let wrote = super::compaction::wrote(hold);
        // A release that keeps a tail (ADR 0046) points at acknowledged
        // writes the bucket may lack: the actor may have state again.
        let tail = !matches!(hold.head.peers.released_tail(hold.generation), Ok(None));
        let still = !tail
            && !wrote
            && match mark {
                Mark::Expect { generation } => *generation == hold.generation,
                Mark::Released { generation, .. } => {
                    generation.checked_add(1) == Some(hold.generation)
                }
            };
        match written {
            Some(version) if still => {
                marks.replace(
                    &hold.key,
                    Mark::Released {
                        version: version.0.clone(),
                        generation: hold.generation,
                    },
                );
            }
            _ => {
                marks.remove(&hold.key);
            }
        }
    }
}

/// What an expiry job did.
#[derive(Debug)]
pub(super) enum Expired {
    /// Deleted: the reset is in the bucket.
    Done,
    /// Not deleted: the record changed since the listing (a wake), or
    /// names a holder.
    Changed,
    /// Not deleted, and why (`alarm`, `socket`, `active`, `limit`, `deleted`): a label of
    /// `wasmkeep_expiry_kept_total`.
    Kept(&'static str),
    /// Not deleted: a part of something larger (`part_of`), and of what: a
    /// label of the same.
    Part(&'static str),
    /// Not deleted: refused or failed (the bucket, the restore).
    Refused(String),
    /// Found deleted and old enough, and removed inline (ADR 0054,
    /// section 5): its record, its last history and its entries are gone,
    /// or its mark is left for a finisher.
    Removed,
}

impl ActorState {
    /// The expiry job: acquire the actor only as the listing showed its
    /// record (`listed`, its `ETag`), restore it, and delete it unless its
    /// database holds an alarm or it has a socket. Runs no guest code.
    /// `due`: whether the limit in force now says so; asked last, under the hold.
    pub(super) async fn expire_idle(
        &mut self,
        listed: String,
        idle_origin_ms: u64,
        modified_ms: u64,
        arms: bool,
        due: impl Fn() -> bool,
    ) -> Expired {
        let Some(cluster) = self.cluster.clone() else {
            return Expired::Refused("not in a cluster".into());
        };
        // Held or running here: in use, whatever the listing said. Never
        // taken as a hold for the expiry: only its own acquisition counts.
        if self.held.is_some() || self.live.is_some() {
            return Expired::Kept("active");
        }
        if cluster.is_parked(&self.address) || self.sockets.reserved_by(&self.address) > 0 {
            return Expired::Kept("socket");
        }
        self.owner_hint = None;
        match self
            .ensure_owner_with(Some((&listed, idle_origin_ms)), false)
            .await
        {
            Ok(()) => {}
            Err(OwnershipError::Refused(why)) if why == RECORD_CHANGED => {
                return Expired::Changed;
            }
            Err(OwnershipError::NotOwner { .. }) => return Expired::Changed,
            Err(
                OwnershipError::Unavailable(e)
                | OwnershipError::Refused(e)
                | OwnershipError::Broken(e),
            ) => return Expired::Refused(e),
            Err(OwnershipError::Elsewhere { .. }) => {
                return Expired::Refused("this node is draining or moving the actor".into());
            }
        }
        if self.replica().is_none() {
            return Expired::Refused("no replication for the actor".into());
        }
        let (marker, stale, alarm) = match self.delete_marks().await {
            Ok(read) => read,
            Err(e) => return Expired::Refused(format!("reading the database: {e}")),
        };
        // An alarm is activity to come: the alarm listing missed it (an
        // entry not written, or written since), the database did not. This
        // node holds the actor now, and no other node's timer may have the
        // alarm: arm it here, or nothing would deliver it.
        if let Some(at) = alarm {
            // Not on a node whose timer fires nothing (`--no-alarms`): its
            // registration would never end (#634).
            if arms {
                self.alarms.set_if_earlier(self.address.clone(), at);
            }
            // Later passes skip the record while it is the version this
            // hold's release writes (#633): any later hold (a wake
            // elsewhere, which may clear the alarm) changes it.
            if let Some(generation) = self.hold_generation() {
                cluster
                    .expired_alarmed
                    .expect(cluster.owner_key(&self.address).into(), generation);
            }
            return Expired::Kept("alarm");
        }
        // A socket opened while the job acquired (its upgrade waits behind
        // the job in the mailbox, but a reservation shows it).
        if self.sockets.reserved_by(&self.address) > 0 {
            return Expired::Kept("socket");
        }
        let key = cluster.owner_key(&self.address);
        let Some(generation) = self.hold_generation() else {
            return Expired::Refused("the actor is not held".into());
        };
        // A part of something larger, idle or not, is counted on by actors that
        // are in use (`part_of`). Not known counts as one: nothing brings back
        // what is deleted here. Either way later passes skip the record until
        // it changes.
        let part = match self.db.as_mut() {
            Some(db) => super::part_of::what(db).map_err(|e| e.to_string()),
            None => Err("its database is not open".into()),
        };
        match part {
            Ok(None) => {}
            Ok(Some(of)) => {
                tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), of, "idle expiry: kept, a part of something larger: the idle limit of its class does not apply to it");
                cluster.expired_alarmed.expect(key.into(), generation);
                return Expired::Part(of);
            }
            Err(why) => {
                cluster.expired_alarmed.expect(key.into(), generation);
                return Expired::Refused(format!("reading the database: {why}"));
            }
        }
        // Already deleted (by an earlier expiry, `delete-self` or `actor
        // delete`), nothing written since, and nothing left below the reset
        // in the bucket: nothing to delete again. Anything left (an erase
        // that failed or was lost, a late landing) is deleted again below.
        let head = match self.replica() {
            Some(slot) => slot.lock().await.head(),
            None => return Expired::Refused("no replication for the actor".into()),
        };
        let replaced = match self.restore_meta("replaced").await {
            Ok(replaced) => replaced,
            Err(e) => return Expired::Refused(format!("reading the database: {e}")),
        };
        if deleted_at_head(replaced.as_deref(), head) {
            match compact_at(&cluster, &self.address, head).await {
                Ok(true) => {
                    // ADR 0054, section 5: a deleted actor whose record
                    // is older than `ended_record_age` is removed here,
                    // under this hold, instead of released.
                    let gate = cluster.records_removed_gate(false).await;
                    if gate && let Ok(Ok(history)) = self.judge_ended(&cluster, modified_ms).await {
                        return match self.remove_under_hold(&cluster, history, "expiry").await {
                            super::removal::Removal::Removed => Expired::Removed,
                            super::removal::Removal::Changed => Expired::Changed,
                            super::removal::Removal::Refused(why) => Expired::Refused(why),
                            super::removal::Removal::Kept(why) => Expired::Kept(why),
                            super::removal::Removal::NotEnded(_) => Expired::Kept("deleted"),
                        };
                    }
                    // Kept (young, or not removable now), the gate open:
                    // the release of this hold, a restore of the delete's
                    // own database that writes nothing, writes the actor's
                    // entry at this generation (ADR 0054, amendment 24).
                    // Whatever became of the delete's own entry (#718),
                    // the removal pass finds the actor by this one; later
                    // visits skip the version this release writes.
                    // The gate closed (a rolling upgrade): its version is
                    // not remembered, so a visit once the gate opens
                    // notes its shape or removes it (#724). Until then,
                    // each visit restores it again, within the visits'
                    // own cap ([`Budget`]).
                    if gate {
                        self.note_ended_shape_at(head);
                        tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), generation, "idle expiry: a deleted actor kept, not removed now (its record young); the release of its hold writes its ended entry");
                        cluster.expired_deleted.expect(key.into(), generation);
                    }
                    return Expired::Kept("deleted");
                }
                Ok(false) => {}
                Err(e) => return Expired::Refused(format!("listing the history: {e}")),
            }
        }
        // The pass may have waited for the bucket, and this job for the actor: a
        // deploy may have changed the limit since.
        if !due() {
            return Expired::Kept("limit");
        }
        // The operator delete's marker is carried over, as `delete-self`
        // carries it: a request left behind never deletes a later actor.
        match self.delete_recorded(stale, marker, true).await {
            Ok(()) => {
                crate::metrics::deleted("expired");
                Expired::Done
            }
            Err(e) => {
                crate::metrics::delete_failed("expired");
                Expired::Refused(format!("recording the delete: {e}"))
            }
        }
    }
}

/// Whether `address`'s history in the bucket is only what a delete leaves:
/// the reset at `head` and the snapshot at it, nothing else.
async fn compact_at(
    cluster: &Cluster,
    address: &ActorAddress,
    head: SegmentId,
) -> Result<bool, String> {
    let prefix = format!("{}/", cluster.history_key(address));
    let listed = crate::replica::list_listed(&cluster.store, &prefix, Some(cluster.lease_attempt))
        .await
        .map_err(|e| e.to_string())?;
    let listing = Listing::from_keys(listed.iter().map(|(key, _)| key.as_str()));
    Ok(
        listed.len() == listing.segments.len() + listing.snapshots.len()
            && listing.segments.iter().all(|s| s.id == head)
            && listing.snapshots.iter().all(|s| *s == head),
    )
}

/// Every pass period, while this node collects: one pass per class with a
/// limit. Runs until the service is dropped or stops.
pub(super) async fn expiry_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    let every = cluster.expiry_every;
    // `(class, name, ETag)` of records an earlier pass found changed or
    // held: the same version is never tried again, so old records of
    // long-resident actors do not take a pass's whole budget.
    let mut skipped: HashSet<(String, String, String)> = HashSet::new();
    // Each class's cursor: where its next pass lists from (#479).
    let mut cursors: HashMap<String, Option<String>> = HashMap::new();
    // Where the next pass reads the alarm index from (#479, #473).
    let mut alarms_from: Option<String> = None;
    let mut turn = 0_usize;
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        // Refusals are local to each node, even where no class expires
        // or another node collects the app's idle actors.
        cluster.pending.sweep_cooldowns();
        let limits: Vec<(String, Duration)> = inner
            .expiry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(c, d)| (c.clone(), *d))
            .collect();
        if limits.is_empty()
            || cluster.app_refusal().is_some()
            || inner
                .deploy_behind
                .load(std::sync::atomic::Ordering::Acquire)
            || !cluster.collects_expiry()
        {
            // No pass here: no backlog of this node's to show.
            crate::metrics::METRICS
                .expiry_due
                .store(0, std::sync::atomic::Ordering::Relaxed);
            continue;
        }
        if skipped.len() > SKIPPED_MAX {
            skipped.clear();
        }
        crate::metrics::inc(&crate::metrics::METRICS.expiry_passes);
        let alarms = &mut alarms_from;
        pass(
            &inner,
            &cluster,
            &limits,
            &mut skipped,
            &mut cursors,
            alarms,
            turn,
        )
        .await;
        turn = turn.wrapping_add(1);
    }
}

/// One pass: a part of the alarm index from `alarms_from` (at most
/// `expiry_alarm_pages` pages, #479, #473), then a window of each class's
/// records from that class's cursor (`cursors`, kept between passes), the
/// classes taken in turn from the `turn`th, so a class listed first does
/// not spend the budget of the others pass after pass.
///
/// Past its period a pass lists no other class and starts no other round,
/// but it lists one class and visits one round of what it found due
/// first: stopping before that, a pass whose listings outlast the period
/// would leave its cursor in place, and every later one would do the same.
/// Passes never overlap: the loop waits a period after each one ends. One
/// that outlasted its period is logged.
async fn pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    limits: &[(String, Duration)],
    skipped: &mut HashSet<(String, String, String)>,
    cursors: &mut HashMap<String, Option<String>>,
    alarms_from: &mut Option<String>,
    turn: usize,
) {
    let started = tokio::time::Instant::now();
    // Only spares jobs: an actor whose entry is in a part not read this
    // pass is kept by its job, which finds the alarm in its database.
    let alarmed = match cluster
        .alarmed_actors(alarms_from.as_deref(), cluster.expiry_alarm_pages)
        .await
    {
        Ok((alarmed, to)) => {
            *alarms_from = to;
            alarmed
        }
        Err(e) => {
            tracing::warn!(error = %e, "idle expiry: listing the alarm index failed; the pass is skipped");
            // The next pass reads from the start: a part that fails each
            // time does not stop every pass after it.
            *alarms_from = None;
            return;
        }
    };
    let mut budget: Budget = cluster.expiry_budget;
    // Records past their limit in the windows this pass listed (#479); a
    // class not reached (the budget spent first) is not listed, so not
    // counted.
    let mut due_seen = 0_u64;
    // Whether this pass listed a class, and whether it visited anyone.
    let (mut listed_one, mut visited_one) = (false, false);
    let first = turn % limits.len().max(1);
    for (class, idle) in limits[first..].iter().chain(&limits[..first]) {
        if budget.round() == 0 || (listed_one && started.elapsed() >= cluster.expiry_every) {
            break;
        }
        if !read(&inner.classes).contains_key(class) {
            continue;
        }
        listed_one = true;
        // A class this collector has not listed yet starts at a point
        // drawn among its records, not at its first (#599): restarts and
        // changes of collector spread over the class. A walk that failed
        // lists from the first record this time and leaves the class
        // fresh, so the next pass draws again (#702).
        let (from, drawn) = match cursors.get(class) {
            Some(cursor) => (cursor.clone(), true),
            None => match fresh_cursor(cluster, class).await {
                Ok(start) => (start, true),
                Err(e) => {
                    tracing::debug!(%class, error = %e, "idle expiry: drawing where the class starts failed; drawn again next pass");
                    (None, false)
                }
            },
        };
        // Before the listing: a listing slow to come back never makes a
        // record look idler than it was when it was taken.
        let now = now_ms();
        let window = cluster
            .list_owner_window(class, from.as_deref(), PAGES_PER_PASS)
            .await;
        let (mut listed, listed_to) = match window {
            Ok(w) => w,
            Err(e) => {
                tracing::warn!(%class, error = %e, "idle expiry: listing the ownership records failed");
                continue;
            }
        };
        let idle_ms = surely_idle(cluster, *idle);
        // ADR 0035: a record this node refused was rewritten by its refused
        // cycles; its carried `idle-since` is its idle origin.
        for l in &mut listed {
            if now.saturating_sub(l.modified_ms) > idle_ms {
                continue;
            }
            let Some(name) = wasmkeep_storage::decode_segment(&l.name) else {
                continue;
            };
            if let Ok(address) = ActorAddress::new(&inner.tenant, class, &name) {
                l.idle_since_ms = cluster.carried_idle_since(&address).await;
            }
        }
        let with_alarm: BTreeSet<String> = alarmed
            .iter()
            .filter(|(c, _)| c == class)
            .map(|(_, n)| n.clone())
            .collect();
        let folder = cluster.state_root().key(Family::Owners, class);
        // ADR 0054, section 3: an actor with an entry in the ended index
        // is not taken (any entry counts: a listing shows no record's
        // generation); the removal pass judges it. Listed only once the
        // gate is open: no entry is written before.
        let ended = if cluster.records_removed_gate(false).await {
            match cluster
                .ended_in_window(class, from.as_deref(), listed_to.as_deref())
                .await
            {
                Ok(ended) => ended,
                Err(e) => {
                    tracing::warn!(%class, error = %e, "idle expiry: listing the ended index failed");
                    continue;
                }
            }
        } else {
            HashSet::new()
        };
        // Every record due in the window, in the listing's order: the
        // gauge's count, then visited in rounds while the budget and the
        // pass period last.
        let due = due(
            listed,
            &with_alarm,
            |l| {
                ended.contains(&l.name)
                    || skipped.contains(&(class.clone(), l.name.clone(), l.version.clone()))
                    || cluster
                        .expired_deleted
                        .is_deleted(&format!("{folder}/{}", l.name), &l.version)
                    || cluster
                        .expired_alarmed
                        .is_deleted(&format!("{folder}/{}", l.name), &l.version)
            },
            now,
            idle_ms,
        );
        due_seen = due_seen.saturating_add(due.len() as u64);
        let mut due = due.into_iter().peekable();
        let mut visited: Option<String> = None;
        loop {
            if visited_one && started.elapsed() >= cluster.expiry_every {
                break;
            }
            let take = budget.round().min(VISITS_PER_ROUND);
            let chosen: Vec<Listed> = due.by_ref().take(take).collect();
            let Some(last) = chosen.last() else {
                break;
            };
            visited = Some(last.name.clone());
            visited_one = true;
            crate::metrics::METRICS
                .expiry_candidates
                .fetch_add(chosen.len() as u64, std::sync::atomic::Ordering::Relaxed);
            let visits = chosen.len();
            let (found_deleted, kept_alarm) = visit(inner, cluster, class, chosen, skipped).await;
            budget.spend(
                found_deleted,
                kept_alarm,
                visits - found_deleted - kept_alarm,
            );
        }
        let cut = due.peek().is_some();
        if drawn {
            cursors.insert(class.clone(), next_cursor(from, listed_to, visited, cut));
        }
    }
    crate::metrics::METRICS
        .expiry_due
        .store(due_seen, std::sync::atomic::Ordering::Relaxed);
    let took = started.elapsed();
    if took >= cluster.expiry_every {
        tracing::warn!(
            took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
            period_ms = u64::try_from(cluster.expiry_every.as_millis()).unwrap_or(u64::MAX),
            due = due_seen,
            "idle expiry: a pass took longer than its period; idle actors it did not reach wait for a later pass"
        );
    }
}

/// [`surely_idle_ms`] of a class's limit, for this node's clock.
fn surely_idle(cluster: &Cluster, limit: Duration) -> u64 {
    let limit = u64::try_from(limit.as_millis()).unwrap_or(u64::MAX);
    surely_idle_ms(limit, cluster.lease_config.max_skew_ms())
}

/// Where this collector's first pass of `class` lists from (#599): a point
/// drawn among the class's records
/// ([`fresh_start`](wasmkeep_cluster::expiry::fresh_start), at most 48
/// listings of one key), or `None` (its first record) if the class is
/// empty; `Err` if a listing failed.
async fn fresh_cursor(cluster: &Cluster, class: &str) -> Result<Option<String>, String> {
    use std::hash::{BuildHasher as _, Hasher as _};
    let mut state = {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write(class.as_bytes());
        h.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos()),
        );
        h.finish() | 1
    };
    let draw = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    wasmkeep_cluster::expiry::fresh_start(
        |after: String| async move { cluster.first_owner_after(class, &after).await },
        draw,
    )
    .await
}

/// One round of a pass: `chosen`'s expiries, [`PARALLEL`] at a time, each
/// outcome counted. How many found the actor already deleted
/// (`Kept("deleted")`, or removed it), and how many kept it for what its
/// database holds (`Kept("alarm")`, [`Expired::Part`]): each kind spends a
/// cap of its own (#521, #702).
async fn visit(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    class: &str,
    chosen: Vec<Listed>,
    skipped: &mut HashSet<(String, String, String)>,
) -> (usize, usize) {
    let outcomes: Vec<(Listed, Expired)> =
        futures_util::StreamExt::collect(futures_util::StreamExt::buffer_unordered(
            futures_util::stream::iter(chosen.into_iter().map(|l| {
                let (inner, cluster, class) =
                    (Arc::clone(inner), Arc::clone(cluster), class.to_owned());
                async move {
                    let outcome = expire_one(&inner, &cluster, &class, &l).await;
                    (l, outcome)
                }
            })),
            PARALLEL,
        ))
        .await;
    let (mut found_deleted, mut kept_alarm) = (0, 0);
    for (l, outcome) in outcomes {
        let reason = match &outcome {
            Expired::Done => continue,
            // Spends the cap of visits to deleted actors.
            Expired::Removed => {
                found_deleted += 1;
                continue;
            }
            Expired::Changed => "changed",
            Expired::Kept(reason) | Expired::Part(reason) => reason,
            Expired::Refused(_) => "failed",
        };
        crate::metrics::expiry_kept(reason);
        if matches!(outcome, Expired::Kept("deleted")) {
            found_deleted += 1;
        }
        if matches!(outcome, Expired::Kept("alarm") | Expired::Part(_)) {
            kept_alarm += 1;
        }
        if matches!(
            outcome,
            Expired::Changed | Expired::Kept("active" | "socket")
        ) {
            skipped.insert((class.to_owned(), l.name, l.version));
        }
    }
    (found_deleted, kept_alarm)
}

/// One candidate: its job in the actor's mailbox, unless the actor is in
/// use here.
async fn expire_one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    class: &str,
    listed: &Listed,
) -> Expired {
    // A name shortened with a hash cannot be told back: never expired.
    let Some(name) = wasmkeep_storage::decode_segment(&listed.name) else {
        return Expired::Kept("active");
    };
    let Ok(address) = ActorAddress::new(&inner.tenant, class, &name) else {
        return Expired::Refused("not an actor address".into());
    };
    if inner.mailboxes.contains(&address)
        || cluster.holds_here(&address)
        || cluster.is_parked(&address)
        || inner.sockets.has_open(&address)
    {
        return Expired::Kept("active");
    }
    let etag = listed.version.clone();
    let arms = !inner.no_alarms;
    let origin = listed.idle_origin_ms();
    let modified = listed.modified_ms;
    let due = {
        let (inner, cluster) = (Arc::downgrade(inner), Arc::clone(cluster));
        let class = class.to_owned();
        move || {
            let limit = inner.upgrade().and_then(|inner| {
                let limits = inner.expiry.read();
                let limits = limits.unwrap_or_else(std::sync::PoisonError::into_inner);
                limits.get(&class).copied()
            });
            limit
                .is_some_and(|limit| now_ms().saturating_sub(origin) > surely_idle(&cluster, limit))
        }
    };
    // Not woken for nothing.
    if !due() {
        return Expired::Kept("limit");
    }
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.expire_idle(etag, origin, modified, arms, due))
            });
    let outcome = match tokio::time::timeout(EXPIRE_WAIT, job).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(e)) => Expired::Refused(e.to_string()),
        Err(_) => Expired::Refused("the expiry did not finish in time".into()),
    };
    match &outcome {
        Expired::Done => {
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "deleted after being idle");
        }
        Expired::Refused(why) => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), %why, "idle expiry: not deleted");
        }
        Expired::Changed | Expired::Kept(_) | Expired::Part(_) | Expired::Removed => {}
    }
    // Released (or never acquired): the next event, wherever it lands,
    // restores the actor. One found in use is left as it is.
    if !matches!(outcome, Expired::Kept("active")) {
        inner.mailboxes.hibernate(&address);
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::{DELETED_MAX, DeletedRecords};

    /// #702, item 7: at the cap, one record is forgotten (the oldest
    /// noted), not every one. Before, the whole memory was cleared, so
    /// every record remembered (an alarmed actor's, a deleted one's) was
    /// visited again, spending a pass's budget.
    #[test]
    fn at_the_cap_one_record_is_forgotten_not_all() {
        let records = DeletedRecords::default();
        for i in 0..=DELETED_MAX {
            records.expect(format!("k{i}"), 1);
        }
        assert_eq!(records.lock().len(), DELETED_MAX);
        assert!(!records.knows("k0"), "the oldest was kept");
        assert!(
            records.knows("k1"),
            "a record other than the oldest was forgotten"
        );
        assert!(records.knows(&format!("k{DELETED_MAX}")));
        // Noted again, a record does not grow the memory.
        for _ in 0..10 {
            records.expect(format!("k{DELETED_MAX}"), 2);
        }
        assert_eq!(records.lock().len(), DELETED_MAX);
        assert!(records.knows("k1"));
        // A new record evicts the oldest still noted (`k1`), past the
        // stale order entries the record noted again left.
        records.expect("new".to_owned(), 1);
        assert!(!records.knows("k1"));
        assert!(records.knows("k2"));
        assert!(records.knows(&format!("k{DELETED_MAX}")));
        assert!(records.knows("new"));
        assert_eq!(records.lock().len(), DELETED_MAX);
        // Noted again and again, the order stays bounded.
        for _ in 0..DELETED_MAX {
            records.expect("new".to_owned(), 3);
        }
        assert!(records.lock().order.len() <= DELETED_MAX * 2);
        assert!(records.knows("k2"));
    }
}
