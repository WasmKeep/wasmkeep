//! Idle expiry ([ADR 0028](../../../../docs/adr/0028-actors-that-end.md),
//! section 4): a class may say how long its actors may stay idle before
//! they are deleted.
//!
//! One node of the app collects: the lowest-id live node that serves and
//! announces `ends`, once every pass period (ten minutes). Per class with a
//! limit it lists `owners/<class>/` once (keys, last-modified times and
//! `ETag`s) and the app's `alarms/` once, and takes as candidates the
//! records last written more than the limit ago whose actor has no alarm
//! entry, oldest first, at most [`MAX_PER_PASS`](wasmkeep_cluster::expiry::MAX_PER_PASS)
//! per pass, [`PARALLEL`](wasmkeep_cluster::expiry::PARALLEL) at a time.
//! Each candidate's job runs in the actor's mailbox and no guest code: an
//! acquisition that takes the record only if it names nobody and is still
//! the version listed (a wake since then rewrote it, so the expiry loses),
//! a restore, a check of the restored database for a pending alarm, then
//! the delete routine of `delete-self`. Once the job holds the actor, an
//! event arriving elsewhere is forwarded here and queued after it: it finds
//! a new, empty actor. An actor resident here, parked here, or with a
//! socket here is never a candidate's job's victim: those are activity.
//!
//! A deleted actor keeps its ownership record (ADR 0028), which names
//! nobody and so looks idle again one limit later. A job that restores a
//! delete's own empty database, nothing written since, deletes nothing
//! (`Kept("deleted")`), and the version the release of that hold writes,
//! or of the hold that deleted, is remembered ([`DeletedRecords`]): later
//! passes skip the record while it is that version.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::*;
use crate::cluster::RECORD_CHANGED;
use wasmkeep_cluster::expiry::{Listed, MAX_PER_PASS, PARALLEL, candidates, deleted_at_head};
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::SegmentId;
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
    /// The expiry job of the hold at `generation` left the actor deleted:
    /// the release of that hold is remembered if it acknowledged nothing
    /// of its own (`head` `None`: the job found the delete already done),
    /// or exactly the snapshot at the reset the job wrote (`head`).
    Expect {
        generation: u64,
        head: Option<SegmentId>,
    },
    /// The version a release of that actor wrote, its database the
    /// delete's: idle expiry skips the record while it is listed so.
    Released(String),
}

/// Ownership records of actors this node's idle expiry deleted or found
/// deleted (#471), by record key: in memory, so after a restart each is
/// found deleted once more, at the cost of an acquisition and a restore.
#[derive(Debug, Default)]
pub(crate) struct DeletedRecords {
    marks: std::sync::Mutex<HashMap<String, Mark>>,
}

impl DeletedRecords {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Mark>> {
        self.marks.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn expect(&self, key: String, generation: u64, head: Option<SegmentId>) {
        let mut marks = self.lock();
        if marks.len() >= DELETED_MAX && !marks.contains_key(&key) {
            marks.clear();
        }
        marks.insert(key, Mark::Expect { generation, head });
    }

    /// Whether `listed` (a listing's `ETag`) is the version a release of
    /// `key` wrote while its actor was deleted.
    pub(crate) fn is_deleted(&self, key: &str, listed: &str) -> bool {
        matches!(
            self.lock().get(key),
            Some(Mark::Released(version)) if crate::cluster::same_version(listed, version)
        )
    }

    /// A release of `hold` landed, `written` the version it wrote. For a
    /// remembered record: the version is kept if the actor is still the
    /// delete's (the hold the job expected, or any later hold of this node
    /// that acknowledged nothing of its own, as a delete's second erase),
    /// and the record forgotten otherwise.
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
            && match mark {
                Mark::Expect { generation, head } => {
                    *generation == hold.generation
                        && match head {
                            None => !wrote,
                            Some(head) => matches!(
                                hold.head.acknowledged,
                                Some(Position::Known { generation, txid, .. })
                                    if generation == head.generation && txid == head.txid
                            ),
                        }
                }
                Mark::Released(_) => !wrote,
            };
        match written {
            Some(version) if still => {
                marks.insert(hold.key.clone(), Mark::Released(version.0.clone()));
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
    /// Not deleted, and why (`alarm`, `socket`, `active`, `deleted`): a
    /// label of `wasmkeep_expiry_kept_total`.
    Kept(&'static str),
    /// Not deleted: refused or failed (the bucket, the restore).
    Refused(String),
}

impl ActorState {
    /// The expiry job: acquire the actor only as the listing showed its
    /// record (`listed`, its `ETag`), restore it, and delete it unless its
    /// database holds an alarm or it has a socket. Runs no guest code.
    pub(super) async fn expire_idle(&mut self, listed: String, idle_origin_ms: u64) -> Expired {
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
            self.alarms.set_if_earlier(self.address.clone(), at);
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
        // Already deleted (by an earlier expiry, `delete-self` or `actor
        // delete`), nothing written since: nothing to delete again.
        let head = match self.replica() {
            Some(slot) => slot.lock().await.head(),
            None => return Expired::Refused("no replication for the actor".into()),
        };
        match self.restore_meta("replaced").await {
            Ok(replaced) if deleted_at_head(replaced.as_deref(), head) => {
                cluster.expired_deleted.expect(key, generation, None);
                return Expired::Kept("deleted");
            }
            Ok(_) => {}
            Err(e) => return Expired::Refused(format!("reading the database: {e}")),
        }
        // The operator delete's marker is carried over, as `delete-self`
        // carries it: a request left behind never deletes a later actor.
        match self.delete_recorded(stale, marker, true).await {
            Ok(()) => {
                crate::metrics::deleted("expired");
                if let Some(slot) = self.replica() {
                    let reset = slot.lock().await.head();
                    cluster.expired_deleted.expect(key, generation, Some(reset));
                }
                Expired::Done
            }
            Err(e) => {
                crate::metrics::delete_failed("expired");
                Expired::Refused(format!("recording the delete: {e}"))
            }
        }
    }
}

/// Every pass period, while this node collects: one pass per class with a
/// limit. Runs until the service is dropped or stops.
pub(super) async fn expiry_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    let every = cluster.expiry_every;
    // `(class, name, ETag)` of records an earlier pass found changed or
    // held: the same version is never tried again, so old records of
    // long-resident actors do not take a pass's whole budget.
    let mut skipped: HashSet<(String, String, String)> = HashSet::new();
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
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
            continue;
        }
        if skipped.len() > SKIPPED_MAX {
            skipped.clear();
        }
        crate::metrics::inc(&crate::metrics::METRICS.expiry_passes);
        pass(&inner, &cluster, &limits, &mut skipped).await;
    }
}

/// One pass: the alarm index once, then each class's records.
async fn pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    limits: &[(String, Duration)],
    skipped: &mut HashSet<(String, String, String)>,
) {
    let alarmed = match cluster.alarmed_actors().await {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!(error = %e, "idle expiry: listing the alarm index failed; the pass is skipped");
            return;
        }
    };
    let mut budget = MAX_PER_PASS;
    for (class, idle) in limits {
        if budget == 0 {
            break;
        }
        if !read(&inner.classes).contains_key(class) {
            continue;
        }
        // Before the listing: a listing slow to come back never makes a
        // record look idler than it was when it was taken.
        let now = now_ms();
        let mut listed = match cluster.list_owner_records(class).await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(%class, error = %e, "idle expiry: listing the ownership records failed");
                continue;
            }
        };
        let idle_ms = u64::try_from(idle.as_millis()).unwrap_or(u64::MAX);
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
        let chosen = candidates(
            listed,
            &with_alarm,
            |l| {
                skipped.contains(&(class.clone(), l.name.clone(), l.version.clone()))
                    || cluster
                        .expired_deleted
                        .is_deleted(&format!("{folder}/{}", l.name), &l.version)
            },
            now,
            idle_ms,
            budget,
        );
        budget -= chosen.len();
        crate::metrics::METRICS
            .expiry_candidates
            .fetch_add(chosen.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let outcomes: Vec<(Listed, Expired)> =
            futures_util::StreamExt::collect(futures_util::StreamExt::buffer_unordered(
                futures_util::stream::iter(chosen.into_iter().map(|l| {
                    let (inner, cluster, class) =
                        (Arc::clone(inner), Arc::clone(cluster), class.clone());
                    async move {
                        let outcome = expire_one(&inner, &cluster, &class, &l).await;
                        (l, outcome)
                    }
                })),
                PARALLEL,
            ))
            .await;
        for (l, outcome) in outcomes {
            let reason = match &outcome {
                Expired::Done => continue,
                Expired::Changed => "changed",
                Expired::Kept(reason) => reason,
                Expired::Refused(_) => "failed",
            };
            crate::metrics::expiry_kept(reason);
            if matches!(
                outcome,
                Expired::Changed | Expired::Kept("active" | "socket")
            ) {
                skipped.insert((class.clone(), l.name, l.version));
            }
        }
    }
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
    let origin = listed.idle_origin_ms();
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.expire_idle(etag, origin))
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
        Expired::Changed | Expired::Kept(_) => {}
    }
    // Released (or never acquired): the next event, wherever it lands,
    // restores the actor. One found in use is left as it is.
    if !matches!(outcome, Expired::Kept("active")) {
        inner.mailboxes.hibernate(&address);
    }
    outcome
}
