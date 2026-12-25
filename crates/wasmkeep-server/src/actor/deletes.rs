//! Deleting one actor on an operator's request
//! ([ADR 0028](../../../../docs/adr/0028-actors-that-end.md), section 3).
//!
//! `wasmkeep actor delete` writes a request under the app's `deletes/`.
//! Every node of the app lists it with the moves. The node that holds the
//! actor (or keeps its record parked, or has its sockets) closes the
//! sockets with 1000 and queues the delete job in the actor's mailbox; if
//! nobody holds it, any node serving the class queues the job, and the
//! ordinary conditional acquire picks one. The job runs no guest code: it
//! acquires and restores, then writes the delete as `delete-self` does,
//! with the request's time and id as a marker in the empty database, so
//! that a request listed again is never carried out twice. The node writes
//! the request's outcome beside it, then deletes it, only once the reset
//! is acknowledged (or, for a request found carried out, once this hold's
//! own upload ends the history). An outcome exists only after one of
//! those: so a request found carried out whose outcome is already written,
//! or whose key is gone, is dropped with no upload, since one above the
//! delete's reset would keep the actor from ever being ended (ADR 0054,
//! amendment 17). For an actor nobody holds, a node looks for that before it
//! takes the actor, and takes nothing then: the node that carried a request
//! out lets the actor go once the key is gone, and the others may still have
//! the request in their copy. The job looks once more under its hold, before
//! it deletes anything: a request that ended meanwhile deletes nothing, and
//! one whose state cannot be read waits for a later pass. A request found
//! carried out and still pending with no outcome is fenced and ended as
//! before. The node that ended a request keeps the actor
//! while its outcome or the key's delete fails, so its next pass ends it
//! again under the same hold, with no upload.

use std::collections::HashSet;
use std::sync::Mutex;

use super::*;
use wasmkeep_cluster::control::{DeleteIntent, DeleteOutcome};

/// Requests acted on at once per node.
const DELETES_PARALLEL: usize = 16;
/// How long the owner waits for an actor's sockets to finish closing.
const SOCKETS_CLOSE_WAIT: Duration = Duration::from_secs(5);
/// How long the pass waits for the job (the events queued before it, an
/// acquire and a restore).
const DELETE_WAIT: Duration = Duration::from_secs(60);
/// What a deleted actor's sockets are closed with: not 1012, which would
/// bring clients straight back to recreate an open class's actor.
const CLOSE_CODE: u16 = 1000;
const CLOSE_REASON: &str = "actor deleted";

/// Request keys being acted on.
pub(super) type Active = Arc<Mutex<HashSet<String>>>;

/// What a delete job did.
#[derive(Debug)]
pub(super) enum Deleted {
    /// The delete is in the bucket (now, or by an earlier run of this
    /// request or a later one).
    Done,
    /// Already ended (its outcome written, or its key gone), whatever
    /// became of it: nothing written by this job.
    Ended,
    /// No such actor: nothing to delete, nothing created.
    NoSuchActor,
    /// The submitted incarnation no longer exists.
    Superseded,
    /// Older than a request may live: nothing deleted by this job.
    Expired,
    /// Another node holds the actor: it acts.
    HeldBy(String),
    /// A socket is open or closing: tried again on a later pass.
    Busy,
    /// Refused or failed (draining or moving, the bucket, the restore):
    /// tried again on a later pass.
    Refused(String),
}

/// Whether the marker an actor's database holds (`<ms> <id>`, or `<ms>`
/// alone) says request `id`, written at `at_ms`, is already carried out:
/// by itself, whatever its time (a key written again has a later one), or by a
/// request after it, in the order of their time, then of their id.
fn carried_out(marker: Option<&str>, at_ms: u64, id: &str) -> bool {
    let Some(marker) = marker else {
        return false;
    };
    let (ms, done_id) = marker.split_once(' ').unwrap_or((marker, ""));
    match ms.parse::<u64>() {
        Ok(ms) => done_id == id || (ms, done_id) > (at_ms, id),
        Err(_) => false,
    }
}

impl ActorState {
    /// The delete job: forget learned owners, check the actor exists,
    /// acquire and restore, then delete it unless this request (or a later
    /// one) already did. `at_ms` is the request's time, the bucket's clock,
    /// and `id` its own id. Sockets are closed (and the job answers
    /// `Busy`) only once the delete is known to be needed.
    pub(super) async fn operator_delete(&mut self, at_ms: u64, id: String, key: String) -> Deleted {
        self.owner_hint = None;
        match self.exists().await {
            Ok(true) => {}
            Ok(false) => return Deleted::NoSuchActor,
            Err(e) => return Deleted::Refused(e),
        }
        match self.ensure_owner().await {
            Ok(()) => {}
            Err(OwnershipError::NotOwner { owner, .. }) => return Deleted::HeldBy(owner),
            Err(OwnershipError::Elsewhere { .. }) => {
                return Deleted::Refused("this node is draining or moving the actor".into());
            }
            Err(
                OwnershipError::Unavailable(e)
                | OwnershipError::Refused(e)
                | OwnershipError::Broken(e),
            ) => return Deleted::Refused(e),
        }
        // Held: only a holder's reset counts, and only an acknowledged one
        // makes the request done.
        if self.cluster.is_some() && self.replica().is_none() {
            return Deleted::Refused("no replication for the actor".into());
        }
        let (marker, stale, _) = match self.delete_marks().await {
            Ok(read) => read,
            Err(e) => return Deleted::Refused(format!("reading the database: {e}")),
        };
        // Looked at again now that this hold keeps every other node off the
        // actor: since this node listed the request, or last looked, another
        // may have ended it, and the actor been created again since. That
        // life carries no mark of a request that found no actor, nor of one
        // whose mark went with the record (ADR 0054), and whoever sent the
        // request was told how it ended.
        let ended = match &self.cluster {
            Some(cluster) => cluster.delete_request_ended(&key).await,
            None => Ok(false),
        };
        if matches!(ended, Ok(true)) {
            // Nothing written, if it was carried out too: an upload here
            // would be a write above the delete's reset, after which the
            // actor is never ended (ADR 0054, section 2).
            return Deleted::Ended;
        }
        if carried_out(marker.as_deref(), at_ms, &id) {
            // Pending with no outcome, or no answer: fenced.
            if let Err(e) = &ended {
                tracing::debug!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), error = %e, "delete request: listing it failed; fenced as pending");
            }
            // What was restored is the state only once this hold's own
            // upload ends the history: until then an earlier holder's
            // upload landing late could still become it (ADR 0007), and
            // the delete read here would be off the chain.
            if self.cluster.is_some() {
                let Some(slot) = self.replica().cloned() else {
                    return Deleted::Refused("no replication for the actor".into());
                };
                let before = slot.lock().await.head();
                if !self.fence().await {
                    return Deleted::Refused("the restored delete is not this hold's yet".into());
                }
                // Keep a hint only at the fence itself. A subsequent
                // write invalidates it at release as for a reset.
                let head = slot.lock().await.head();
                if head.generation > before.generation
                    && before.txid.checked_add(1) == Some(head.txid)
                    && let Ok(label) = self.restore_meta("replaced").await
                    && wasmkeep_cluster::expiry::deleted_at_head(label.as_deref(), before)
                    // A batched flush can include guest writes in the fence itself.
                    && match (self.live.as_mut(), self.db.as_mut()) {
                        (Some(live), _) => matches!(
                            with_db(&mut live.store, move |db| db.only_delete_fence(head.generation)).await,
                            Ok(Ok(true))
                        ),
                        (None, Some(db)) => matches!(db.only_delete_fence(head.generation), Ok(true)),
                        (None, None) => false,
                    }
                {
                    self.note_ended_shape_at(head);
                }
            }
            return Deleted::Done;
        }
        let ttl = wasmkeep_cluster::control::DELETE_TTL_MS;
        let asked = wasmkeep_cluster::control::asked_at_ms(&id, at_ms);
        if !wasmkeep_cluster::control::still_lives(asked, now_ms(), ttl) {
            return Deleted::Expired;
        }
        // Not known to be pending: nothing is deleted on a doubt.
        if let Err(e) = ended {
            return Deleted::Refused(format!("listing the request: {e}"));
        }
        // A replacement after submission makes this pending request stale.
        // Use bucket time for delete labels, as operator restores do.
        let marker = match self.restore_meta(OPERATOR_RESTORE_KEY).await {
            Ok(marker) => marker,
            Err(e) => return Deleted::Refused(e),
        };
        let replaced = match self.restore_meta("replaced").await {
            Ok(replaced) => replaced,
            Err(e) => return Deleted::Refused(e),
        };
        use wasmkeep_cluster::actor_restore::replay;
        // By the time alone: the ids of deletes and of restores have no order.
        let restored_ms = marker
            .as_deref()
            .and_then(|m| m.split(' ').next()?.parse().ok());
        let later_restore = restored_ms.is_some_and(|ms: u64| ms > at_ms);
        let replaced = if !later_restore
            && replaced
                .as_deref()
                .is_some_and(|label| label.starts_with("delete "))
        {
            if let (Some(slot), Some(cluster)) = (self.replica(), &self.cluster) {
                match slot
                    .lock()
                    .await
                    .delete_time(
                        replaced.as_deref().unwrap_or_default(),
                        cluster.history_retention,
                        cluster.restore_delete_retention_bound(),
                    )
                    .await
                {
                    Ok(at) => at.map(|at| format!("delete 0 {at}")),
                    Err(e) => return Deleted::Refused(e.to_string()),
                }
            } else {
                replaced
            }
        } else {
            replaced
        };
        if later_restore || replay(None, replaced.as_deref(), at_ms, &id) == Some("superseded") {
            return Deleted::Superseded;
        }
        if self.sockets.reserved_by(&self.address) > 0 {
            for conn in self.sockets.of(&self.address, None) {
                self.sockets
                    .close(&self.address, conn, CLOSE_CODE, CLOSE_REASON.into());
            }
            return Deleted::Busy;
        }
        self.alarms.clear(self.address.clone());
        match self
            .delete_recorded(stale, Some(format!("{at_ms} {id}")), true)
            .await
        {
            Ok(()) => {
                crate::metrics::deleted("operator");
                Deleted::Done
            }
            Err(e) => {
                crate::metrics::delete_failed("operator");
                Deleted::Refused(format!("recording the delete: {e}"))
            }
        }
    }

    /// The operator delete marker, the alarm index entry and the pending
    /// alarm the actor's database holds, read from the open instance or the
    /// restored database (opened without instantiating the component).
    pub(super) async fn delete_marks(
        &mut self,
    ) -> Result<(Option<String>, Option<Entry>, Option<u64>), String> {
        type Read = (Option<String>, Option<String>, Option<u64>);
        let read = |db: &mut ActorDb| -> Result<Read, String> {
            let marker = db.meta(OPERATOR_DELETE_KEY).map_err(|e| e.to_string())?;
            let indexed = db.meta(ALARM_INDEXED_KEY).map_err(|e| e.to_string())?;
            let alarm = db.alarm().map_err(|e| e.to_string())?;
            Ok((marker, indexed, alarm))
        };
        let (marker, indexed, alarm) = if let Some(live) = self.live.as_mut() {
            with_db(&mut live.store, read)
                .await
                .map_err(|e| format!("{e:#}"))??
        } else {
            // Never opened again under a batched hold that lost it (#812).
            self.refuse_lost_database()?;
            let db = match self.db.take() {
                Some(db) => db,
                None => {
                    let storage = self.storage.clone();
                    let a = self.address.clone();
                    let residency = self.residency.clone();
                    tokio::task::spawn_blocking(move || {
                        storage
                            .open(a.class(), a.name())
                            .map(|db| residency.retain(db))
                            .map_err(|e| format!("{e:#}"))
                    })
                    .await
                    .map_err(|e| e.to_string())??
                }
            };
            // A batched hold's resident database may hold commits not
            // captured yet: work dropped before it runs (a runtime shutting
            // down) closes it without the live-hold check (#757, #812).
            let work = super::host::Unrun::new(db);
            let ran = tokio::task::spawn_blocking(move || {
                let mut db = work.run();
                let out = read(&mut db);
                (db, out)
            })
            .await;
            let (db, out) = match ran {
                Ok(ran) => ran,
                // The connection went with the work: a batched hold that
                // lost it is given up now, not left for a later open.
                Err(e) => {
                    self.refuse_lost_database()?;
                    return Err(e.to_string());
                }
            };
            self.db = Some(db);
            out?
        };
        Ok((
            marker,
            indexed.as_deref().and_then(alarm_index::parse_meta),
            alarm,
        ))
    }
}

/// Starts acting on the delete requests that concern this node, each in
/// its own task, at most [`DELETES_PARALLEL`] at once.
pub(super) fn deletes_pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, active: &Active) {
    for intent in cluster.deletes() {
        let key = intent.key();
        {
            let mut active = active.lock().unwrap_or_else(|p| p.into_inner());
            if active.contains(&key) || active.len() >= DELETES_PARALLEL {
                continue; // under way, or enough at once: a later pass
            }
            active.insert(key.clone());
        }
        let (inner, cluster, active) = (Arc::clone(inner), Arc::clone(cluster), Arc::clone(active));
        tokio::spawn(async move {
            delete_one(&inner, &cluster, &intent).await;
            active
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&key);
        });
    }
}

/// Acts on one delete request, as the actor's owner or, if nobody holds
/// it, as any node serving its class.
async fn delete_one(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, intent: &DeleteIntent) {
    // Listed under this node's own root: its app, so its tenant.
    if intent.tenant != inner.tenant {
        return;
    }
    let Ok(address) = ActorAddress::new(&intent.tenant, &intent.class, &intent.name) else {
        // Not an address: dropped, with no outcome (the command says so).
        cluster.end_delete_request(intent, None).await;
        return;
    };
    // A class this node does not serve (yet): left to the nodes that do.
    if !read(&inner.classes).contains_key(address.class()) {
        return;
    }
    let ours = cluster.holds_here(&address)
        || cluster.is_parked(&address)
        || inner.sockets.has_open(&address);
    if !ours {
        // A draining node takes no actor; another live owner acts itself.
        if cluster.draining() {
            return;
        }
        match cluster.other_owner(&address).await {
            Ok(None) => {}
            Ok(Some(_)) | Err(_) => return,
        }
        // Read after the record: whoever let the actor go had ended the
        // request by then. One listing, for an acquire, a restore and a
        // release that would find the same. If it is pending, or the listing
        // fails, the job looks again.
        if matches!(cluster.delete_request_ended(&intent.key()).await, Ok(true)) {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), request_ms = intent.written_at_ms, "delete request: ended already; the actor is not taken");
            cluster.end_delete_request(intent, None).await;
            return;
        }
        #[cfg(feature = "test-hooks")]
        inner.rebalance.delete_gate().await;
    }
    inner.forget_owner(&address);
    let (at, id, key) = (intent.written_at_ms, intent.id.clone(), intent.key());
    let run = || {
        let (id, key) = (id.clone(), key.clone());
        let job =
            inner
                .mailboxes
                .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                    Box::pin(state.operator_delete(at, id, key))
                });
        async move {
            match tokio::time::timeout(DELETE_WAIT, job).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(e)) => Deleted::Refused(e.to_string()),
                Err(_) => Deleted::Refused("the delete job did not finish in time".into()),
            }
        }
    };
    let mut outcome = run().await;
    if matches!(outcome, Deleted::Busy) {
        // The job closed the sockets: their close events run in the
        // mailbox, then the job once more.
        let started = tokio::time::Instant::now();
        while inner.sockets.reserved_by(&address) > 0 && started.elapsed() < SOCKETS_CLOSE_WAIT {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        outcome = run().await;
    }
    match outcome {
        Deleted::Done => {
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), request_ms = at, "deleted on request");
            // Released once ended: the next event, wherever it lands,
            // restores the empty database. Not ended (the outcome or the
            // key's delete failed): kept, so this node's next pass ends it
            // under the same hold, with no upload, and no other node takes
            // the actor to fence above the reset.
            if cluster
                .end_delete_request(intent, Some(DeleteOutcome::Done))
                .await
            {
                inner.mailboxes.hibernate(&address);
            }
        }
        Deleted::Ended => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), request_ms = at, "delete request: ended already");
            // Its outcome is there (or it is gone): the key deleted, if
            // left behind, and forgotten; kept as for `Done` otherwise.
            if cluster.end_delete_request(intent, None).await {
                inner.mailboxes.hibernate(&address);
            }
        }
        Deleted::NoSuchActor => {
            tracing::info!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), "delete request: no such actor; dropped");
            cluster
                .end_delete_request(intent, Some(DeleteOutcome::Absent))
                .await;
            inner.mailboxes.hibernate(&address);
        }
        Deleted::Expired => {
            cluster
                .end_delete_request(intent, Some(DeleteOutcome::Expired))
                .await;
            inner.mailboxes.hibernate(&address);
        }
        Deleted::Superseded => {
            cluster
                .end_delete_request(intent, Some(DeleteOutcome::Superseded))
                .await;
            inner.mailboxes.hibernate(&address);
        }
        Deleted::HeldBy(owner) => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), %owner, "delete request: another node holds the actor");
            inner.mailboxes.hibernate(&address);
        }
        Deleted::Busy => {}
        Deleted::Refused(why) => {
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), %why, "delete request: tried again later");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::carried_out;

    #[test]
    fn a_marker_covers_its_own_request_and_older_ones_only() {
        assert!(!carried_out(None, 5, "a"));
        assert!(carried_out(Some("5 a"), 5, "a"));
        assert!(carried_out(Some("6 b"), 5, "a"));
        // The same millisecond (a bucket with second precision): in the order of
        // their ids, so that neither runs again after the other.
        assert!(carried_out(Some("5 b"), 5, "a"));
        assert!(!carried_out(Some("5 a"), 5, "b"));
        // Written again since: the same request.
        assert!(carried_out(Some("4 a"), 5, "a"));
        assert!(!carried_out(Some("4 b"), 5, "a"));
        assert!(!carried_out(Some("junk"), 5, "a"));
        assert!(carried_out(Some("6"), 5, "a"));
    }
}
