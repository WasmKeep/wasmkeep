//! Live single-actor replacement: a new owner-fenced write, never a history edit.
use super::*;
use wasmkeep_cluster::{
    actor_restore::{Hold, LIVE, Moment, Origin, Request as RestoreRequest, replay},
    control::RestoreIntent,
    lease::Version,
    replication::SegmentId,
    restore_state::State as RestoreState,
};
use wasmkeep_storage::wal::{Changes, Restorer};

use crate::cluster::HoldNow;

use crate::scratch::Scratch;

impl ActorState {
    /// Read host metadata without invoking guest code. Also used before deletes
    /// close the old database, so every reset carries the last restore marker.
    pub(super) async fn restore_meta(
        &mut self,
        key: &'static str,
    ) -> Result<Option<String>, String> {
        self.read_database(move |db| db.meta(key).map_err(|e| e.to_string()))
            .await
    }
    /// What `read` finds in the actor's database, wherever that is open.
    pub(super) async fn read_database<T: Send + 'static>(
        &mut self,
        read: impl FnOnce(&mut ActorDb) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        if let Some(live) = self.live.as_mut() {
            return with_db(&mut live.store, read)
                .await
                .map_err(|e| e.to_string())?;
        }
        if let Some(db) = self.db.as_mut() {
            return read(db);
        }
        // Not even a passing connection under a batched hold that lost
        // its own (#812).
        self.refuse_lost_database()?;
        let storage = self.storage.clone();
        let address = self.address.clone();
        tokio::task::spawn_blocking(move || {
            let db = storage.open(address.class(), address.name());
            read(&mut db.map_err(|e| e.to_string())?)
        })
        .await
        .map_err(|e| e.to_string())?
    }
    /// How a restore ends, or waits, if the hold that it was asked for under is gone,
    /// or the actor was in a change of its map since; `None`: it goes on. Asked in the
    /// actor's own queue, where none of its events runs until the job is over.
    async fn hold_ends(&mut self, cluster: &Cluster, hold: Option<&Hold>) -> Option<Restored> {
        let hold = hold?;
        if let Some(ended) = deploy_ends(cluster.hold_stands(hold.seq).await) {
            return Some(ended);
        }
        let asked = hold.part.as_ref()?;
        let now = self.read_database(|db| crate::map_state::of(db).map_err(|e| e.to_string()));
        match now.await {
            Ok(now) if now == *asked => None,
            Ok(_) => Some(Restored::End("refused", MAP_CHANGED.into())),
            Err(_) => Some(Restored::Retry),
        }
    }
    async fn retire_restore_alarms(
        &mut self,
        cluster: &Cluster,
        generation: u64,
    ) -> Result<(), String> {
        let debt = self
            .restore_meta("restore_stale_alarms")
            .await?
            .unwrap_or_default();
        for entry in debt.lines().filter_map(alarm_index::parse_meta) {
            if !self.fence().await
                || !self
                    .replica()
                    .ok_or("no replica")?
                    .lock()
                    .await
                    .collector()
                    .lease_valid()
                || !alarm_index::may_delete(&entry, generation)
            {
                return Err("restore cleanup lost its fence".into());
            }
            cluster
                .delete_alarm_entry(&self.address, &entry, self.hold_epoch())
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

/// The marker of a restore: `operator_restore` in the database it leaves.
fn mark_of(intent: &RestoreIntent) -> String {
    format!("{} {}", intent.written_at_ms, intent.id)
}

enum Restored {
    /// How the request ends, still to be written: [`ActorState::operator_restore`]
    /// does, before the actor can go to another node.
    End(&'static str, String),
    /// The request has ended, as its state says: by this job, or before it.
    Ended,
    /// Its key is gone, and its state does not say how it ended.
    Gone,
    Retry,
    Busy(Box<Prepared>),
}

// Retain the validated image and exact precondition across socket draining.
// Close callbacks may write, which must conflict with a conditional restore.
struct Prepared {
    // The app that it was asked for.
    app: Option<String>,
    hold: Option<Hold>,
    // For a restore to a moment: that moment, and the head that nothing of before it
    // may follow. The one that was looked at, then this hold's fence.
    moment: Option<Moment>,
    source: Source,
    // Closed before its directory goes. Together: whoever has the one has the
    // other, also a thread that outlives the job.
    built: Option<(ActorDb, Scratch)>,
}

/// Where the staged database is of, by its request.
struct Source {
    /// The live history, not an archive.
    live: bool,
    origin: Option<Origin>,
    /// The hold, by its generation, that found it of its own history: what that one writes
    /// goes on from there. Another one looks again.
    of: Option<u64>,
}

/// What this node keeps of a request across its rounds, until it goes.
#[derive(Debug, Default)]
struct Kept {
    /// The head that a conditional restore was compared with; `None` for any
    /// other restore, and before the comparison.
    head: std::sync::Mutex<Option<SegmentId>>,
    /// How the request ends, decided and not in the bucket yet: later rounds
    /// only write it. Judged anew, it would close the actor's sockets again.
    decided: std::sync::Mutex<Option<(&'static str, String)>>,
}

struct Admission {
    kept: Arc<Kept>,
    inner: Arc<ServiceInner>,
    address: ActorAddress,
    closed: std::sync::atomic::AtomicBool,
}
impl Admission {
    fn kept(&self) -> std::sync::MutexGuard<'_, Option<SegmentId>> {
        self.kept.head.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn decided(&self) -> std::sync::MutexGuard<'_, Option<(&'static str, String)>> {
        self.kept.decided.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn close(&self) {
        if !self.closed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            *self
                .inner
                .restoring
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .entry(self.address.clone())
                .or_default() += 1;
        }
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            let mut active = self
                .inner
                .restoring
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(count) = active.get_mut(&self.address) {
                *count -= 1;
                if *count == 0 {
                    active.remove(&self.address);
                }
            }
        }
    }
}

/// A restore that could not read when the delete it replays came: a
/// bucket that failed or stalled is retried; evidence that is missing or
/// cannot be read (the history kept too short) refuses it.
fn delete_order_unread(e: ReplicaError) -> Restored {
    match e {
        ReplicaError::Bucket(_) => Restored::Retry,
        e => Restored::End("refused", e.to_string()),
    }
}

/// The LTX file in `object`, the staged object of `intent`: opened as that one,
/// in an app whose state is encrypted (ADR 0051), so that one copied from
/// another request, or another actor's, is refused. `limit` is the longest file.
///
/// Refused for good only for what the object is. While this node cannot tell, or
/// may not serve the app or read its keys, nothing is applied and the request
/// stays, for this node or another to carry out, until it expires.
async fn open_staged(
    cluster: &Cluster,
    intent: &RestoreIntent,
    object: Vec<u8>,
    limit: u64,
) -> Result<bytes::Bytes, Restored> {
    let root = cluster.state_root();
    let request = intent.key();
    let folder = format!(
        "{}/",
        root.base(wasmkeep_cluster::state_root::Family::Restores)
    );
    let Some(request) = request.strip_prefix(&folder) else {
        return Err(Restored::End("refused", "a request of another app".into()));
    };
    let name = || crate::sealed::ObjectName::staged(root, &format!("{request}.ltx"));
    let path = cluster.location(&format!("{}.ltx", intent.key()));
    let epoch = cluster.lease_epoch();
    let sealing = cluster.sealing();
    let opened = sealing.open_staged(epoch, name, &path, object.into(), limit);
    opened.await.map_err(|not| {
        let refused = |why| Restored::End("refused", why);
        not.for_good().map_or(Restored::Retry, refused)
    })
}

/// Why a restore is not carried out after another deploy.
const ANOTHER_DEPLOY: &str = "the app was deployed since the map was held for this restore: hold \
     the map, wait, and ask for the restore again";

/// Why one is refused that no later pass could judge.
const BROKEN_CURRENT: &str = "the app's `current` cannot be read: it is not one that a deploy \
     writes, so nothing says whether the map is still held. Deploy the app, hold the map, wait, \
     and ask for the restore again";

/// Why one to a moment is not carried out.
const MISSED: &str = "the actor has a write from before that moment which was not in the bucket \
     when the restore was asked for: a witness had it. It is there now: ask for the restore \
     again";

/// Why one is not carried out whose source the actor's history does not have.
const OTHER_HISTORY: &str = "what was staged is not of the history that the actor has now, or \
     is too old to be in it still: a hold that ended had written it, and nobody built on it. \
     Ask for the restore again";

/// Why one is not that does not say where in the history its source is.
const SOURCE_NOT_SAID: &str = "the app goes by its ownership records now, and the restore was \
     asked for before that, or does not say which transaction was read: ask for the restore again";

/// Why a restore is not carried out after a change of its map.
const MAP_CHANGED: &str = "this part of the map was in a change since the restore was asked for: \
     most often a repair moved rows to it or from it, or this or another part was put back. \
     Run check, and ask for the restore again only if it is still needed";

/// How a restore ends, or waits, by the deploy that its map was held under; `None`:
/// it goes on.
fn deploy_ends(hold: HoldNow) -> Option<Restored> {
    match hold {
        HoldNow::Stands => None,
        HoldNow::Lifted => Some(Restored::End("refused", ANOTHER_DEPLOY.into())),
        HoldNow::Broken => Some(Restored::End("refused", BROKEN_CURRENT.into())),
        HoldNow::Unread => Some(Restored::Retry),
    }
}

/// Why a restore of an actor of another app is not carried out.
const ANOTHER_APP: &str = "the app was deleted and created again, or restored as a whole, since \
     this restore was asked for: ask for it again if it is still needed";

/// How a restore ends, or waits, by the app that its actor was read of; `None`: it goes
/// on. While the app is deleted or restored it waits: what comes after is another one.
async fn app_ends(cluster: &Cluster, app: Option<&str>) -> Option<Restored> {
    let app = app?;
    match cluster.fresh_app_epoch().await {
        Ok(now) if now == app => None,
        Ok(_) => Some(Restored::End("refused", ANOTHER_APP.into())),
        Err(_) => Some(Restored::Retry),
    }
}

/// Why a request that a node had stalled on is not carried out.
const TOO_OLD: &str = "the request is older than it may live, so that nothing says any more \
     whether it was carried out; ask for the restore again if it is still needed (a command \
     on a machine whose clock is far behind is told this too)";

/// Whether the request has ended meanwhile, or that cannot be read; `None`: it
/// goes on.
async fn request_ends(cluster: &Cluster, intent: &RestoreIntent) -> Option<Restored> {
    let too_old = || (!may_live(intent)).then(|| Restored::End("refused", TOO_OLD.into()));
    if let Some(ended) = too_old() {
        return Some(ended);
    }
    match cluster.restore_request_ended(&intent.key()).await {
        // The look takes its time.
        Ok(false) => too_old(),
        Ok(true) => Some(Restored::Gone),
        Err(_) => Some(Restored::Retry),
    }
}

/// Whether the request is still young enough to be carried out.
fn may_live(intent: &RestoreIntent) -> bool {
    use wasmkeep_cluster::control::{RESTORE_TTL_MS, asked_at_ms, still_lives};
    let asked = asked_at_ms(&intent.id, intent.written_at_ms);
    still_lives(asked, now_ms(), RESTORE_TTL_MS)
}

impl ActorState {
    /// One pass of a restore request, and its outcome written if it ends:
    /// here, under the hold that decided it. Written once the job had
    /// returned, a refusal could land after another node took the actor and
    /// carried the request out. `last`: sockets still open end it.
    async fn operator_restore(
        &mut self,
        intent: RestoreIntent,
        admission: Arc<Admission>,
        prepared: Option<Box<Prepared>>,
        last: bool,
    ) -> Restored {
        let pass = self.restore_pass(&intent, Arc::clone(&admission), prepared);
        let now = match pass.await {
            Restored::End(outcome, why) => (outcome, why),
            Restored::Busy(_) if last => ("refused", "sockets did not close".into()),
            Restored::Gone => return self.drop_gone(&intent).await,
            other => return other,
        };
        // The first decision stands, whatever a later round came to.
        let (outcome, why) = admission.decided().get_or_insert(now).clone();
        let Some(cluster) = self.cluster.clone() else {
            return Restored::Retry;
        };
        if self.end_restore(&cluster, &intent, outcome, why).await {
            Restored::Ended
        } else {
            Restored::Retry
        }
    }

    /// The restore that made the database, if it is claimed still: its node could not
    /// say that it was done. Said now, by its marker. `false`: not known.
    async fn say_last_is_done(&mut self, cluster: &Cluster, intent: &RestoreIntent) -> bool {
        use wasmkeep_cluster::control::{RESTORE_TTL_MS, still_lives};
        let Ok(marker) = self.restore_meta(OPERATOR_RESTORE_KEY).await else {
            return false;
        };
        let last = marker.as_deref().and_then(|marker| marker.split_once(' '));
        let Some((Ok(written_at_ms), id)) = last.map(|(at, id)| (at.parse(), id)) else {
            return true;
        };
        if id == intent.id || !still_lives(written_at_ms, now_ms(), RESTORE_TTL_MS) {
            return true;
        }
        let last = RestoreIntent {
            id: id.to_owned(),
            written_at_ms,
            ..intent.clone()
        };
        match cluster.restore_state(&last).await {
            Ok(Some((RestoreState::Claimed { .. }, _))) => {}
            Ok(_) => return true,
            Err(()) => return false,
        }
        let Some(slot) = self.replica().cloned() else {
            return false;
        };
        let head = slot.lock().await.head();
        let said = format!("{}:{}", head.generation, head.txid);
        self.end_restore(cluster, &last, "done", said).await
    }

    /// Whether the history has a write of before the moment that a restore goes back
    /// to, after what the command had seen.
    async fn moment_ends(&mut self, moment: Option<&Moment>) -> Option<Restored> {
        let moment = moment?;
        let Some(slot) = self.replica().cloned() else {
            return Some(Restored::Retry);
        };
        let missed = slot.lock().await.missed(moment.last, moment.ms).await;
        match missed {
            Ok(false) => None,
            Ok(true) => Some(Restored::End("refused", MISSED.into())),
            Err(ReplicaError::Bucket(_)) => Some(Restored::Retry),
            Err(e) => Some(Restored::End("refused", e.to_string())),
        }
    }

    /// Whether what was staged of the live history is of another than the one that this
    /// hold has (ADR 0068, section 5): of a hold that nobody built on, say, as the listing
    /// had it for whoever staged it.
    async fn source_ends(&mut self, source: &mut Source) -> Option<Restored> {
        if !source.live {
            return None;
        }
        let Some(slot) = self.replica().cloned() else {
            return Some(Restored::Retry);
        };
        let replica = slot.lock().await;
        let hold = replica.generation();
        if source.of == Some(hold) {
            return None;
        }
        let Some(origin) = &source.origin else {
            let refused = || Restored::End("refused", SOURCE_NOT_SAID.into());
            return replica.by_record().then(refused);
        };
        match replica.is_of_history(origin).await {
            Ok(true) => {
                source.of = Some(hold);
                None
            }
            Ok(false) => Some(Restored::End("refused", OTHER_HISTORY.into())),
            Err(ReplicaError::Bucket(_)) => Some(Restored::Retry),
            Err(e) => Some(Restored::End("refused", e.to_string())),
        }
    }

    /// A request whose key is gone is not carried out. One that a node had claimed may
    /// have its replacement on the way: shut out, as before a word that says that
    /// nothing was restored.
    async fn drop_gone(&mut self, intent: &RestoreIntent) -> Restored {
        let Some(cluster) = self.cluster.clone() else {
            return Restored::Retry;
        };
        let said = "the request was removed before a node had carried it out".to_owned();
        match cluster.restore_state(intent).await {
            Ok(Some((RestoreState::Claimed { .. }, _)))
                if !self.end_restore(&cluster, intent, "refused", said).await =>
            {
                Restored::Retry
            }
            Ok(_) => Restored::Ended,
            Err(()) => Restored::Retry,
        }
    }

    /// Writes that the request ended as `outcome`: whether its state says how it
    /// ended, by this or before.
    ///
    /// A claim that is there is of a node that may have sent its replacement, and
    /// that is not known to have landed. Nothing is said to be left as it was before
    /// this hold has a segment after what it read: a late one is on no chain then
    /// ([`Self::fence`]).
    async fn end_restore(
        &mut self,
        cluster: &Cluster,
        intent: &RestoreIntent,
        outcome: &str,
        mut said: String,
    ) -> bool {
        let read = match cluster.restore_state(intent).await {
            Ok(Some((RestoreState::Ended { .. }, _))) => return true,
            Ok(read) => read,
            Err(()) => return false,
        };
        if matches!(read, Some((RestoreState::Claimed { .. }, _)))
            && outcome != "done"
            && !self.fence_out().await
        {
            return false;
        }
        if outcome == "conflict" {
            // Where the actor is now, to ask again with.
            let Some(slot) = self.replica().cloned() else {
                return false;
            };
            let head = slot.lock().await.head();
            said = format!("{}:{}", head.generation, head.txid);
        }
        let state = RestoreState::Ended {
            outcome: outcome.to_owned(),
            said,
        };
        let (epoch, version) = (self.hold_epoch(), read.map(|(_, version)| version));
        let written = cluster.write_restore_state(epoch, intent, version.as_ref(), &state);
        written.await.is_some()
    }

    /// Makes sure that a replacement that an earlier hold may have sent never becomes
    /// the actor's state. This hold has sent none: one whose replacement gets no answer
    /// is given up, and the next has a generation of its own. An actor that is not in
    /// the bucket has no place for a segment, and `false` leaves its request open.
    /// Acknowledged by a witness alone, the segment does not keep a late one out of the
    /// history that the bucket has: it is waited for there.
    async fn fence_out(&mut self) -> bool {
        // The database that the fence is written in.
        if self.delete_marks().await.is_err() || !self.fence().await {
            return false;
        }
        if self.batched_replica().is_none() && !self.peer_held() {
            return true;
        }
        let deadline = self.upload_deadline().await;
        self.flush_to_barrier(Some(deadline)).await == Some(Barrier::Flushed)
    }

    async fn restore_pass(
        &mut self,
        intent: &RestoreIntent,
        admission: Arc<Admission>,
        prepared: Option<Box<Prepared>>,
    ) -> Restored {
        let Some(cluster) = self.cluster.clone() else {
            return Restored::Retry;
        };
        if !cluster.actor_restore_allowed().await {
            return Restored::Retry;
        }
        self.owner_hint = None;
        if self.ensure_owner().await.is_err() {
            return Restored::Retry;
        }
        let Some(cluster) = self.cluster.clone() else {
            return Restored::Retry;
        };
        let Some(slot) = self.replica().cloned() else {
            return Restored::Retry;
        };
        if slot.lock().await.needs_snapshot() {
            return Restored::End("absent", "no such actor".into());
        }
        if self.batched_replica().is_some() || self.peer_held() {
            let deadline = self.upload_deadline().await;
            if self.flush_to_barrier(Some(deadline)).await != Some(Barrier::Flushed) {
                self.abandon("restore flush did not reach Flushed");
                return Restored::Retry;
            }
        }
        let marker = match self.restore_meta(OPERATOR_RESTORE_KEY).await {
            Ok(v) => v,
            Err(_) => return Restored::Retry,
        };
        // Keep our own acknowledged reset's replay outcome. Otherwise any
        // head movement after acceptance is a conflict, including another
        // restore that would ordinarily supersede this request.
        let head = slot.lock().await.head();
        if replay(marker.as_deref(), None, intent.written_at_ms, &intent.id) != Some("done")
            && admission.kept().is_some_and(|expected| expected != head)
        {
            return Restored::End("conflict", format!("{}:{}", head.generation, head.txid));
        }
        let replaced = match self.restore_meta("replaced").await {
            Ok(v) => v,
            Err(_) => return Restored::Retry,
        };
        let replaced = if replay(marker.as_deref(), None, intent.written_at_ms, &intent.id)
            .is_none()
            && replaced
                .as_deref()
                .is_some_and(|v| v.starts_with("delete "))
        {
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
                Err(e) => return delete_order_unread(e),
            }
        } else {
            replaced
        };
        let replayed = replay(
            marker.as_deref(),
            replaced.as_deref(),
            intent.written_at_ms,
            &intent.id,
        );
        // Another node may have ended the request since this one listed it (or
        // prepared it), and died before it deleted the key: whoever sent it
        // was told that nothing was restored, and what the actor wrote since
        // stays. Before any fence, which would be a write for nothing. Not for
        // one carried out, whose alarms may still have to be retired. Claimed
        // right before the reset, which finds it out again.
        let mut state = None;
        if replayed != Some("done") {
            match cluster.restore_state(intent).await {
                Ok(Some((RestoreState::Ended { .. }, _))) => return Restored::Ended,
                Ok(read) => state = read.map(|(_, version)| version),
                Err(()) => return Restored::Retry,
            }
            if let Some(ended) = request_ends(&cluster, intent).await {
                return ended;
            }
        }
        if let Some(outcome) = replayed {
            // Its reset landed and this node (or one lost since) could not
            // say so: the wait is this node's to end now.
            // By the marker, whose time is not the request's if it was written again.
            let mark = marker.clone().unwrap_or_default();
            if outcome == "done"
                && self.restore_meta(wasmkeep_cluster::restore_wait::KEY).await
                    == Ok(Some(wasmkeep_cluster::restore_wait::waiting(&mark)))
            {
                self.begin_wait(&mark);
            }
            let marks = self.delete_marks().await;
            if marks.is_err() || !self.fence().await {
                return Restored::Retry;
            }
            if let Ok((_, _, alarm)) = marks {
                self.alarms.clear(self.address.clone());
                if let Some(at) = alarm {
                    self.alarms.set(self.address.clone(), at);
                }
            }
            let head = slot.lock().await.head();
            let body = format!("{}:{}", head.generation, head.txid);
            if !self.end_restore(&cluster, intent, outcome, body).await {
                return Restored::Retry;
            }
            let generation = slot.lock().await.generation();
            if self
                .retire_restore_alarms(&cluster, generation)
                .await
                .is_err()
            {
                return Restored::Retry;
            }
            return Restored::Ended;
        }
        // Decided in an earlier round here, whose write failed: under this hold
        // the request still waits for it, and nobody carried it out.
        if let Some((outcome, why)) = admission.decided().clone() {
            return Restored::End(outcome, why);
        }
        if let Some(prepared) = prepared {
            return self
                .finish_restore(intent, prepared, state, admission)
                .await;
        }
        let request = match cluster.restore_object(&intent.key(), 4096).await {
            Ok(Some(bytes)) => match RestoreRequest::decode(&bytes) {
                Some(r) => r,
                None => return Restored::End("refused", "invalid restore request".into()),
            },
            Ok(None) => return Restored::Gone,
            Err(_) => return Restored::Retry,
        };
        let head = slot.lock().await.head();
        // Both asked again just before the replacement; here before anything is closed.
        if let Some(ended) = app_ends(&cluster, request.app.as_deref()).await {
            return ended;
        }
        if let Some(ended) = self.hold_ends(&cluster, request.hold.as_ref()).await {
            return ended;
        }
        // An earlier pass here compared it, and has kept the head it left.
        let compared = admission.kept().is_some();
        if !compared && request.if_head.is_some_and(|expected| expected != head) {
            return Restored::End("conflict", format!("{}:{}", head.generation, head.txid));
        }
        if request.if_head.is_some() {
            *admission.kept() = Some(head);
        }
        // After the flush above, and in the queue of the actor: what it writes from
        // here on is of after that moment.
        if let Some(ended) = self.moment_ends(request.moment.as_ref()).await {
            return ended;
        }
        let mut source = Source {
            live: request.source.starts_with(LIVE),
            origin: request.origin,
            of: None,
        };
        if let Some(ended) = self.source_ends(&mut source).await {
            return ended;
        }
        let cap = self.storage.config().max_db_bytes;
        if request.size > cap.saturating_mul(2) {
            return Restored::End("refused", "staged object exceeds limit".into());
        }
        let bytes = match cluster
            .restore_object(&format!("{}.ltx", intent.key()), request.size)
            .await
        {
            Ok(Some(v)) => v,
            // Written before its request, and deleted after it: a request that
            // landed once its command had looked for it, found none and deleted
            // the database. No later pass finds it.
            Ok(None) => {
                return Restored::End("refused", "the staged database is missing".into());
            }
            Err(e) if e.contains("exceeds limit") => return Restored::End("refused", e),
            Err(_) => return Restored::Retry,
        };
        // The size of the object as it was staged, sealed or not.
        if bytes.len() as u64 != request.size {
            return Restored::End("refused", "staged object of another size".into());
        }
        let bytes = match open_staged(&cluster, intent, bytes, cap.saturating_mul(2)).await {
            Ok(ltx) => ltx,
            Err(ended) => return ended,
        };
        if head.txid == u64::MAX {
            return Restored::End("refused", "transaction id exhausted".into());
        }
        let own = self.storage.clone();
        let a = self.address.clone();
        let current_path = self.storage.db_path(a.class(), a.name());
        let request_copy = request.clone();
        let staged = tokio::task::spawn_blocking(move || -> Result<_, String> {
            use std::io::Read as _;
            // Its own per attempt, also of concurrent requests.
            let scratch = Scratch::new(&own.scratch_dir()).map_err(|e| e.to_string())?;
            let storage = Storage::new(
                wasmkeep_storage::StorageConfig {
                    data_dir: scratch.path().to_owned(),
                    ..own.config().clone()
                },
                own.state().clone(),
            );
            let mut header = [0; 100];
            std::fs::File::open(current_path)
                .and_then(|mut f| f.read_exact(&mut header))
                .map_err(|e| e.to_string())?;
            let current_size = u16::from_be_bytes([header[16], header[17]]);
            let current_size = if current_size == 1 {
                65536
            } else {
                u32::from(current_size)
            };
            if current_size != request_copy.page_size {
                return Err("page size differs from current database".into());
            }
            let path = storage.db_path(a.class(), a.name());
            wasmkeep_storage::private::create_dir_all(
                path.parent().ok_or("scratch path has no parent")?,
            )
            .map_err(|e| e.to_string())?;
            let file = wasmkeep_storage::ltx::decode(&bytes).map_err(|e| e.to_string())?;
            if !file.header.is_snapshot()
                || file.header.no_checksum()
                || file.header.page_size != request_copy.page_size
                || file.trailer.post_apply_checksum != request_copy.checksum
                || file
                    .pages
                    .first()
                    .is_none_or(|p| p.1.get(18..20) != Some(&[2, 2]))
            {
                return Err("staged snapshot metadata or WAL header mismatch".into());
            }
            let mut restorer = Restorer::create(&path, cap).map_err(|e| e.to_string())?;
            restorer.apply_file(&file).map_err(|e| e.to_string())?;
            if restorer.finish().map_err(|e| e.to_string())?.value() != request_copy.checksum {
                return Err("staged checksum mismatch".into());
            }
            let db = storage.open(a.class(), a.name());
            Ok((db.map_err(|e| e.to_string())?, scratch))
        })
        .await;
        let mut built = match staged {
            Ok(Ok(built)) => built,
            other => {
                let reason = match other {
                    Ok(Err(e)) => e,
                    Err(e) => e.to_string(),
                    _ => unreachable!(),
                };
                return Restored::End("refused", reason);
            }
        };
        if built.0.alarm().is_err() {
            return Restored::Retry;
        }
        self.finish_restore(
            intent,
            Box::new(Prepared {
                app: request.app.clone(),
                hold: request.hold.clone(),
                moment: request.moment.map(|m| Moment { last: head, ..m }),
                source,
                built: Some(built),
            }),
            state,
            admission,
        )
        .await
    }

    async fn finish_restore(
        &mut self,
        intent: &RestoreIntent,
        mut prepared: Box<Prepared>,
        // What was read of the request's state, for the claim to replace.
        state: Option<Version>,
        admission: Arc<Admission>,
    ) -> Restored {
        let Some(cluster) = self.cluster.clone() else {
            return Restored::Retry;
        };
        let Some(slot) = self.replica().cloned() else {
            return Restored::Retry;
        };
        let epoch = self.hold_epoch();
        // Opening host metadata also supplies the local database needed to
        // fence a cold actor before any socket is closed.
        let (delete, stale, _) = match self.delete_marks().await {
            Ok(v) => v,
            Err(_) => return Restored::Retry,
        };
        // The replacement keeps the current blob incarnation (ADR 0030,
        // section 5), never the staged database's: a restore to a point
        // before a delete stays in the incarnation the delete drew.
        let incarnation = match self.restore_meta(BLOB_INCARNATION_KEY).await {
            Ok(v) => match wasmkeep_cluster::blob_sweep::incarnation_of(v.as_deref()) {
                Ok(i) => i,
                Err(e) => return Restored::End("refused", e),
            },
            Err(_) => return Restored::Retry,
        };
        // The life goes on, one restore later (ADR 0049, amendment of
        // 2026-12-22): both values from the database being replaced, never
        // the staged one's. One that names no life (deleted and not used
        // since, or begun before 0.18) begins one here, in the reset that
        // carries this restore's marker, so no value is ever given twice. So
        // does one whose own last restore nothing counted: its values are
        // those of the snapshot it was restored from.
        let (life, restores) = {
            use wasmkeep_cluster::incarnation::{
                COUNTED_KEY, LIFE_KEY, RESTORES_KEY, life_of, restores_of, uncounted,
            };
            let (Ok(mut life), Ok(mut restores), Ok(last), Ok(counted)) = (
                self.restore_meta(LIFE_KEY).await,
                self.restore_meta(RESTORES_KEY).await,
                self.restore_meta(OPERATOR_RESTORE_KEY).await,
                self.restore_meta(COUNTED_KEY).await,
            ) else {
                return Restored::Retry;
            };
            if uncounted(last.as_deref(), counted.as_deref()).is_some() {
                (life, restores) = (None, None);
            }
            let life = match life_of(life.as_deref()) {
                Ok(Some(life)) => life.to_owned(),
                Ok(None) => match super::incarnation::new_life() {
                    Ok(life) => life,
                    Err(_) => return Restored::Retry,
                },
                Err(e) => return Restored::End("refused", e),
            };
            match restores_of(restores.as_deref()).map(|n| n.checked_add(1)) {
                Ok(Some(n)) => (life, n.to_string()),
                Ok(None) => return Restored::End("refused", "restore count exhausted".into()),
                Err(e) => return Restored::End("refused", e),
            }
        };
        let generation = slot.lock().await.generation();
        // No movement of the head, host writes included, may silently weaken the
        // exact precondition.
        let head = slot.lock().await.head();
        if admission.kept().is_some_and(|expected| expected != head) {
            return Restored::End("conflict", format!("{}:{}", head.generation, head.txid));
        }
        // What was written while the sockets closed can be of before the moment too, by
        // a clock that was behind.
        if let Some(ended) = self.moment_ends(prepared.moment.as_ref()).await {
            return ended;
        }
        // The hold can be another than the one that looked, before the sockets closed.
        if let Some(ended) = self.source_ends(&mut prepared.source).await {
            return ended;
        }
        // Validate both fences before any externally visible disruption. They
        // are checked again on retries and immediately before the reset.
        if !cluster.actor_restore_allowed().await || !self.fence().await {
            return Restored::Retry;
        }
        // Under a hold that has written nothing yet, the fence is a write. It is this
        // node's own, and the only one since the comparison above, in the same job of
        // the actor's queue: the head that it leaves is the one to keep.
        let head = slot.lock().await.head();
        if let Some(kept) = admission.kept().as_mut() {
            *kept = head;
        }
        if let Some(moment) = prepared.moment.as_mut() {
            moment.last = head;
        }
        // Its marker goes with this replacement: nobody could say it afterwards.
        if !self.say_last_is_done(&cluster, intent).await {
            return Restored::Retry;
        }
        if !slot.lock().await.collector().lease_valid()
            || self
                .retire_restore_alarms(&cluster, generation)
                .await
                .is_err()
        {
            return Restored::Retry;
        }
        let Some(txid) = head.txid.checked_add(1) else {
            return Restored::End("refused", "transaction id exhausted".into());
        };
        admission.close();
        if self.sockets.reserved_by(&self.address) > 0 {
            for conn in self.sockets.of(&self.address, None) {
                self.sockets
                    .close(&self.address, conn, 1012, "actor restored".into());
            }
            return Restored::Busy(prepared);
        }
        let mut stale_debt = String::new();
        if let Some(stale) = &stale {
            stale_debt.push_str(&alarm_index::to_meta(Some(stale)));
            stale_debt.push('\n');
        }
        let Some(mut built) = prepared.built.take() else {
            return Restored::Retry;
        };
        let alarm = match built.0.alarm() {
            Ok(a) => a,
            Err(_) => return Restored::Retry,
        };
        let alarm = match wake_member(&mut built.0, alarm) {
            Ok(at) => at,
            Err(_) => return Restored::Retry,
        };
        let entry = if let Some(at) = alarm {
            // All of them, before the restored alarm is listed at that time.
            let all = usize::MAX;
            let candidates = match cluster.alarm_entries_at(&self.address, at, all).await {
                Ok(v) => v,
                Err(_) => {
                    return Restored::Retry;
                }
            };
            for old in candidates {
                if !slot.lock().await.collector().lease_valid() {
                    return Restored::Retry;
                }
                if Some(&old) != stale.as_ref()
                    && alarm_index::may_delete(&old, generation)
                    && cluster
                        .delete_alarm_entry(&self.address, &old, epoch)
                        .await
                        .is_err()
                {
                    return Restored::Retry;
                }
            }
            match cluster.name_alarm_entry(at, generation) {
                Ok(entry) => {
                    if cluster
                        .put_alarm_entry(&self.address, &entry)
                        .await
                        .is_err()
                    {
                        let _ = cluster
                            .delete_alarm_entry(&self.address, &entry, epoch)
                            .await;
                        return Restored::Retry;
                    }
                    Some(entry)
                }
                Err(_) => {
                    return Restored::Retry;
                }
            }
        } else {
            None
        };
        let mark = mark_of(intent);
        let fresh_entry = entry.clone();
        let cleanup_debt = stale_debt.clone();
        let replacement = format!("restore {txid} {mark}");
        let built = tokio::task::spawn_blocking(move || -> Result<Changes, String> {
            let (db, _scratch) = &mut built;
            for (key, value) in [
                (OPERATOR_DELETE_KEY, delete.unwrap_or_default()),
                (wasmkeep_cluster::incarnation::COUNTED_KEY, mark.clone()),
                (
                    wasmkeep_cluster::restore_wait::KEY,
                    wasmkeep_cluster::restore_wait::waiting(&mark),
                ),
                (OPERATOR_RESTORE_KEY, mark),
                ("restore_stale_alarms", stale_debt),
                ("replaced", replacement),
                (wasmkeep_cluster::incarnation::LIFE_KEY, life),
                (wasmkeep_cluster::incarnation::RESTORES_KEY, restores),
                (ALARM_INDEXED_KEY, alarm_index::to_meta(entry.as_ref())),
                (ALARM_FAILURES_KEY, "0".into()),
            ] {
                db.set_meta(key, &value).map_err(|e| e.to_string())?;
            }
            if incarnation == wasmkeep_cluster::blob_sweep::FIRST {
                db.delete_meta(BLOB_INCARNATION_KEY)
            } else {
                db.set_meta(BLOB_INCARNATION_KEY, &incarnation)
            }
            .map_err(|e| e.to_string())?;
            db.start_capture().map_err(|e| e.to_string())?;
            db.snapshot().map_err(|e| e.to_string())
        })
        .await;
        let all = match built {
            Ok(Ok(all)) => all,
            _ => {
                if let Some(entry) = &fresh_entry {
                    let _ = cluster
                        .delete_alarm_entry(&self.address, entry, epoch)
                        .await;
                }
                return Restored::Retry;
            }
        };
        // Recheck the app fence immediately before the write. Lease validity
        // also guards the upload acknowledgement and a concurrent owner change.
        if !cluster.actor_restore_allowed().await {
            if let Some(entry) = &fresh_entry {
                let _ = cluster
                    .delete_alarm_entry(&self.address, entry, epoch)
                    .await;
            }
            return Restored::Retry;
        }
        // No event of this actor runs from here to the replacement, and none has
        // moved its rows if no deploy has lifted the hold until now. And the
        // request, last thing: the staged database was read and built meanwhile,
        // or the sockets waited for, time enough for someone to end it, or for its
        // command to take it back and say that nothing was restored.
        // Claimed before it is looked for: a word that lands from now on that it did
        // not happen is refused, and whoever ends it later finds the claim.
        let mut claim = None;
        let ends = match app_ends(&cluster, prepared.app.as_deref()).await {
            None => self.hold_ends(&cluster, prepared.hold.as_ref()).await,
            ended => ended,
        };
        let stops = match ends {
            None => {
                let claimed = RestoreState::Claimed {
                    generation,
                    node: cluster.node_id.clone(),
                };
                claim = cluster
                    .write_restore_state(epoch, intent, state.as_ref(), &claimed)
                    .await;
                match claim {
                    Some(_) => request_ends(&cluster, intent).await,
                    // Not known to be there, or another's is.
                    None => Some(Restored::Retry),
                }
            }
            ended => ended,
        };
        if let Some(ended) = stops {
            if let Some(entry) = &fresh_entry {
                let _ = cluster
                    .delete_alarm_entry(&self.address, entry, epoch)
                    .await;
            }
            return ended;
        }
        self.end_capture_at_barrier().await;
        let mut replica = slot.lock().await;
        // One that grew too old while uploads ended before it is found so by the next pass.
        let in_time = || may_live(intent);
        if (replica.ship_reset_if(all.clone(), &in_time).await).is_err() {
            drop(replica);
            self.abandon("restore replacement was not acknowledged");
            return Restored::Retry;
        }
        let head = replica.head();
        // It is another past's from here on: whoever holds it next waits,
        // this node too, from now. What this hold knew of its incarnation is
        // the replaced database's.
        self.incarnation = None;
        self.begin_wait(&mark_of(intent));
        // ADR 0054, amendment 16: the database replaced under this hold,
        // an entry an earlier release left in the ended index is no longer
        // true. This hold's release clears it, or idle expiry would skip
        // the restored actor until the removal pass judged it.
        if let Some(generation) = self.hold_generation() {
            cluster.note_woke_ended(&cluster.owner_key(&self.address), generation);
        }
        let body = format!("{}:{}", head.generation, head.txid);
        // Publish done before retiring anything. A failed outcome leaves the
        // request for the next holder, which recognizes its durable marker.
        let done = RestoreState::Ended {
            outcome: "done".into(),
            said: body,
        };
        let written = cluster.write_restore_state(epoch, intent, claim.as_ref(), &done);
        let mut ended = written.await.is_some();
        if ended {
            for stale in cleanup_debt.lines().filter_map(alarm_index::parse_meta) {
                if !replica.collector().lease_valid()
                    || !alarm_index::may_delete(&stale, generation)
                    || cluster
                        .delete_alarm_entry(&self.address, &stale, epoch)
                        .await
                        .is_err()
                {
                    ended = false;
                    break;
                }
            }
            self.alarms.clear(self.address.clone());
            if let Some(at) = alarm {
                self.alarms.set(self.address.clone(), at);
            }
        }
        drop(replica);
        self.live = None;
        self.db = None;
        // The actor's local state is discarded now. Keep only the old hold
        // with the detached snapshot task. A takeover invalidates that hold,
        // so a late snapshot never authorizes collection on another owner.
        let held = self.held.take();
        let address = self.address.clone();
        tokio::spawn(async move {
            let mut replica = slot.lock().await;
            if matches!(
                replica
                    .ship_snapshot(&all, crate::replica::SnapshotKind::AfterRestore)
                    .await,
                Ok(true)
            ) {
                let collection = CollectRequest {
                    collector: replica.collector(),
                    snapshot: head,
                    retention: cluster.history_retention,
                    erase: None,
                };
                run_collection(&address, &collection).await;
            }
            drop(replica);
            if let Some(held) = held {
                let barrier = held.barrier();
                held.release(barrier);
            }
        });
        if ended {
            Restored::Ended
        } else {
            Restored::Retry
        }
    }
}

/// The alarm that the database `db`, which had `alarm` at the restored moment,
/// starts with.
///
/// An actor finds out in its first event that it was put back, and one that
/// nobody calls may have none for a long time. A shard or the keeper of a map
/// must not wait for that: others wait for what it says then (ADR 0058, section
/// 3). So its alarm is now, unless it had an earlier one: in the database that
/// replaces its own, so it rings after the wait, on whichever node. It works out
/// the next one itself at each run. A directory does nothing by itself.
fn wake_member(
    db: &mut ActorDb,
    alarm: Option<u64>,
) -> Result<Option<u64>, wasmkeep_storage::SqlError> {
    // A table of the same name that does not read as a map's: no member of one.
    if super::part_of::what(db).ok().flatten() != Some("sharded_map") {
        return Ok(alarm);
    }
    let now = now_ms();
    if alarm.is_some_and(|at| at <= now) {
        return Ok(alarm);
    }
    db.set_alarm(now)?;
    Ok(Some(now))
}

#[derive(Default)]
struct RetryState {
    failures: u32,
    kept: Arc<Kept>,
}

#[derive(Default)]
pub(super) struct Active {
    running: deletes::Active,
    failures: Arc<std::sync::Mutex<HashMap<String, RetryState>>>,
}

fn retry_delay(failures: u32, heartbeat: Duration) -> Duration {
    let base = heartbeat.max(Duration::from_secs(3));
    base.saturating_mul(1 << failures.min(5))
        .min(Duration::from_secs(60).max(base))
}

pub(super) fn restores_pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, active: &Active) {
    let intents = cluster.restores();
    active
        .failures
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .retain(|key, _| intents.iter().any(|intent| intent.key() == *key));
    for intent in intents {
        let key = intent.key();
        {
            let mut running = active.running.lock().unwrap_or_else(|p| p.into_inner());
            if running.len() >= 16 || !running.insert(key.clone()) {
                continue;
            }
        }
        let failures = active.failures.clone();
        let kept = failures
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(key.clone())
            .or_default()
            .kept
            .clone();
        let (inner, cluster, active) = (inner.clone(), cluster.clone(), active.running.clone());
        tokio::spawn(async move {
            if restore_one(&inner, &cluster, intent, kept).await {
                let delay = {
                    let mut failures = failures.lock().unwrap_or_else(|p| p.into_inner());
                    let count = &mut failures.entry(key.clone()).or_default().failures;
                    let delay = retry_delay(*count, cluster.heartbeat_period());
                    *count = count.saturating_add(1);
                    delay
                };
                // Admission is open again, but this request stays active so
                // heartbeat passes cannot bypass its growing backoff.
                tokio::time::sleep(delay).await;
            }
            // Only pruning a finished/expired intent clears what is kept of it.
            // A pass skipped by an app fence or ownership check can return
            // without Retry, but must not forget an earlier precondition.
            active
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&key);
        });
    }
}
async fn restore_one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    intent: RestoreIntent,
    kept: Arc<Kept>,
) -> bool {
    let Ok(address) = ActorAddress::new(&intent.tenant, &intent.class, &intent.name) else {
        return false;
    };
    if intent.tenant != inner.tenant || !read(&inner.classes).contains_key(address.class()) {
        return false;
    }
    if !cluster.holds_here(&address)
        && !cluster.is_parked(&address)
        && !inner.sockets.has_open(&address)
        && (cluster.draining() || !matches!(cluster.other_owner(&address).await, Ok(None)))
    {
        return false;
    }
    if !cluster.actor_restore_allowed().await {
        return false;
    }
    let admission = Arc::new(Admission {
        kept,
        inner: inner.clone(),
        address: address.clone(),
        closed: Default::default(),
    });
    let mut prepared = None;
    inner.forget_owner(&address);
    for attempt in 0..=3 {
        let request = intent.clone();
        let admission = admission.clone();
        let checked = prepared.take();
        // Do not cancel an admitted job: timeout would allow another pass to
        // race its outcome. The mailbox and bucket operations are bounded.
        let result = inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.operator_restore(request, admission, checked, attempt == 3))
            })
            .await;
        match result {
            Ok(Restored::Ended) => {
                tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), id = %intent.id, "restore request: ended");
                cluster.drop_restore_request(&intent).await;
                return false;
            }
            Ok(Restored::Busy(checked)) => {
                prepared = Some(checked);
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            _ => {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actor_restore_retry_backoff_grows_and_is_bounded() {
        let heartbeat = Duration::from_secs(3);
        let waits: Vec<_> = (0..8)
            .map(|n| retry_delay(n, heartbeat).as_secs())
            .collect();
        assert_eq!(waits, [3, 6, 12, 24, 48, 60, 60, 60]);
        assert_eq!(retry_delay(u32::MAX, heartbeat), Duration::from_secs(60));
        assert_eq!(retry_delay(0, Duration::from_millis(100)), heartbeat);
        assert_eq!(
            retry_delay(0, Duration::from_secs(5)),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn actor_restore_replay_and_delete_supersession() {
        assert_eq!(replay(Some("10 a"), None, 10, "a"), Some("done"));
        assert_eq!(replay(Some("11 b"), None, 10, "a"), Some("superseded"));
        assert_eq!(replay(Some("10 b"), None, 10, "a"), Some("superseded"));
        assert_eq!(replay(Some("10 a"), None, 10, "b"), None);
        assert_eq!(
            replay(None, Some("delete 8 11"), 10, "a"),
            Some("superseded")
        );
        assert_eq!(replay(None, Some("delete 8 9"), 10, "a"), None);
        // Every delete carries this marker: a leftover request cannot undo it.
        assert_eq!(
            replay(Some("10 a"), Some("delete 8 11"), 10, "a"),
            Some("done")
        );
    }
    #[test]
    fn actor_restore_empty_marker_is_not_carried_by_delete() {
        for marker in [None, Some("")] {
            let tmp = tempfile::tempdir().unwrap();
            let storage = Storage::new(
                wasmkeep_storage::StorageConfig::new(tmp.path()),
                wasmkeep_storage::StateDir {
                    dir: "actors".into(),
                    scratch: "scratch".into(),
                    tenant: "t".into(),
                },
            );
            let address = ActorAddress::new("t", "c", "a").unwrap();
            let snapshot = empty_database_snapshot(
                &storage,
                &address,
                None,
                marker,
                "delete 42 10",
                "00000000000000a1",
            )
            .unwrap();
            let path = storage.db_path("c", "a");
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut restorer = Restorer::create(&path, 1 << 20).unwrap();
            restorer
                .apply(&snapshot.to_ltx(1, 42, 10).unwrap())
                .unwrap();
            restorer.finish().unwrap();
            let mut db = storage.open("c", "a").unwrap();
            assert_eq!(db.meta(OPERATOR_RESTORE_KEY).unwrap(), None);
            let mut fresh = storage.open("c", "fresh").unwrap();
            mark_deleted(&mut fresh, None, marker, "delete 42 10", "00000000000000a1").unwrap();
            assert_eq!(fresh.meta(OPERATOR_RESTORE_KEY).unwrap(), None);
        }
    }

    #[test]
    fn actor_restore_marker_survives_both_delete_snapshot_build_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = Storage::new(
            wasmkeep_storage::StorageConfig::new(tmp.path()),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            },
        );
        let address = ActorAddress::new("t", "c", "a").unwrap();
        let snapshot = empty_database_snapshot(
            &storage,
            &address,
            Some("9 d"),
            Some("8 r"),
            "delete 42 10",
            "00000000000000a1",
        )
        .unwrap();
        let file = snapshot.to_ltx(1, 42, 10).unwrap();
        let path = storage.db_path("c", "a");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut restorer = Restorer::create(&path, 1 << 20).unwrap();
        restorer.apply(&file).unwrap();
        restorer.finish().unwrap();
        let mut db = storage.open("c", "a").unwrap();
        assert_eq!(
            db.meta(OPERATOR_RESTORE_KEY).unwrap().as_deref(),
            Some("8 r")
        );
        assert_eq!(
            db.meta("replaced").unwrap().as_deref(),
            Some("delete 42 10")
        );
        mark_deleted(
            &mut db,
            Some("12 d2"),
            Some("8 r"),
            "delete 43 12",
            "00000000000000a2",
        )
        .unwrap();
        assert_eq!(
            db.meta(OPERATOR_RESTORE_KEY).unwrap().as_deref(),
            Some("8 r")
        );
    }
}

#[cfg(test)]
mod delete_order_tests {
    use super::*;

    #[test]
    fn a_bucket_error_reading_a_delete_order_is_retried() {
        assert!(matches!(
            delete_order_unread(ReplicaError::Bucket("stalled".into())),
            Restored::Retry
        ));
        assert!(matches!(
            delete_order_unread(ReplicaError::Local("evidence unavailable".into())),
            Restored::End("refused", _)
        ));
    }
}
