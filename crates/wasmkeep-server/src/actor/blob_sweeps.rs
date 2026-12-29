//! The sweep pass of deleted actors' files (ADR 0030, sections 5 and 7):
//! one node of the app (the one that collects idle actors) lists
//! `blob-sweeps/` once a minute and acts on each record by its age, and
//! once an hour removes the files of epochs other than the app's own.
//!
//! The folder is listed first. Nothing there, and the delete known done: the
//! record goes on to its next state, no actor is taken. Otherwise every
//! removal is judged first, at the second and last listings too: a
//! job in the actor's mailbox that runs no guest code (an acquisition only
//! of a record naming nobody, as idle expiry acquires, or the hold already
//! here; a restore; a read of the incarnation an instance would use; the
//! fence, if that is the record's). Another incarnation sweeps, once no
//! earlier hold's upload can land any more (`blob_sweep::settled`); the same
//! one drops the record in the mailbox, on the version listed, and touches
//! no file. No judgement for 25 hours: the record is dropped if no file is
//! there, and kept if one is, since nothing else names it.

use super::*;
use wasmkeep_cluster::blob_sweep::{self, Action, Judged};
use wasmkeep_cluster::recorded_head::Position;

/// What a judging job answers, when it can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    Judged(Judged),
    /// Nothing before then (ms): an earlier hold's upload may still land.
    WaitsUntil(u64),
}

/// How long a pass waits for one judging job.
const JUDGE_WAIT: Duration = Duration::from_secs(60);

impl ActorState {
    /// Whether this hold's own upload ends the history in the bucket: the
    /// fence, uploaded.
    ///
    /// A tenure with a witness (ADR 0046) acknowledges its fence before the
    /// bucket has it. Its backlog is waited for, until `by`: a hold taken
    /// for this judgement writes its fence each time, so an answer that only
    /// looked would never come. Past `by` there is no answer yet and the hold
    /// stays as it is; the next sweep asks again.
    pub(super) async fn ends_the_history(&mut self, by: tokio::time::Instant) -> bool {
        if !self.fence().await {
            return false;
        }
        if !self.peer_held() {
            return true;
        }
        matches!(
            self.flush_to_acknowledged_head(Some(by)).await,
            Some(Barrier::Flushed)
        )
    }

    /// Judges a sweep record of `recorded` incarnation (`listed`, as the
    /// pass listed it): `None` when this job could not tell (held
    /// elsewhere, a refused or failed acquisition or restore, a fence not
    /// uploaded, an earlier hold's upload that may still land). A
    /// `NotDeleted` record is dropped here, in the mailbox, and only if it
    /// is still the version listed: a delete that rewrote it since keeps it.
    /// `take`: whether an actor nobody holds may be taken for it.
    pub(super) async fn judge_files(
        &mut self,
        listed: crate::blobs::sweep::Listed,
        take: bool,
    ) -> Option<Answer> {
        let cluster = self.cluster.clone()?;
        let held_here = self.held.as_ref().is_some_and(Held::is_valid);
        let mut kept_origin = None;
        let mut quiet_for = None;
        let quiet = cluster.blob_sweep_ages.quiet;
        if !held_here {
            if self.held.is_some() || self.live.is_some() {
                return None;
            }
            // Only a record naming nobody, as listed, as idle expiry takes
            // it; its idle origin is kept at the release (decision 8).
            let Some((owner, record)) = cluster.owner_record_listed(&self.address).await.ok()?
            else {
                // Removed since it ended (ADR 0054), a day after its last
                // write: nothing of an earlier hold can land any more. No
                // actor is there, and the next one draws an incarnation of
                // its own (`blob_sweep::begins`). Without a hold, the
                // node's lease stands for it, read last.
                let removed = cluster.no_history(&self.address).await && cluster.lease_valid_now();
                return removed.then_some(Answer::Judged(Judged::Deleted));
            };
            if !take {
                return None;
            }
            let origin = owner.idle_origin_ms();
            // The bucket's stamp against this node's clock.
            let skew = cluster.lease_config.max_skew_ms();
            let since = owner.modified_ms.saturating_add(skew);
            quiet_for = Some(now_ms().saturating_sub(since));
            // Not taken while a delete it may find could not be answered:
            // taking it writes the record, and the wait would begin again.
            let record = record?;
            let head = match record.recorded.map(|r| r.head) {
                Some(Position::Known { generation, .. }) => Some(generation),
                _ => None,
            };
            if !blob_sweep::settled(head, record.generation, quiet_for, quiet) {
                return Some(Answer::WaitsUntil(since.saturating_add(quiet)));
            }
            self.owner_hint = None;
            if self
                .ensure_owner_with(Some((&owner.version, origin)), false)
                .await
                .is_err()
            {
                return None;
            }
            kept_origin = Some(origin);
        }
        self.replica()?;
        // The restored database, opened (and kept for the fence) without
        // instantiating the component.
        self.delete_marks().await.ok()?;
        let incarnation = self.restore_meta(BLOB_INCARNATION_KEY).await.ok()?;
        let replaced = self.restore_meta("replaced").await.ok()?;
        // The incarnation an instance would use; `None`: it draws a fresh
        // one, so no file of it is under any record.
        let current = match blob_sweep::start(incarnation.as_deref(), replaced.as_deref()).ok()? {
            blob_sweep::Start::Use(i) => Some(i),
            blob_sweep::Start::Draw => None,
        };
        let judged = blob_sweep::judge(&listed.incarnation, current.as_deref());
        let (head, hold) = {
            let slot = self.replica()?.clone();
            let replica = slot.lock().await;
            (replica.head_generation(), replica.generation())
        };
        let sure = match judged {
            // Nothing is written: a fence above the delete's reset would
            // make the actor look written since, never removed as ended
            // (ADR 0054), and deleted again by idle expiry, with a new
            // record to judge, each time. While an earlier hold's upload
            // could still land above the reset, there is no answer yet.
            Judged::Deleted => {
                let settled = head == hold
                    || blob_sweep::settled(Some(head), hold.saturating_sub(1), quiet_for, quiet);
                settled && self.held.as_ref().is_some_and(Held::is_valid)
            }
            // It is the state only once this hold's own upload ends the
            // history: until then a late reset could still land.
            Judged::NotDeleted => {
                let by = self.upload_deadline().await;
                self.ends_the_history(by).await
            }
        };
        // Last, after the restore's verification and the fence: the
        // release writes the idle origin the record had (decision 8).
        if let (Some(origin), Some(h)) = (kept_origin, self.held.as_ref()) {
            h.lease().keep_idle_since(origin);
            cluster.note_judged(&self.address);
        }
        if !sure {
            return None;
        }
        if judged == Judged::NotDeleted {
            let blobs = self.blobs()?;
            match blobs.drop_record_if_listed(&listed).await {
                Ok(true) => crate::metrics::blob_sweep(blobs.labels(), "not_deleted"),
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "blob sweep: dropping a record failed");
                    crate::metrics::blob_sweep(blobs.labels(), "failed");
                }
            }
        }
        Some(Answer::Judged(judged))
    }
}

/// What a pass keeps of a listed record, by its key; forgotten once it is
/// listed no more.
pub(super) struct Kept {
    /// The version read: the body is read again only when the listing
    /// shows another.
    etag: Option<String>,
    record: blob_sweep::Record,
    /// Not judged before then (ms), and no place in a pass taken: it was
    /// found waiting ([`Answer::WaitsUntil`]).
    waits_until: u64,
    /// The log said that it is overdue, with files there.
    told: bool,
}

type Bodies = std::collections::HashMap<String, Kept>;

/// How long a refusal that lasts goes without being told again.
const TELL_AGAIN: Duration = Duration::from_secs(60 * 60);

/// Why the app's record format was not known, as the log was told: each
/// reason once in a lease epoch and then every [`TELL_AGAIN`], not every
/// pass.
#[derive(Debug, Default)]
pub(super) struct Told {
    epoch: u64,
    /// When each reason was told. The gate words a failure of the bucket by
    /// its kind, so there are few.
    at: std::collections::HashMap<String, tokio::time::Instant>,
}

impl Told {
    /// Whether to tell of `e`, met in lease epoch `epoch`; noted as told.
    fn news(&mut self, epoch: u64, e: &OwnershipError) -> bool {
        if self.epoch != epoch {
            self.epoch = epoch;
            self.at.clear();
        }
        self.at.retain(|_, at| at.elapsed() < TELL_AGAIN);
        let why = format!("{e:?}");
        if self.at.contains_key(&why) {
            return false;
        }
        self.at.insert(why, tokio::time::Instant::now());
        true
    }

    /// The format is known: a refusal after this is news.
    fn known(&mut self) {
        self.at.clear();
    }
}

/// Every pass period, while this node collects. Runs until the service is
/// dropped or stops.
pub(super) async fn sweep_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    let every = cluster.blob_sweep_every;
    let mut epochs_due = tokio::time::Instant::now() + cluster.blob_epochs_every;
    let mut bodies = Bodies::new();
    let mut told = Told::default();
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if !inner.blobs.on_a_bucket() || cluster.app_refusal().is_some() {
            continue;
        }
        // Every node takes the app's last count (section 7).
        match inner.blobs.read_usage().await {
            Ok(Some(count)) => inner.blobs.note_usage(&count),
            Ok(None) => {}
            Err(e) => tracing::warn!(error = %e, "reading the app's file count failed"),
        }
        if !cluster.collects_blob_sweeps() {
            continue;
        }
        pass(&inner, &cluster, &mut bodies, &mut told).await;
        if tokio::time::Instant::now() >= epochs_due {
            epochs_due = tokio::time::Instant::now() + cluster.blob_epochs_every;
            epochs_pass(&inner, &cluster).await;
            count_pass(&inner, &cluster).await;
        }
    }
}

/// One pass over the sweep records: one listing; a body read only for a
/// record old enough to act on whose version changed; then at most
/// [`PER_PASS`] records acted on, every removal judged first.
pub(super) async fn pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    bodies: &mut Bodies,
    told: &mut Told,
) {
    let blobs = Arc::clone(&inner.blobs);
    let Some(epoch) = blobs.epoch().map(str::to_owned) else {
        return;
    };
    let records = match blobs.records().await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(error = %e, "blob sweep: listing the sweep records failed");
            return;
        }
    };
    let ages = cluster.blob_sweep_ages;
    let now = now_ms();
    let listed: std::collections::HashSet<String> = records.iter().map(|l| l.key()).collect();
    bodies.retain(|k, _| listed.contains(k));
    let mut due = Vec::new();
    for l in records {
        let age = now.saturating_sub(l.modified_ms);
        // No state acts on a record younger than this: no read.
        if age <= ages.judge_after {
            continue;
        }
        let key = l.key();
        let record = match bodies.get(&key) {
            Some(kept) if kept.etag == l.etag => {
                if now < kept.waits_until {
                    continue;
                }
                kept.record.clone()
            }
            _ => match blobs.read_record(&l).await {
                Ok(Some(r)) => {
                    let kept = Kept {
                        etag: l.etag.clone(),
                        record: r.clone(),
                        waits_until: 0,
                        told: false,
                    };
                    bodies.insert(key, kept);
                    r
                }
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(error = %e, "blob sweep: reading a record failed");
                    continue;
                }
            },
        };
        // Another epoch's files go with it (the epochs pass); a record
        // whose name is not its key's is not acted on.
        if record.epoch != epoch || crate::blobs::keys::name_id(&record.name) != l.name_id {
            continue;
        }
        let action = blob_sweep::action_at(record.state, age, ages);
        if action != Action::Wait {
            due.push((l, record, action, age));
        }
        if due.len() >= cluster.blob_sweep_per_pass {
            break;
        }
    }
    // What a delete acknowledged by the bucket left nothing of needs no
    // judgement: an empty folder has no file to take from anyone, whatever
    // incarnation the actor is at. It is so for nearly every delete.
    let mut to_judge = Vec::new();
    for (l, record, action, age) in due {
        match blobs.left_at(&l).await {
            Ok(None) if action != Action::Judge => {
                let judged = Some(Judged::Deleted);
                let done = match blob_sweep::outcome(action, judged, age, ages) {
                    blob_sweep::Outcome::Sweep(Some(state)) => {
                        blobs
                            .write_record(&l.class, &record.name, &l.incarnation, state)
                            .await
                    }
                    _ => {
                        crate::metrics::blob_sweep(inner.blobs.labels(), "final");
                        blobs.drop_record_if_listed(&l).await.map(|_| ())
                    }
                };
                if let Err(e) = done {
                    not_done(inner, &l, &e);
                }
            }
            Ok(left) => to_judge.push((l, record, action, age, left)),
            Err(e) => not_done(inner, &l, &e),
        }
    }
    if to_judge.is_empty() {
        return;
    }
    // Asked here, not left to an acquisition: this node may have made none
    // since it started (#913). Once for the pass, since a gate that refuses
    // reads again each time. Without an answer no idle actor is judged.
    let heads = match cluster.records_heads().await {
        Ok(heads) => {
            told.known();
            Some(heads)
        }
        Err(e) => {
            let epoch = cluster.lease_epoch();
            if told.news(epoch, &e) {
                tracing::warn!(error = ?e, lease_epoch = epoch, "blob sweep: the app's record format is not known; no idle actor is judged until it is");
            }
            None
        }
    };
    for (l, record, action, age, left) in to_judge {
        // Without the recorded-head format a release begins the actor's
        // idle age again: it is taken only when files are at stake, which
        // happens once or twice for a delete (decision 8).
        let take = heads.is_some_and(|heads| heads || left.is_some());
        let judged = match judge_one(inner, &l.class, &record.name, &l, take).await {
            Some(Answer::Judged(judged)) => Some(judged),
            Some(Answer::WaitsUntil(until)) => {
                if let Some(kept) = bodies.get_mut(&l.key()) {
                    kept.waits_until = until;
                }
                None
            }
            None => None,
        };
        let done = match blob_sweep::outcome(action, judged, age, ages) {
            blob_sweep::Outcome::Skip | blob_sweep::Outcome::Drop => Ok(()),
            // Only the record names these files: kept, and tried again.
            blob_sweep::Outcome::AgeOut if let Some(folder) = left => {
                if let Some(kept) = bodies.get_mut(&l.key()) {
                    kept.waits_until = now.saturating_add(ages.quiet);
                    if !std::mem::replace(&mut kept.told, true) {
                        crate::metrics::blob_sweep(inner.blobs.labels(), "aged_out");
                        tracing::warn!(class = %l.class, folder, "blob sweep: files of an actor that may be deleted are still there after 25 hours, since the actor could not be read (another node holds it, its class is not deployed, or the bucket refused); the check is made again every half hour");
                    }
                }
                Ok(())
            }
            blob_sweep::Outcome::AgeOut => blobs.drop_record_if_listed(&l).await.map(|_| ()),
            blob_sweep::Outcome::Sweep(then) => {
                match blobs
                    .remove_incarnation(&l.class, &l.name_id, &l.incarnation)
                    .await
                {
                    Ok(_) => match then {
                        Some(state) => {
                            crate::metrics::blob_sweep(inner.blobs.labels(), "swept");
                            blobs
                                .write_record(&l.class, &record.name, &l.incarnation, state)
                                .await
                        }
                        None => {
                            crate::metrics::blob_sweep(inner.blobs.labels(), "final");
                            blobs.drop_record(&l).await
                        }
                    },
                    Err(e) => Err(e),
                }
            }
        };
        if let Err(e) = done {
            // The bucket refused: not again every minute.
            if let Some(kept) = bodies.get_mut(&l.key()) {
                kept.waits_until = now.saturating_add(ages.quiet);
            }
            not_done(inner, &l, &e);
        }
    }
}

fn not_done(inner: &ServiceInner, l: &crate::blobs::sweep::Listed, e: &str) {
    crate::metrics::blob_sweep(inner.blobs.labels(), "failed");
    tracing::warn!(class = %l.class, error = %e, "blob sweep: a record was not acted on; it is tried again within about half an hour");
}

/// A record's judging job, in the actor's mailbox.
async fn judge_one(
    inner: &Arc<ServiceInner>,
    class: &str,
    name: &str,
    listed: &crate::blobs::sweep::Listed,
    take: bool,
) -> Option<Answer> {
    let address = ActorAddress::new(&inner.tenant, class, name).ok()?;
    if !read(&inner.classes).contains_key(class) {
        return None;
    }
    let listed = listed.clone();
    let resident = inner.mailboxes.contains(&address);
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.judge_files(listed, take))
            });
    let judged = match tokio::time::timeout(JUDGE_WAIT, job).await {
        Ok(Ok(j)) => j,
        _ => None,
    };
    // A hold the job took is given back; an actor resident before is left.
    if !resident {
        inner.mailboxes.hibernate(&address);
    }
    judged
}

/// The hourly count of the app's files, written for every node, by the
/// node that collects: only while its epoch is still the app's.
async fn count_pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>) {
    let blobs = Arc::clone(&inner.blobs);
    let root = cluster.state_root();
    match blobs
        .fresh_epoch(root.prefix(), root.tenant(), root.app())
        .await
    {
        Ok(fresh) if Some(fresh.as_str()) == blobs.epoch() => {}
        _ => return,
    }
    match blobs.count().await {
        Ok(count) => {
            if let Err(e) = blobs.publish_usage(&count).await {
                tracing::warn!(error = %e, "writing the app's file count failed");
            }
            blobs.note_usage(&count);
        }
        Err(e) => tracing::warn!(error = %e, "counting the app's files failed"),
    }
}

/// On a node without a bucket: counts the app's files at start, then every
/// `every`. Runs until the service is dropped.
pub(super) async fn disk_count_loop(service: std::sync::Weak<ServiceInner>, every: Duration) {
    loop {
        {
            let Some(inner) = service.upgrade() else {
                return;
            };
            if inner.mailboxes.is_closed() {
                return;
            }
            match inner.blobs.count().await {
                Ok(count) => inner.blobs.note_usage(&count),
                Err(e) => tracing::debug!(error = %e, "counting the app's files failed"),
            }
        }
        tokio::time::sleep(every).await;
    }
}

/// Removes the files of every epoch other than the app's own, once the
/// markers, read again, still give this runtime's epoch: a runtime that
/// started before a re-creation or an in-place restore removes nothing.
pub(super) async fn epochs_pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>) {
    let blobs = Arc::clone(&inner.blobs);
    let Some(epoch) = blobs.epoch().map(str::to_owned) else {
        return;
    };
    let root = cluster.state_root();
    let fresh = match blobs
        .fresh_epoch(root.prefix(), root.tenant(), root.app())
        .await
    {
        Ok(e) => e,
        Err(e) => {
            tracing::warn!(error = %e, "blob sweep: reading the app's markers failed; no epoch removed");
            return;
        }
    };
    if fresh != epoch || !cluster.lease_valid_now() {
        return;
    }
    let others = match blobs.other_epochs().await {
        Ok(o) => o,
        Err(e) => {
            tracing::warn!(error = %e, "blob sweep: listing the epochs failed");
            return;
        }
    };
    for other in others {
        if !cluster.lease_valid_now() {
            return;
        }
        match blobs.remove_epoch(&other).await {
            Ok(n) if n > 0 => {
                crate::metrics::blob_sweep(blobs.labels(), "old_epoch");
                tracing::info!(epoch = %other, removed = n, "removed the files of an earlier epoch of the app")
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(epoch = %other, error = %e, "removing an earlier epoch's files failed")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_refusal_that_lasts_is_told_once_an_epoch_and_then_once_an_hour() {
        let mut told = Told::default();
        let bucket = |kind: &str| OwnershipError::Unavailable(format!("the setting: {kind}"));
        let older = |node: &str| OwnershipError::Refused(format!("live nodes ({node})"));
        assert!(told.news(1, &bucket("no answer")));
        assert!(!told.news(1, &bucket("no answer")), "the same, told");
        // A reason is never hidden behind another, nor told again because
        // the two alternate.
        assert!(told.news(1, &bucket("permission denied")));
        assert!(!told.news(1, &bucket("no answer")));
        assert!(!told.news(1, &bucket("permission denied")));
        assert!(told.news(2, &bucket("no answer")), "another epoch");
        assert!(told.news(2, &older("x")), "another answer");
        assert!(told.news(2, &older("x, y")), "another node");
        // Every minute for as long as an epoch lasts: once an hour.
        let mut again = 0;
        for _ in 0..180 {
            tokio::time::advance(Duration::from_secs(60)).await;
            again += u32::from(told.news(2, &older("x, y")));
        }
        assert_eq!(again, 3);
        told.known();
        assert!(told.news(2, &older("x, y")), "known in between");
    }
}
