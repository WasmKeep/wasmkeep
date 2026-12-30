//! This node's lease (ADR 0020): the heartbeat object `nodes/<id>`, written
//! conditionally on a task of its own, never waiting for the heartbeat
//! listing, the cluster secret or `control/`.

use wasmkeep_cluster::lease::Version;
use wasmkeep_cluster::node_lease::{NodeLease, NodeLeaseError, NotNewer, Renewals};

use super::*;

/// How long a clean stop goes on trying the `released` write after its
/// first attempt timeout.
const RELEASE_RETRIES: Duration = Duration::from_secs(1);
/// Between two tries of the `released` write.
const RELEASE_RETRY_WAIT: Duration = Duration::from_millis(100);
/// The tries end this long before the stop's limit.
const RELEASE_STOP_MARGIN: Duration = Duration::from_millis(250);
/// The shortest try worth making.
const RELEASE_SHORTEST: Duration = Duration::from_millis(200);

/// Marks the lease task finished when dropped, whatever the way out.
struct Finished(std::sync::Weak<Cluster>);

impl Drop for Finished {
    fn drop(&mut self) {
        if let Some(c) = self.0.upgrade() {
            // Whatever the way out, no hold acts on it any more.
            c.invalidate_node_lease(false);
            c.lease_done.send_replace(true);
        }
    }
}

/// When the node lease is renewed ([`Renewals`]): a spacing of at most a
/// heartbeat period and a quarter of `ttl - safety` (2 s with the
/// defaults) after the last acknowledged write, each renewal bounded by a
/// quarter of `ttl - safety` (2 s), so one that times out leaves room for
/// another whole one before the lease runs out (ADR 0020, section 5,
/// amendment of 2026-11-27).
pub(super) fn renewals(heartbeat: Duration, lease: &LeaseConfig) -> Renewals {
    Renewals::new(
        lease,
        u64::try_from(heartbeat.as_millis()).unwrap_or(u64::MAX),
    )
}

/// The spacing of [`renewals`]: how long after the last acknowledged lease
/// write the next is sent, and between two tries of the first write.
pub(super) fn lease_every(heartbeat: Duration, lease: &LeaseConfig) -> Duration {
    Duration::from_millis(renewals(heartbeat, lease).spacing_ms)
}

/// How long one lease write may take: a third of `ttl - safety` (2.7 s with
/// the defaults), so three attempts fit in the lease's validity.
pub(crate) fn lease_attempt(lease: &LeaseConfig) -> Duration {
    Duration::from_millis(lease.ttl_ms().saturating_sub(lease.safety_ms()) / 3)
}

/// How long one read of a peer's heartbeat may take (ADR 0020, amendment
/// of 2026-11-20): the lease attempt (2.67 s with the defaults), at most a
/// heartbeat period but never under 1 s. Within the horizon of three
/// periods plus the skew, a read issued that long before a peer's trust
/// ends still renews it when that peer's own write took up to the lease
/// attempt: 3 s of period, 2.67 s of write and 2.67 s of read fit in 10 s
/// less the 1 s of skew.
pub(crate) fn heartbeat_read_attempt(heartbeat: Duration, lease: &LeaseConfig) -> Duration {
    lease_attempt(lease).min(heartbeat.max(Duration::from_secs(1)))
}

/// Checks the bucket and this node id, writes the node lease's first
/// `live` write, then renews it as [`renewals`] says, from the last
/// acknowledged write, until it is lost or a clean stop asks for its
/// release.
pub(super) async fn node_lease_loop(cluster: std::sync::Weak<Cluster>) {
    let _finished = Finished(cluster.clone());
    let Some(c) = cluster.upgrade() else {
        return;
    };
    let mut stop = c.lease_stop.subscribe();
    let mut lease = NodeLease::new(
        c.control_keys.clone(),
        SystemClock,
        c.node_key(),
        c.membership.instance().unwrap_or_default().to_owned(),
        c.lease_config,
    );
    // A clean stop asked during the start check writes nothing; one asked
    // once the first write was sent releases it.
    let Some(floor) = c.start_node_lease(&mut lease, &mut stop).await else {
        return;
    };
    if *stop.borrow() {
        c.release_node_lease(&mut lease).await;
        return;
    }
    let mut from_below = c.began_over(floor);
    let renewals = c.renewals;
    // A raised pool claim asks for a write now (ADR 0055, section 4).
    let claims_write = Arc::clone(&c.claims_write);
    drop(c);
    // When (this node's clock, ms) the next renewal is due, made an
    // instant of the runtime's: one already due goes at once. The runtime's
    // clock is read first: standing still between the two makes a renewal
    // early, never late (a wait for another's lease needs the other order).
    let at = |due_ms: u64| {
        tokio::time::Instant::now() + Duration::from_millis(due_ms.saturating_sub(now_ms()))
    };
    // The first renewal a spacing after the first write. One the floor's
    // read pushed past its time is sent at once.
    let mut next = at(renewals.next_ms(lease.written_at_ms(), now_ms(), now_ms(), false));
    // The upgrade floor, read again now that this node is live: a floor
    // written during the start check (when no listing could see this node)
    // stops it before it serves. Refused only on an answer; without one
    // the node stays checking (no acquisition waits less), its lease
    // renewed each period, and the floor is read again after each renewal.
    // A node that began over a floor far below raises it here first (`from_below`).
    let mut floor_read = false;
    // Whether the write before this one brought no newer date.
    let mut failed_before = false;
    loop {
        if !floor_read {
            let Some(c) = cluster.upgrade() else {
                return;
            };
            // Never past a renewal that is due: the read is dropped, made
            // again after the renewal.
            let read = tokio::select! {
                read = c.floor_once_live(&mut from_below) => Some(Some(read)),
                _ = stop.wait_for(|s| *s) => None,
                () = tokio::time::sleep_until(next) => Some(None),
            };
            match read {
                // A clean stop meanwhile: release what was written.
                None => {
                    c.release_node_lease(&mut lease).await;
                    return;
                }
                Some(None) => {}
                Some(Some(Err(why))) => {
                    tracing::error!("{why}");
                    // It held nothing: acquisitions wait for the verdict.
                    c.release_node_lease(&mut lease).await;
                    c.identity.send_replace(Identity::VersionSkew(why));
                    return;
                }
                Some(Some(Ok(read))) => match read {
                    super::identity::FloorRead::Allowed(_) => {
                        floor_read = true;
                        // A verdict reached meanwhile (a twin found by the
                        // listing) stands: Unique only over Checking.
                        let unique = c.identity.send_if_modified(|s| {
                            let checking = *s == Identity::Checking;
                            if checking {
                                *s = Identity::Unique;
                            }
                            checking
                        });
                        if !unique || c.identity_taken() {
                            c.invalidate_node_lease(false);
                            return;
                        }
                        tracing::info!("{}", super::identity::checked_message(&c.node_id));
                    }
                    super::identity::FloorRead::Refused(why) => {
                        tracing::error!("{why}");
                        // It held nothing: acquisitions wait for the verdict.
                        c.release_node_lease(&mut lease).await;
                        c.identity.send_replace(Identity::BelowFloor(why));
                        return;
                    }
                    super::identity::FloorRead::NoAnswer(e) => {
                        tracing::warn!(error = %e, "reading the app's upgrade floor, or raising it, after the first lease write failed; renewing the lease and trying again");
                    }
                },
            }
        }
        let asked = tokio::select! {
            () = tokio::time::sleep_until(next) => false,
            () = claims_write.notified() => false,
            _ = stop.wait_for(|s| *s) => true,
        };
        let Some(c) = cluster.upgrade() else {
            return;
        };
        if asked {
            c.release_node_lease(&mut lease).await;
            return;
        }
        // Another process found running with this node id by the listing.
        if c.identity_taken() {
            c.invalidate_node_lease(false);
            return;
        }
        c.witness_beat().await;
        let (payload, claims) = c.membership.lease_payload_numbered();
        lease.set_payload(payload);
        let sent_ms = now_ms();
        // A clean stop asked while the write is in flight makes the lease
        // locally invalid at once, lets the write finish (it is not
        // aborted, and gives the version `released` conditions on), and
        // publishes nothing from it (ADR 0020, section 4).
        let mut stopping = false;
        let sent = std::time::Instant::now();
        let attempt = {
            let limit =
                Duration::from_millis(renewals.attempt_for(lease.valid_until_ms(), sent_ms));
            let attempt = tokio::time::timeout(limit, lease.renew());
            tokio::pin!(attempt);
            tokio::select! {
                biased;
                done = &mut attempt => done,
                () = async { let _ = stop.wait_for(|s| *s).await; } => {
                    c.invalidate_node_lease(false);
                    stopping = true;
                    attempt.await
                }
            }
        };
        if stopping {
            c.release_node_lease(&mut lease).await;
            return;
        }
        // The writer's side of how late peers see this heartbeat; a write
        // that timed out counts at the attempt.
        crate::metrics::METRICS
            .node_lease_write_ms
            .observe(sent.elapsed());
        // The next one from the last acknowledged write's date: a spacing
        // after it, at once after an adopted older write of this process
        // or a timeout, soon after a quick error.
        next = at(renewals.next_ms(
            lease.written_at_ms(),
            sent_ms,
            now_ms(),
            !matches!(attempt, Ok(Ok(()))),
        ));
        match attempt {
            Ok(Ok(())) => {
                failed_before = false;
                if lease.adopted() {
                    count_conflict("landed");
                    tracing::info!(
                        written_at_ms = lease.written_at_ms(),
                        "an earlier write of the node lease had landed without its answer; the \
                         lease counts from that write's date"
                    );
                }
                c.node_lease_written(&lease);
                // The claims this write carried are on the lease.
                c.claims_acked.send_if_modified(|n| {
                    let later = claims > *n;
                    if later {
                        *n = claims;
                    }
                    later
                });
            }
            Ok(Err(NodeLeaseError::Lost(cause))) => {
                c.node_lease_lost(cause);
                return;
            }
            // Refused, and nothing newer to be seen: the lease lasts no
            // longer than before, and the next write tells more. One such
            // refusal over an unchanged object costs a retry and nothing
            // else: a failure only when the write before it failed too.
            Ok(Err(e @ NodeLeaseError::NotNewer(found))) => {
                c.publish_validity(&lease);
                let unchanged = found == NotNewer::Unchanged;
                count_conflict(if unchanged { "unchanged" } else { "older" });
                if unchanged && !failed_before {
                    tracing::info!(reason = %e, "a write of the node lease was refused; retrying");
                } else {
                    crate::metrics::inc(&crate::metrics::METRICS.node_lease_failures);
                    tracing::warn!(error = %e, "writing the node lease failed; retrying");
                }
                failed_before = true;
            }
            Ok(Err(e @ NodeLeaseError::Unavailable(_))) => {
                failed_before = true;
                crate::metrics::inc(&crate::metrics::METRICS.node_lease_failures);
                c.publish_validity(&lease);
                tracing::warn!(error = %e, "writing the node lease failed; retrying");
            }
            // Cancelled in flight: it may still land. The next write's
            // condition then fails, and its re-read adopts it.
            Err(_) => {
                failed_before = true;
                crate::metrics::inc(&crate::metrics::METRICS.node_lease_failures);
                c.publish_validity(&lease);
                tracing::warn!("writing the node lease timed out; retrying");
            }
        }
    }
}

/// A lease write whose condition failed over this process's own lease, by
/// what the re-read found.
fn count_conflict(found: &'static str) {
    crate::metrics::inc(
        &crate::metrics::METRICS
            .node_lease_conflicts
            .get(&[("found", found)]),
    );
}

impl Cluster {
    /// The bucket check, the upgrade floor, the start check, then the
    /// first write (the floor is read again once it landed, in
    /// [`node_lease_loop`]). A first
    /// write that fails its condition goes back to the start check (ADR
    /// 0020, section 1): a peer may have fenced a stopped predecessor
    /// meanwhile, or a twin started. It keeps this process's instance, so
    /// a first write whose condition failed after a try that got no answer
    /// stops the start (that try may have landed and been fenced or
    /// replaced since), and so does a check that reads a fence of that
    /// instance: an instance never writes `live` after its own end while
    /// its fence stays (ADR 0020, amendment of 2026-11-29), and `wasmkeep
    /// serve` exits, for a new process with a new instance. The upgrade floor
    /// that the checks went by; `None` if
    /// this node must not run (the verdict is published), or if `stop` was
    /// asked during the checks (nothing written). A stop asked once the
    /// first write was sent does not cut it: `Some` once it landed, and
    /// the caller releases it.
    async fn start_node_lease(
        &self,
        lease: &mut NodeLease<ObjectStoreBucket, SystemClock>,
        stop: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Option<Option<wasmkeep_cluster::app_format::floor::Minor>> {
        // A clean stop during the checks ends the start, nothing written.
        // The first write, once sent, is seen through rather than cut: an
        // answer cut short could leave a live lease that no stop releases.
        // The caller then releases what it wrote.
        let checks = async {
            if let Some(why) = self.check_bucket().await {
                tracing::error!("{why}");
                self.identity.send_replace(Identity::Refused(why));
                return None;
            }
            // Before any write: a binary below the app's upgrade floor never
            // writes a lease, so it never holds or serves anything.
            let floor = match self.check_floor().await {
                Ok(floor) => floor,
                Err(why) => {
                    tracing::error!("{why}");
                    self.identity.send_replace(Identity::BelowFloor(why));
                    return None;
                }
            };
            // Then the generation floor (ADR 0045, as built in 0.11): a node
            // that reads no per-actor marker never serves an app that may have
            // some left.
            if let Err(why) = self.check_markers().await {
                tracing::error!("{why}");
                self.identity.send_replace(Identity::MarkersLeft(why));
                return None;
            }
            if let Err(why) = self.read_restored_to().await {
                tracing::error!("{why}");
                self.identity.send_replace(Identity::NoRestoreMark(why));
                return None;
            }
            Some(floor)
        };
        let floor = tokio::select! {
            biased;
            _ = stop.wait_for(|s| *s) => None,
            floor = checks => floor,
        };
        let floor = floor?;
        loop {
            let checks = async {
                // The skew and identity checks watch unreadable objects too.
                let (versions, checked) =
                    tokio::join!(self.version_guard(floor), self.check_identity());
                // A live node this version cannot run beside (ADR 0043,
                // section 5): this node writes no lease.
                let listed = match versions {
                    Ok(listed) => listed,
                    Err(why) => {
                        tracing::error!("{why}");
                        self.identity.send_replace(Identity::VersionSkew(why));
                        return None;
                    }
                };
                let expected = match checked {
                    (Identity::Unique, expected, replaced) => {
                        // The app's start opens the witness store beside this
                        // check, which takes no time at all for a node that was
                        // away for long.
                        if !self.witness_open().await {
                            return None;
                        }
                        // The nodes listed again, right before the write.
                        if let Some(why) = self.version_recheck(floor, &listed.0, listed.1).await {
                            tracing::error!("{why}");
                            self.identity.send_replace(Identity::VersionSkew(why));
                            return None;
                        }
                        // The witness's disk, by the lease that the write
                        // replaces: after it nothing would tell an older copy.
                        if let Err(why) = self.compare_witness().await {
                            tracing::error!("{why}");
                            self.identity.send_replace(Identity::WitnessDisk(why));
                            return None;
                        }
                        // Before the write: the twin check reads it only once
                        // a write landed, and that write is this one, made
                        // over this version (a failed one comes back here).
                        *self.replaced.lock().unwrap_or_else(|p| p.into_inner()) = replaced;
                        expected
                    }
                    (verdict, _, _) => {
                        if let Identity::Taken(_, why) = &verdict {
                            tracing::error!("{why}");
                        }
                        self.identity.send_replace(verdict);
                        return None;
                    }
                };
                Some(expected)
            };
            let expected = tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => None,
                expected = checks => expected,
            };
            let expected = expected?;
            match self.first_write(lease, expected.as_ref(), stop).await {
                Ok(true) => return Some(floor),
                Ok(false) => return None,
                Err(None) => {}
                // A try that got no answer may have landed, and the object
                // changed after it: this instance never writes its lease
                // again (ADR 0020, amendment of 2026-11-29).
                Err(Some(cause)) => {
                    let verdict = Stopped::of(cause).identity(&format!(
                        "node {}'s first lease write got no answer, and a later try found the \
                         object changed: the unanswered write may have landed and been replaced \
                         since, so this instance never writes its lease again: start the node \
                         again (the next process has an instance of its own)",
                        self.node_id
                    ));
                    if let Identity::Taken(_, why) = &verdict {
                        tracing::error!("{why}");
                    }
                    self.identity.send_replace(verdict);
                    return None;
                }
            }
            tracing::warn!(
                "this node's first lease write found the object changed; checking the node id again"
            );
        }
    }

    /// This node's lease object: `nodes/<id>`.
    pub(crate) fn node_key(&self) -> String {
        format!("{NODES_PREFIX}{}", self.node_id)
    }

    /// The first `live` write after the start check, retried while the
    /// bucket does not answer. `Err` if its condition failed and the re-read
    /// did not show this process's own write: `Err(None)` on the first try
    /// (the start check runs again), `Err(Some(cause))` after a try that got
    /// no answer, which may have landed and been ended or replaced since
    /// (the start stops).
    ///
    /// A clean stop (`stop`) does not cut a try in flight. Once it is
    /// asked, a try that got no answer is followed by one more, at once, to
    /// learn whether it landed (`Ok(true)`: the caller releases it), and
    /// then no more: `Ok(false)`, the lease possibly live, freed by a fence.
    /// The stop's limit ([`Self::node_lease_stop_limit`]) covers those two
    /// tries and the release after them. A stop asked before the first try
    /// sends nothing, and a write acknowledged under a stop publishes no
    /// validity.
    pub(super) async fn first_write(
        &self,
        lease: &mut NodeLease<ObjectStoreBucket, SystemClock>,
        expected: Option<&Version>,
        stop: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<bool, Option<wasmkeep_cluster::node_lease::LostCause>> {
        let mut unanswered = false;
        let mut stopping = false;
        loop {
            if !unanswered && *stop.borrow() {
                return Ok(false);
            }
            self.witness_beat().await;
            lease.set_payload(self.membership.lease_payload());
            // Bounded as a renewal: a first write slower than that leaves
            // the next renewal too little of the lease.
            let attempt = Duration::from_millis(self.renewals.attempt_ms);
            match tokio::time::timeout(attempt, lease.start(expected)).await {
                Ok(Ok(())) => {
                    self.witness_began();
                    // Under a stop it is released at once: nothing may act
                    // on it meanwhile (section 4 of ADR 0020).
                    if !*stop.borrow() {
                        self.node_lease_written(lease);
                    }
                    return Ok(true);
                }
                Ok(Err(NodeLeaseError::Lost(cause))) => {
                    return Err(unanswered.then_some(cause));
                }
                Ok(Err(e @ (NodeLeaseError::Unavailable(_) | NodeLeaseError::NotNewer(_)))) => {
                    unanswered = true;
                    crate::metrics::inc(&crate::metrics::METRICS.node_lease_failures);
                    tracing::warn!(error = %e, "writing the node lease failed; retrying before starting");
                }
                Err(_) => {
                    unanswered = true;
                    crate::metrics::inc(&crate::metrics::METRICS.node_lease_failures);
                    tracing::warn!("writing the node lease timed out; retrying before starting");
                }
            }
            if stopping {
                tracing::warn!(
                    "stopping while the node lease's first write gets no answer: it may have \
                     landed and stay live, so peers free this node only by fencing it (ttl plus \
                     grace after that write)"
                );
                return Ok(false);
            }
            stopping = tokio::select! {
                biased;
                _ = stop.wait_for(|s| *s) => true,
                () = tokio::time::sleep(self.lease_every) => false,
            };
        }
    }

    /// A lease write reached the bucket.
    fn node_lease_written(&self, lease: &NodeLease<ObjectStoreBucket, SystemClock>) {
        crate::metrics::inc(&crate::metrics::METRICS.node_lease_writes);
        self.publish_validity(lease);
        if self.node_lease_valid() {
            self.lease_valid_again();
        }
        self.heartbeat_reached_bucket(now_ms());
    }

    /// Publishes until when this node's lease is valid. If it had run out
    /// since the last write (the bucket unreachable for longer than `ttl -
    /// safety`, no conflict seen), every hold ends first, each into the
    /// pending releases, and none is valid again (ADR 0020, section 1):
    /// the actors are acquired afresh, at new generations.
    fn publish_validity(&self, lease: &NodeLease<ObjectStoreBucket, SystemClock>) {
        // Not valid until now (the first write, or a lapse: a node paused or
        // cut off): a node following its app checks for its tombstone again
        // before it acquires (ADR 0028). Re-armed before the new validity,
        // and its epoch, are published.
        // The write that this is about was acknowledged before.
        let now = std::time::Instant::now();
        let back = !self.validity.valid();
        if back {
            self.rearm_app_check();
        }
        let lapsed = self.validity.publish(lease.valid_until());
        if back || lapsed {
            // Also if it ran out between the two questions. Until this is written nothing is of
            // the new epoch: it names its own.
            let since = Some((self.validity.epoch(), now));
            *self.lease_since.lock().unwrap_or_else(|p| p.into_inner()) = since;
        }
        if lapsed {
            tracing::warn!("this node's lease ran out: every actor it held is released");
            self.end_holds_after_lapse();
        }
    }

    /// The lease had run out: runs [`Cluster::on_lease_lapse`]'s hook (the
    /// service's WebSockets close), then ends every hold into the pending
    /// releases.
    pub(super) fn end_holds_after_lapse(&self) {
        if let Some(hook) = self.lapse_hook.get() {
            hook();
        }
        self.pending.end_all(true);
        // No armed idle-pass continuation outlives a lapse (ADR 0042): a
        // release retried in the background lands, if at all, under
        // another epoch. One already queued stays; its pass's version
        // check drops it if the record changed.
        self.idle_passes.end_all_armed();
    }

    /// Makes this node's lease invalid here at once: every hold ends (as
    /// pending releases if `release`; dropped otherwise, since a lost lease
    /// and a clean stop's `released` free the records), and none is valid
    /// again.
    pub(super) fn invalidate_node_lease(&self, release: bool) {
        self.validity.invalidate();
        self.pending.end_all(release);
        self.idle_passes.end_all_armed();
    }

    /// Another writer replaced this node's lease object: a twin, a peer's
    /// or an operator's fence, or a deletion. This process stops at once
    /// (ADR 0020, section 1), through the same path as a twin found by the
    /// listing: holds dropped without releasing, `wasmkeep serve` exits.
    pub(super) fn node_lease_lost(&self, cause: wasmkeep_cluster::node_lease::LostCause) {
        let stopped = Stopped::of(cause);
        let then = match stopped {
            Stopped::Fenced => {
                "a peer fenced it after it stopped renewing, or an operator ran `wasmkeep cluster \
                 fence`; its actors are free once ttl plus grace passed, and a restart takes \
                 them back"
            }
            Stopped::Deleted => {
                "the object was removed; this process stops, and a restart writes it again"
            }
            Stopped::Released => "another process stopped cleanly under this id",
            Stopped::NotHeld => "this process held no lease to write",
            Stopped::Forgotten => {
                "`wasmkeep cluster forget` replaced it with its mark; this process stops, and \
                 a restart writes it again once that command is done"
            }
            Stopped::Twin | Stopped::WrittenAtStart | Stopped::Unreadable => {
                "this one stops and the other goes on; give each node an id of its own"
            }
        };
        let verdict = stopped.identity(&format!(
            "this node's lease ({}) was replaced by another writer: {then}",
            self.node_key()
        ));
        // Why first: whoever sees the lease end counts what it gives up by this, and a
        // stop that begins in between releases nothing (`tenure::Releases::once`).
        self.identity.send_replace(verdict.clone());
        self.invalidate_node_lease(false);
        if let Identity::Taken(_, why) = &verdict {
            tracing::error!("{why}");
        }
    }

    /// A clean stop's last write: the node lease made locally invalid
    /// first, then written `released` (ADR 0020, section 4), so the next
    /// process with this id, and peers, need not wait for a fence. A write
    /// that fails is tried again, for one attempt timeout and a second
    /// more (within [`Self::node_lease_stop_limit`]).
    async fn release_node_lease(&self, lease: &mut NodeLease<ObjectStoreBucket, SystemClock>) {
        // Locally invalid on the whole node first: uploads still in flight
        // return late, and the lost-lease cut ends any event still running
        // (ADR 0020, section 4). The `released` write frees what is left.
        self.invalidate_node_lease(false);
        if self.identity_taken() {
            return;
        }
        // Ends short of the stop's limit, so the last try's outcome is known
        // before the limit passes (and the stop reports it truly).
        let deadline = tokio::time::Instant::now() + self.lease_attempt + RELEASE_RETRIES
            - RELEASE_STOP_MARGIN;
        self.witness_beat().await;
        let mut payload = self.membership.lease_payload();
        if self
            .stopped_complete
            .load(std::sync::atomic::Ordering::Acquire)
            && let Some(instance) = self.membership.instance()
        {
            payload = wasmkeep_cluster::node_lease::stopped_complete(&payload, instance);
        }
        lease.set_payload(payload);
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let error =
                match tokio::time::timeout(self.lease_attempt.min(left), lease.release()).await {
                    Ok(Ok(())) => {
                        tracing::info!("node lease released");
                        return;
                    }
                    Ok(Err(e)) => format!("{e:?}"),
                    Err(_) => "timed out".to_owned(),
                };
            // No try shorter than RELEASE_SHORTEST: it would be cut before
            // its answer, and could still land.
            if tokio::time::Instant::now() + RELEASE_RETRY_WAIT + RELEASE_SHORTEST >= deadline {
                tracing::warn!(
                    error = %error,
                    "releasing the node lease failed: it stays live, so peers free its actors \
                     only by fencing it (ttl plus grace after its last write), and a process \
                     restarted under this id waits ttl plus grace before it serves"
                );
                return;
            }
            tracing::info!(error = %error, "releasing the node lease failed; trying again");
            tokio::time::sleep(RELEASE_RETRY_WAIT).await;
        }
    }

    /// Whether this node's lease is valid now.
    pub(crate) fn node_lease_valid(&self) -> bool {
        self.validity.valid()
    }

    /// How long a clean stop waits for the `released` write: what is in
    /// flight finishes first (it is not aborted), then the release, tried
    /// for one attempt timeout and [`RELEASE_RETRIES`] more. In flight: a
    /// renewal (one attempt timeout), or, during the start, a first write
    /// that got no answer and the one more try a stop allows
    /// ([`Self::first_write`]: two renewal attempts). Before either, the
    /// witness's beat, on a slow disk ([`super::witness::BEAT_WAIT`]).
    pub(crate) fn node_lease_stop_limit(&self) -> Duration {
        let first_write = Duration::from_millis(self.renewals.attempt_ms) * 2;
        let in_flight = self.lease_attempt.max(first_write) + super::witness::BEAT_WAIT;
        in_flight + self.lease_attempt + RELEASE_RETRIES
    }

    /// A clean stop, after the actors' releases: stops the lease task and
    /// writes the node lease `released`. Waits up to `limit`.
    pub(crate) async fn stop_node_lease(&self, limit: Duration) -> bool {
        self.lease_stop.send_replace(true);
        let mut done = self.lease_done.subscribe();
        tokio::time::timeout(limit, done.wait_for(|d| *d))
            .await
            .is_ok()
    }
}
