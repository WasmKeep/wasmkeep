//! Alarm events and the bucket's alarm index (ADR 0009): delivering an
//! alarm, keeping the index in line with the committed alarm (R1 to R3),
//! clearing stale entries behind a fence, and the sweep.

use super::timing::Delivered;
use super::*;

/// After a failed alarm hand-off, how soon this node tries again (ms).
const HANDOFF_RETRY_MS: u64 = 500;

impl ActorState {
    /// An alarm came due: run `on-alarm` if the committed alarm is still due.
    /// Cleared only on success (unless the handler set a new one); failures
    /// retry with exponential backoff, so delivery is at least once.
    ///
    /// `hint` is the time the alarm was registered for on this node (from an
    /// event, the startup scan, a retry or the bucket's index: `swept`); the
    /// committed alarm in the database decides what runs.
    /// `apart`: nobody held the actor at the route read and no node handed
    /// this alarm here ([`Self::ensure_owner_with`]).
    pub(super) async fn alarm(&mut self, hint: u64, swept: bool, apart: bool) {
        let mut trace = crate::traces::Span::child("event");
        if trace.recording() {
            trace.attribute("tenant", self.address.tenant().to_owned());
            trace.attribute("app", self.app_name.to_string());
            if let Some(cluster) = &self.cluster {
                trace.attribute("node", cluster.node_id.clone());
            }
            trace.attribute("class", self.address.class().to_owned());
            trace.attribute("actor", self.address.name().to_owned());
            trace.attribute("kind", "alarm");
            trace.attribute("woken", self.live.is_none());
            trace.attribute(
                "mailbox_wait_seconds",
                self.timing
                    .mailbox_wait_nanos
                    .load(std::sync::atomic::Ordering::Relaxed) as f64
                    / 1e9,
            );
            trace.attribute("outcome", "not_run");
        }
        trace.run(async {
        self.chain = Arc::from(Vec::new());
        // The event runs on the class it takes now (ADR 0013).
        if let Err(e) = self.refresh_class().await {
            // Nothing to run it; it stays in the database (and the
            // bucket's index), for a deploy that brings the class back.
            tracing::info!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "alarm: class no longer served");
            self.alarms.clear(self.address.clone());
            self.timing.delivered(Delivered::Deferred);
            return;
        }
        // An entry for an actor of which nothing is left: no acquisition,
        // which would write its ownership record again at every try.
        if swept && self.nothing_left(hint).await {
            self.timing.delivered(Delivered::Stale);
            return;
        }
        // This node's own wake-up: an actor kept apart from a companion
        // held here is handed to a peer as a drain hands it (ADR 0041,
        // amendment of 2026-11-22).
        match self.ensure_owner_with(None, apart).await {
            Ok(()) => {}
            // Another node owns the actor: it fires the alarm (it is in the
            // owner's committed state and the bucket's index).
            Err(OwnershipError::NotOwner { owner, .. }) => {
                tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %owner, "alarm: not the owner");
                self.timing.delivered(Delivered::Deferred);
                return;
            }
            // This node is draining (ADR 0014), holds the actor's
            // companion (ADR 0041, amendment of 2026-11-22), or is not a
            // spread edge's choice (ADR 0040, amendment of 2026-11-22): the chosen
            // peer arms the alarm and fires it, from its own timer. If it does not take
            // it, this node's timer tries again soon: then another peer, or
            // with none left, this node claims.
            Err(OwnershipError::Elsewhere { peer }) => {
                self.timing.delivered(Delivered::Deferred);
                let Some(cluster) = self.cluster.clone() else {
                    return;
                };
                // The actor's peer may fire no alarms: then another does.
                let Some(peer) = cluster.alarm_peer(&self.address, &peer) else {
                    self.alarms.set_if_earlier(
                        self.address.clone(),
                        now_ms().saturating_add(HANDOFF_RETRY_MS),
                    );
                    return;
                };
                let asked = cluster.peer_instance(&peer);
                match cluster.hand_off_alarm(&peer, &self.address, hint).await {
                    Ok(()) => {
                        tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %peer, hint, "alarm handed off");
                    }
                    Err(e) => {
                        // Refused or failed alike: skip this peer for a
                        // while (the rendezvous choice would pick it again).
                        tracing::info!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %peer, error = %e, "alarm hand-off failed; retrying");
                        cluster.alarm_refused(&peer, asked, &e);
                        self.alarms.set_if_earlier(
                            self.address.clone(),
                            now_ms().saturating_add(HANDOFF_RETRY_MS),
                        );
                    }
                }
                return;
            }
            // The bucket is unreachable, or this node may not run the actor
            // now and no peer can (ADR 0016): try again after a lease period.
            Err(
                OwnershipError::Unavailable(e)
                | OwnershipError::Refused(e)
                | OwnershipError::Broken(e),
            ) => {
                tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "alarm: bucket unavailable");
                self.timing.delivered(Delivered::Deferred);
                let wait = self
                    .cluster
                    .as_ref()
                    .map_or(Duration::from_secs(10), |c| c.ttl);
                let at =
                    now_ms().saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
                self.alarms.set_if_earlier(self.address.clone(), at);
                return;
            }
        }
        // This node owns it, and a required value is missing (ADR 0016):
        // not run now, kept for when
        // it is set (tried again at the longest backoff, or as soon as this
        // node takes a deploy or new secrets).
        if self.class.missing_required(self.address.class()).is_some() {
            self.timing.delivered(Delivered::Deferred);
            let wait = u64::try_from(self.limits.retry_max.as_millis()).unwrap_or(u64::MAX);
            let at = now_ms().saturating_add(wait);
            self.alarms
                .back_off(self.address.clone(), at, self.class.seq);
            return;
        }
        // A batched hold judges R2 only on its acknowledged head (ADR 0034,
        // section 9): with no instance (after a trapped event, say) it
        // flushes first, with one upload budget. Past it the alarm comes
        // back later; on a failure the actor is given up, nothing cleared.
        if self.live.is_none() && self.batched_replica().is_some() {
            let deadline = self.upload_deadline().await;
            match self.flush_to_acknowledged_head(Some(deadline)).await {
                Some(Barrier::Flushed) => {}
                Some(Barrier::GaveUp(_)) => {
                    self.abandon("replication stopped before an alarm");
                    self.timing.delivered(Delivered::Deferred);
                    self.retry_alarm().await;
                    return;
                }
                None => {
                    self.timing.delivered(Delivered::Deferred);
                    self.retry_alarm().await;
                    return;
                }
            }
        }
        // An entry left for an actor that was deleted since (or never
        // committed anything) has nothing to deliver: running the actor for
        // it would only create it again. Its entries at the hint go instead.
        if let Some(indexed) = self.without_state().await {
            tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), hint, "alarm: the actor has no state; removing its entries");
            self.timing.delivered(Delivered::Stale);
            self.alarms.clear(self.address.clone());
            if !self.clear_stale_hint(Some(hint), Some(indexed)).await {
                // Not removable yet (the bucket has nothing for the actor:
                // an earlier owner's first upload may still land and name
                // them). The next try reads only, and removes them once no
                // such upload is left ([`Self::nothing_left`]).
                self.pause_sweeps();
                // And let the actor go at once: holding its lease until the
                // idle timeout would route client requests here, and the
                // first would create the actor empty, while the node that
                // holds its data may be about to upload it. A batched hold
                // was flushed above: its capture ends at that barrier.
                self.end_capture_at_barrier().await;
                self.db = None;
                self.release_hold();
            }
            return;
        }
        // The read may have lost the connection and given the hold up.
        // Only a new owner may reopen the database and run the guest.
        if self.cluster.is_some() && self.held.is_none() {
            self.timing.delivered(Delivered::Deferred);
            self.retry_alarm().await;
            return;
        }
        // Boxed: this future is at clippy's bound for a large one.
        if let Err(e) = Box::pin(self.ensure_ready_for_alarm()).await {
            // Restored, and it must wait: then, and no failure to back off
            // from.
            if let Some(left) = self.waiting.take() {
                self.timing.delivered(Delivered::Deferred);
                let left = u64::try_from(left.as_millis()).unwrap_or(u64::MAX);
                self.alarms.set(
                    self.address.clone(),
                    now_ms().saturating_add(left).saturating_add(1),
                );
                return;
            }
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "alarm: actor not ready");
            self.timing.delivered(Delivered::Deferred);
            if self.behind_deploy && self.address.class() == wasmkeep_sdk::jobs::SCHEDULER_CLASS {
                // This node cannot touch the newer database. The deploy
                // follower was notified by the host's sequence check.
                self.alarms.after_deploy(self.address.clone(), hint, self.class.seq);
            } else {
                self.retry_alarm().await;
            }
            return;
        }
        let Some(live) = self.live.as_mut() else {
            self.timing.delivered(Delivered::Deferred);
            return;
        };
        let at = match with_db(&mut live.store, |db| db.alarm()).await {
            Ok(Ok(at)) => at,
            _ => {
                self.timing.delivered(Delivered::Deferred);
                // `ensure_ready` may have run `on-init`: finish the event so
                // its writes are replicated like any event's.
                self.finish(false, false).await;
                self.retry_alarm().await;
                return;
            }
        };
        // An index entry that no longer matches the committed alarm (it was
        // cleared or moved since) is stale: removed below, once the
        // committed alarm is indexed.
        let mut stale_hint = (at != Some(hint)).then_some(hint);
        // A local delivery of a time this hold already ran `on-alarm` for
        // (ADR 0009, amendment of 2026-11-19): the entry it named then is
        // retired by its exact key once the move is replicated, so nothing
        // of this hold's is left at that time. A delivery from the index
        // still clears what it lists there.
        let generation = self.hold_generation();
        let delivered = self
            .delivered_alarm
            .and_then(|(held, at)| (held == generation).then_some(at));
        let duplicate =
            stale_hint.is_some_and(|h| alarm_index::stale_clear_skippable(h, swept, delivered));
        if duplicate {
            tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), hint, "alarm: a time this hold already delivered; not clearing it");
            stale_hint = None;
        }
        let stale = if duplicate {
            Delivered::Duplicate
        } else {
            Delivered::Stale
        };
        match at {
            // Nothing to run, but `ensure_ready` may have run `on-init`,
            // whose writes must be replicated like any event's.
            None => {
                self.timing.delivered(stale);
                self.alarms.clear(self.address.clone());
                let named = self.index_and_replicate(None).await;
                self.clear_stale_hint(stale_hint, named).await;
                return;
            }
            Some(at) if at > now_ms() => {
                self.timing.delivered(stale);
                self.alarms.set(self.address.clone(), at);
                let named = self.index_and_replicate(Some(at)).await;
                self.clear_stale_hint(stale_hint, named).await;
                return;
            }
            Some(_) => {}
        }
        let at = at.unwrap_or_default();

        self.install_call_context().await;
        let Some(live) = self.live.as_mut() else {
            self.timing.delivered(Delivered::Deferred);
            return;
        };
        // A touch marker left behind (a crash after the handler, a removal
        // that failed, or one an upload in the middle of an event carried
        // to the bucket) is removed first: this run starts untouched. If it
        // cannot be, the handler does not run (an untouched run would keep
        // the delivered time and run again at once); the alarm is retried.
        let unmarked = with_db(&mut live.store, |db| {
            if db.meta(ALARM_TOUCHED_KEY)?.is_some() {
                db.delete_meta(ALARM_TOUCHED_KEY)?;
            }
            Ok::<_, wasmkeep_storage::SqlError>(())
        })
        .await;
        if !matches!(unmarked, Ok(Ok(()))) {
            self.timing.delivered(Delivered::Deferred);
            self.finish(false, false).await;
            self.retry_alarm().await;
            return;
        }
        let Some(live) = self.live.as_mut() else {
            self.timing.delivered(Delivered::Deferred);
            return;
        };
        // Read before the handler runs: a handler that sets an alarm resets
        // the count, and that must not cancel the backoff of its own failure.
        let failures = with_db(&mut live.store, |db| db.meta(ALARM_FAILURES_KEY))
            .await
            .ok()
            .and_then(Result::ok)
            .flatten()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);

        self.timing.delivered(Delivered::Ran);
        self.delivered_alarm = Some((generation, at));
        live.start_event("alarm", self.limits.wall);
        // Only the handler's own calls count as touching the alarm (not
        // `on-init`'s, nor a later event's on this instance).
        live.store.data_mut().delivering_alarm = true;
        let run = limit(
            live.ends,
            live.waits(),
            self.held.as_ref(),
            live.core.call_on_alarm(&mut live.store),
        )
        .await;
        live.store.data_mut().delivering_alarm = false;
        let trapped = !matches!(run, Ok(Ok(_)));
        // Deleted in this event (as `set-alarm` checks): no alarm is left
        // to clear or move, and a single node's `delete-self-durable`
        // closed the database. `finish` deletes the actor; retrying the
        // alarm would open (create) the database again (ADR 0028).
        let deleted = {
            let host = live.store.data();
            host.deleted.is_some() || host.delete_retry
        };
        // A handler that returned an error failed too (it is retried).
        live.record_event(
            &self.app_labels,
            self.address.class(),
            None,
            !matches!(run, Ok(Ok(Ok(())))),
        );
        match run {
            Ok(Ok(Ok(()))) => {
                let cleared = if deleted {
                    Ok(Ok(()))
                } else {
                    with_db(&mut live.store, move |db| {
                        // The event ends in `finish`, once.
                        db.roll_back_open()?;
                        // What a handler set or cleared is its new alarm, the
                        // delivered time included (a punctual "continue now").
                        // Only an untouched alarm, still at the delivered time,
                        // is consumed. The marker is read after that: a
                        // touch rolled back with its transaction never happened.
                        if db.meta(ALARM_TOUCHED_KEY)?.is_some() {
                            db.delete_meta(ALARM_TOUCHED_KEY)?;
                        } else if db.alarm()? == Some(at) {
                            db.clear_alarm()?;
                        }
                        db.set_meta(ALARM_FAILURES_KEY, "0")
                    })
                    .await
                };
                let named = if matches!(cleared, Ok(Ok(()))) {
                    self.alarm_failures = 0;
                    self.finish(false, true).await
                } else {
                    let named = self.finish(false, false).await;
                    self.retry_alarm().await;
                    named
                };
                self.clear_stale_hint(stale_hint, named).await;
            }
            other => {
                let mut report = true;
                let reason = match other {
                    Ok(Ok(Err(msg))) => {
                        if self.address.class() == wasmkeep_sdk::jobs::SCHEDULER_CLASS {
                            report = scheduler::Reconciler::report_alarm_error(
                                self.service.get(), self.address.name(), &msg, failures,
                            );
                        }
                        format!("on-alarm returned an error: {msg}")
                    }
                    Ok(Err(trap)) => {
                        super::state::log_table_full(&self.app_name, &self.address, "alarm", &trap);
                        format!("on-alarm trapped: {trap:#}")
                    }
                    Err(cut) => format!("on-alarm {cut}"),
                    Ok(Ok(Ok(()))) => unreachable!("handled above"),
                };
                if deleted {
                    crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %reason, "alarm failed after deleting the actor; not retried");
                } else if report {
                    crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), %reason, "alarm will be retried");
                }
                // The retry is the committed alarm, moved later with backoff:
                // it survives hibernation and moves, and the index lists
                // the retry time or, kept from before (ADR 0009, amendment
                // of 2026-12-18), a time less than a sweep period earlier,
                // which no sweep lists before the retry is due.
                let retry = retry_at(&self.limits, failures);
                let moved = if deleted {
                    Ok(Ok(()))
                } else {
                    with_db(&mut live.store, move |db| {
                        // The event ends in `finish`, once.
                        db.roll_back_open()?;
                        // A failed run's touch changes nothing below: whatever
                        // it left due before the retry time waits until then.
                        if db.meta(ALARM_TOUCHED_KEY)?.is_some() {
                            db.delete_meta(ALARM_TOUCHED_KEY)?;
                        }
                        // Whatever the handler left due before the retry time
                        // (the same alarm, or one it set for now) waits until
                        // then; one it set later, or a clear, stands. The count
                        // is the one from before the handler ran.
                        match db.alarm()? {
                            Some(next) if next <= retry => {
                                db.set_alarm(retry)?;
                                db.set_meta(ALARM_FAILURES_KEY, &(failures + 1).to_string())
                            }
                            _ => Ok(()),
                        }
                    })
                    .await
                };
                let named = if matches!(moved, Ok(Ok(()))) {
                    self.finish(trapped, true).await
                } else {
                    let named = self.finish(trapped, false).await;
                    self.retry_alarm().await;
                    named
                };
                self.clear_stale_hint(stale_hint, named).await;
            }
        }

        }).await
    }

    /// The lease generation of this actor's hold, `None` without one (a
    /// single node).
    pub(super) fn hold_generation(&self) -> Option<u64> {
        self.held.as_ref().and_then(|h| h.lease().generation())
    }

    /// The epoch of this node's lease that this actor is held in; without a
    /// hold, the lease's as of now.
    pub(super) fn hold_epoch(&self) -> u64 {
        match (&self.held, &self.cluster) {
            (Some(held), _) => held.lease().view().epoch(),
            (None, Some(cluster)) => cluster.lease_epoch(),
            (None, None) => 0,
        }
    }

    /// Whether this node may write the actor's alarm index entries: it
    /// holds a valid lease and replication is healthy (so everything the
    /// actor's database records is in the bucket). Returns the lease
    /// generation entries are written and checked under, read from the
    /// replica of this hold.
    pub(super) fn may_index(
        &self,
    ) -> impl std::future::Future<Output = Option<(Arc<Cluster>, u64)>> + Send + 'static {
        let parts = (|| {
            let (cluster, hold) = (self.cluster.as_ref()?, self.held.as_ref()?);
            let lease = hold.lease();
            let held = lease.generation()?;
            if !lease.is_valid() {
                return None;
            }
            Some((Arc::clone(cluster), Arc::clone(hold.replica()?), held))
        })();
        async move {
            let (cluster, replica, held) = parts?;
            let replica = replica.lock().await;
            if replica.failed().is_some() {
                return None;
            }
            debug_assert_eq!(replica.generation(), held, "a replica of another hold");
            Some((cluster, replica.generation()))
        }
    }

    /// Whether nothing is left of the actor whose entry due at `hint` a sweep
    /// delivers, judged by reads alone: its record names nobody, the bucket
    /// has no history of it, and this node no database. `true`: there is
    /// nothing to deliver, and the caller must not acquire it, which would
    /// write its record again. The entries due at `hint` are removed if no
    /// upload that names them can still land; else they wait for a later try.
    ///
    /// Such an entry is left by a node killed between an upload and its
    /// DELETE, or by a first upload that never landed. A state can name it
    /// only through an upload of its own hold: another hold that finds the
    /// bucket empty lists its alarm under a fresh key before its first upload
    /// ([`Self::index_first_alarm`]). A record that names nobody at the
    /// entry's generation or above was written after that hold's lease ended.
    /// Its uploads were begun before, but may go on for long after:
    /// [`crate::cluster::ALARM_LEFTOVER_AGE`] is past them all. A node whose own
    /// lease is not valid removes nothing, and does not acquire either: at its
    /// start it would write the record of every leftover once.
    ///
    /// **Any doubt is `false`, the ordinary delivery:**
    /// - the actor is held, open or parked here;
    /// - this node has a database of it, which may hold the alarm;
    /// - the record is absent, unreadable or a removal's mark, names a holder,
    ///   points at a witness, or names a position in a history;
    /// - the bucket has a history, or does not say.
    ///
    /// After the ordinary delivery of an absent record there is one, and the
    /// next try ends here.
    async fn nothing_left(&mut self, hint: u64) -> bool {
        use wasmkeep_cluster::recorded_head::Position;
        let Some(cluster) = self.cluster.clone() else {
            return false;
        };
        if self.held.is_some()
            || self.live.is_some()
            || self.db.is_some()
            || cluster.is_parked(&self.address)
        {
            return false;
        }
        let path = self
            .storage
            .db_path(self.address.class(), self.address.name());
        let local = tokio::task::spawn_blocking(move || {
            let files = wasmkeep_storage::ActorFiles::new(&path);
            [path.clone(), files.with(wasmkeep_storage::files::WAL)]
                .iter()
                .any(|p| std::fs::symlink_metadata(p).is_ok())
        });
        if !matches!(local.await, Ok(false)) {
            return false;
        }
        let Ok(Some((listed, Some(record)))) = cluster.owner_record_listed(&self.address).await
        else {
            return false;
        };
        let has_history = record
            .recorded
            .as_ref()
            .is_some_and(|r| matches!(r.head, Position::Known { .. }));
        if record.holder.is_some() || record.carries() || has_history {
            return false;
        }
        let age = cluster.unchanged_for(&self.address, &listed.version);
        // Read before the listing: a whole-app restore or delete under way
        // may have put the index back before the history.
        let settled = age >= cluster.alarm_leftover_age
            && cluster.node_lease_valid()
            && cluster.removal_app_epoch_ok().await.is_ok();
        if !cluster.no_history(&self.address).await {
            return false;
        }
        let removed = settled
            && tokio::time::timeout(
                LEFTOVERS_WITHIN,
                self.remove_leftovers(&cluster, hint, record.generation),
            )
            .await
            .unwrap_or(false);
        if removed {
            self.alarms.clear(self.address.clone());
        } else {
            self.pause_sweeps();
        }
        true
    }

    /// Removes the entries due at `hint` of holds up to `generation`, which
    /// nothing names ([`Self::nothing_left`]), [`ENTRIES_AT_ONCE`] at most:
    /// what is left after them is still due, and the next sweep delivers it
    /// again. `false`: some of these stay.
    async fn remove_leftovers(
        &mut self,
        cluster: &Arc<Cluster>,
        hint: u64,
        generation: u64,
    ) -> bool {
        // Nothing is held here: the lease as of now, before any is chosen.
        let epoch = cluster.lease_epoch();
        let entries = cluster.alarm_entries_at(&self.address, hint, ENTRIES_AT_ONCE);
        let Ok(entries) = entries.await else {
            return false;
        };
        if entries.is_empty() {
            // The time of a pause, not of an entry; or a legacy entry, which
            // that listing leaves out and no generation tells the age of: it
            // is older than a pause.
            let pause = u64::try_from(self.limits.retry_max.as_millis()).unwrap_or(u64::MAX);
            return now_ms() < hint.saturating_add(pause);
        }
        // Once more, right before the first DELETE.
        if cluster.removal_app_epoch_ok().await.is_err() {
            return false;
        }
        let mut all = true;
        for entry in &entries {
            if !alarm_index::may_delete(entry, generation) || !cluster.node_lease_valid() {
                all = false;
                continue;
            }
            match cluster
                .delete_alarm_entry(&self.address, entry, epoch)
                .await
            {
                Ok(()) => {
                    tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), ?entry, "removed an alarm entry of an actor with nothing left");
                }
                Err(e) => {
                    all = false;
                    tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "removing an alarm entry failed");
                }
            }
        }
        all
    }

    /// No sweep delivers the actor here for the longest backoff: a time
    /// registered within it keeps priority over the sweep's delivery of the
    /// same entries. Registered as a sweep's, so that what comes of it reads
    /// before it acquires ([`Self::nothing_left`]). Fixed rather than
    /// doubling, since the actor's mailbox (and its failure count) does not
    /// outlive its idle timeout.
    fn pause_sweeps(&self) {
        let wait = u64::try_from(self.limits.retry_max.as_millis()).unwrap_or(u64::MAX);
        self.alarms.clear(self.address.clone());
        self.alarms.sweep(
            self.address.clone(),
            now_ms().saturating_add(wait),
            Duration::ZERO,
        );
    }

    /// In a cluster, before an alarm event when no instance is loaded:
    /// whether the actor has no state an alarm could belong to, read from
    /// its (restored) database without instantiating it. That is a
    /// database with no committed alarm and no `on-init` recorded: deleted
    /// since (the bucket holds the empty database), or never initialised.
    /// An `on-init` that failed after setting an alarm leaves that alarm
    /// committed, so it still runs (and `on-init` is retried). Returns the
    /// index entry the database names (`Some(None)`: none, or no database
    /// at all), or `None` if the actor has state or it could not be read.
    /// The database stays open for the event that follows.
    pub(super) async fn without_state(&mut self) -> Option<Option<Entry>> {
        if self.cluster.is_none() || self.live.is_some() {
            return None;
        }
        // Never opened again under a batched hold that lost it (#812).
        if self.refuse_lost_database().is_err() {
            return None;
        }
        let db = match self.db.take() {
            Some(db) => db,
            None => {
                let storage = self.storage.clone();
                let a = self.address.clone();
                let residency = self.residency.clone();
                let opened = tokio::task::spawn_blocking(move || {
                    // Restored from the bucket by `ensure_owner`: no file,
                    // nothing in the bucket either.
                    if !storage.db_path(a.class(), a.name()).exists() {
                        return Ok(None);
                    }
                    storage
                        .open(a.class(), a.name())
                        .map(|db| Some(residency.retain(db)))
                })
                .await;
                match opened {
                    Ok(Ok(Some(db))) => db,
                    Ok(Ok(None)) => return Some(None),
                    _ => return None,
                }
            }
        };
        let work = super::host::Unrun::new(db);
        #[cfg(test)]
        let fail_read = super::batched_state_tests::FAIL_ALARM_READ
            .try_with(|_| ())
            .is_ok();
        let ran = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            assert!(!fail_read, "alarm database worker failed");
            let mut db = work.run();
            let read = (|| {
                Ok::<_, wasmkeep_storage::SqlError>((
                    db.meta(INIT_VERSION_KEY)?,
                    db.alarm()?,
                    db.meta(ALARM_INDEXED_KEY)?,
                ))
            })();
            (db, read)
        })
        .await;
        let Ok((db, read)) = ran else {
            // The connection went with the work: a batched hold that lost
            // it is given up now, not left for a later open (#812).
            let _ = self.refuse_lost_database();
            return None;
        };
        self.db = Some(db);
        match read {
            Ok((None, None, indexed)) => Some(indexed.as_deref().and_then(alarm_index::parse_meta)),
            _ => None,
        }
    }

    /// The index entry the actor's database names (`ALARM_INDEXED_KEY`):
    /// `Some(None)` for none, `None` if it could not be read.
    pub(super) async fn indexed_entry(&mut self) -> Option<Option<Entry>> {
        let meta = self.db_at().run(|db| db.meta(ALARM_INDEXED_KEY)).await;
        let meta = meta.ok()??.ok()?;
        Some(meta.as_deref().and_then(alarm_index::parse_meta))
    }

    /// Lists `at` in the bucket's alarm index under a fresh key, so other
    /// nodes can fire it if this one dies, and records that entry in the
    /// database (`ALARM_INDEXED_KEY`, replicated with the event). Called
    /// *before* the event is replicated: a crash in between leaves an entry
    /// for an alarm the bucket does not have, which costs one wake-up and
    /// is then removed. Nothing is written while the time is unchanged
    /// (unless the entry is a legacy one, replaced to migrate it), nor
    /// while it is less than `window_ms` after the entry's own time: the
    /// earlier entry is kept (ADR 0009, amendment of 2026-12-18). The
    /// event's end passes [`Self::alarm_keep_window`]; a delivery that
    /// found the alarm not due yet passes 0, so it writes the true entry.
    ///
    /// `None` without a cluster (or replica), or when what the database
    /// names is unknown. The replica is failed only when the event would
    /// otherwise replicate an alarm no entry lists (the recorded entry is
    /// unreadable, the lease lapsed or the PUT failed, for a new time): the
    /// event is then not replicated (that alarm would be lost with this
    /// node) and the actor is restored from the bucket on its next event.
    /// When the event clears the alarm (or deletes the actor), or only
    /// re-tags a legacy entry already listing the time, nothing is at risk:
    /// a failure there leaves an extra entry, which costs one wake-up.
    pub(super) async fn publish_alarm(
        &mut self,
        at: Option<u64>,
        window_ms: u64,
    ) -> Option<Published> {
        if self.cluster.is_none() || self.replica().is_none() {
            return None;
        }
        let Some(previous) = self.indexed_entry().await else {
            return match at {
                Some(_) => self.index_missed("the recorded entry is unreadable").await,
                None => None,
            };
        };
        if !alarm_index::needs_publish_within(previous.as_ref(), at, window_ms) {
            return Some(Published {
                named: previous,
                replaced: None,
            });
        }
        // Whether `previous` already lists the alarm: a legacy entry being
        // re-tagged, or one the event's window would keep (ADR 0009,
        // amendment of 2026-12-18), which a delivery's rewrite with no
        // window replaces. Failing to replace it loses nothing: it still
        // lists the alarm, at or a little before its time.
        let keep = self.alarm_keep_window();
        let listed = at.is_none()
            || previous.as_ref().is_some_and(|p| {
                Some(p.at) == at || at.is_some_and(|at| alarm_index::keeps_entry(p, at, keep))
            });
        let kept = Some(Published {
            named: previous.clone(),
            replaced: None,
        });
        let Some((cluster, generation)) = self.may_index().await else {
            if listed {
                return kept;
            }
            return self
                .index_missed("the lease is no longer valid, or replication stopped")
                .await;
        };
        // A batched hold names the entry now and lists it with the segment
        // that carries this event's end (ADR 0034, section 9); a strict
        // one lists it now, before the event is replicated.
        let batched = self.batched_replica().is_some();
        let entry = match at {
            Some(at) if batched => match cluster.name_alarm_entry(at, generation) {
                Ok(entry) => Some(entry),
                Err(e) => return self.index_missed(&e.to_string()).await,
            },
            Some(at) => match cluster
                .put_new_alarm_entry(&self.address, at, generation)
                .await
            {
                Ok(entry) => Some(entry),
                Err(_) if listed => return kept,
                Err(e) => return self.index_missed(&e.to_string()).await,
            },
            None => None,
        };
        let value = alarm_index::to_meta(entry.as_ref());
        let record = move |db: &mut ActorDb| db.set_meta(ALARM_INDEXED_KEY, &value);
        let recorded = match self.db_at().run(record).await.transpose() {
            Some(recorded) => recorded,
            None if batched && !listed => {
                return self
                    .index_missed("no database to record the entry in")
                    .await;
            }
            None => return kept,
        };
        if !matches!(recorded, Ok(Ok(()))) {
            // A batched hold has written no entry yet: one named but not
            // recorded is listed by no segment, so the alarm would reach
            // the bucket unindexed. Replication stops before any boundary
            // ships (ADR 0034, section 9).
            if batched && !listed {
                return self
                    .index_missed("recording the alarm's entry failed")
                    .await;
            }
            // The database still names `previous`; the new entry (if any)
            // lists the alarm but is named by nothing, so it is removed
            // when it comes due.
            return kept;
        }
        Some(Published {
            named: entry,
            replaced: previous,
        })
    }

    /// Before the actor's first upload (the bucket had nothing for it):
    /// lists the alarm its database already holds (set before this node
    /// joined a cluster) under a fresh key, and records that entry in the
    /// database, so the snapshot that carries the alarm into the bucket
    /// names an entry that exists (ADR 0009). Without this, a node cut off
    /// before the first event ends would leave an alarm in the bucket that
    /// no index entry lists, and no other node would ever fire it.
    ///
    /// An `Err` means nothing may be uploaded: the alarm then stays on
    /// this node only, as before it joined. A crash after the PUT and
    /// before the upload leaves an entry the bucket's state does not name;
    /// while the bucket has nothing for the actor it is removed only once that
    /// upload can no longer land ([`Self::nothing_left`]). This hold's or a
    /// later one's first upload lists the alarm again here, under a key of its
    /// own, whatever the database already names.
    pub(super) async fn index_first_alarm(&mut self, db: ResidentDb) -> Result<ResidentDb, String> {
        if self.cluster.is_none() {
            return Ok(db);
        }
        let (db, read) = tokio::task::spawn_blocking(move || {
            let mut db = db;
            let read = db.alarm();
            (db, read)
        })
        .await
        .map_err(|e| e.to_string())?;
        let Some(at) = read.map_err(|e| format!("reading the alarm: {e}"))? else {
            return Ok(db);
        };
        let Some((cluster, generation)) = self.may_index().await else {
            return Err("alarm index: the lease is no longer valid, or replication stopped".into());
        };
        let entry = cluster
            .put_new_alarm_entry(&self.address, at, generation)
            .await
            .map_err(|e| format!("alarm index: {e}"))?;
        let value = alarm_index::to_meta(Some(&entry));
        let (db, recorded) = tokio::task::spawn_blocking(move || {
            let mut db = db;
            let recorded = db.set_meta(ALARM_INDEXED_KEY, &value);
            (db, recorded)
        })
        .await
        .map_err(|e| e.to_string())?;
        recorded.map_err(|e| format!("alarm index: recording the entry: {e}"))?;
        Ok(db)
    }

    /// The alarm index could not follow the event: fails the replica, so
    /// the event is not replicated (`replicate` gives the actor up).
    pub(super) fn index_missed(
        &self,
        reason: &str,
    ) -> impl std::future::Future<Output = Option<Published>> + Send + 'static {
        let (replica, reason) = (self.replica().cloned(), reason.to_owned());
        async move {
            if let Some(replica) = replica {
                replica
                    .lock()
                    .await
                    .fail(format!("alarm index not updated: {reason}"));
            }
            None
        }
    }

    /// How much later than its entry an event may move the alarm while the
    /// entry is kept (ms): the sweep period, at most the age at which a
    /// sweep lists an entry ([`alarm_index::keep_window_ms`]). 0 without a
    /// cluster.
    pub(super) fn alarm_keep_window(&self) -> u64 {
        self.cluster.as_deref().map_or(0, keep_window)
    }

    /// `publish_alarm` with no window, then the event replicated, then the
    /// entry it replaced removed: after a delivery that found its alarm not
    /// due and ran no handler, so an entry kept earlier than the alarm is
    /// replaced by the true one. Such a delivery can come for the kept
    /// entry's time from this node's own timer (a delivery handed to the
    /// mailbox behind an event that moved the alarm a little later), from a
    /// hand-off or a retry after the bucket was unreachable, or from a
    /// sweep on a node whose clock runs ahead. Returns the entry the
    /// replicated state names (`Some(None)`: none), if known.
    pub(super) async fn index_and_replicate(&mut self, at: Option<u64>) -> Option<Option<Entry>> {
        let published = self.publish_alarm(at, 0).await;
        self.replicate().await;
        let (named, replaced) = match published {
            Some(Published { named, replaced }) => (Some(named), replaced),
            None => (None, None),
        };
        // Gone before the stale-hint clear that follows lists that time: it
        // would find it and delete it again.
        self.retire_alarm_entry_now(replaced).await;
        named
    }

    /// Removes `stale`, the entry the event replaced, once the event is
    /// replicated: the database no longer names it (R2). Never one a newer
    /// owner wrote (R3; the entry came from this actor's own state, so that
    /// would be a bug). Judged here, on the actor's path; the DELETE itself
    /// finishes behind it ([`delete_behind`]).
    pub(super) async fn retire_alarm_entry(&mut self, stale: Option<Entry>) {
        // A batched hold's segments retire the entry they stop naming, on
        // their upload task once acknowledged (ADR 0034, section 9).
        if self.batched_replica().is_none()
            && let Some((cluster, stale)) = self.retirable(stale).await
        {
            delete_behind(&cluster, &self.address, vec![stale], self.hold_epoch()).await;
        }
    }

    /// [`Self::retire_alarm_entry`], the entry gone on return (or its DELETE
    /// failed).
    async fn retire_alarm_entry_now(&mut self, stale: Option<Entry>) {
        if self.batched_replica().is_none() {
            self.retire_ended_alarm_entry(stale).await;
        }
    }

    /// [`Self::retire_alarm_entry_now`] once the bucket holds the reset that ends the
    /// actor's state, whose caller gives the actor up or answers an operator next:
    /// nothing of a batched hold is in flight then, and no segment to come would
    /// retire the entry.
    pub(super) async fn retire_ended_alarm_entry(&mut self, stale: Option<Entry>) {
        if let Some((cluster, stale)) = self.retirable(stale).await {
            delete_entry(&cluster, &self.address, &stale, self.hold_epoch()).await;
        }
    }

    /// `stale` if this actor may remove it now, and the index it is in.
    async fn retirable(&mut self, stale: Option<Entry>) -> Option<(Arc<Cluster>, Entry)> {
        let stale = stale?;
        // A tenure with a witness (ADR 0046) retires it only once the
        // bucket holds what replaced it: until then it stays, as an entry
        // whose removal failed does.
        if self.peer_held()
            && let Some(slot) = self.replica().cloned()
            && !slot.lock().await.backlog_empty()
        {
            return None;
        }
        let (cluster, generation) = self.may_index().await?;
        if !alarm_index::may_delete(&stale, generation) {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), ?stale, generation, "not removing an alarm entry from a newer owner");
            return None;
        }
        Some((cluster, stale))
    }

    /// After an alarm event delivered for `hint` that no longer matches the
    /// committed alarm (cleared or moved since), with that event
    /// replicated: removes the actor's entries due at `hint`, except the
    /// one its database names (R2) and any a newer owner wrote (R3). Older
    /// owners' entries there are named by no state: this owner restored
    /// the latest, and keys are never reused.
    ///
    /// `indexed` is the entry the replicated state names (`Some(None)`:
    /// none); unknown (`None`), nothing is known to be unnamed, so nothing
    /// goes.
    ///
    /// Returns `false` when the fence did not pass (nothing was removed):
    /// the bucket has nothing for the actor and this owner uploaded
    /// nothing (an upload still to land may name the entries), or the
    /// fence's own upload failed. `true` otherwise, including when there
    /// was nothing to clear or a removal failed (an entry left over costs
    /// one wake-up), and when a tenure with a witness has writes that the
    /// bucket does not have yet: nothing is removed then either.
    pub(super) async fn clear_stale_hint(
        &mut self,
        hint: Option<u64>,
        indexed: Option<Option<Entry>>,
    ) -> bool {
        let Some(hint) = hint else {
            return true;
        };
        let _timed = self.timing.work(super::timing::Work::StaleAlarmHint);
        self.timing.stale_hint();
        // A batched hold clears only at a `Flushed` barrier, and judges R2
        // on the entry its acknowledged head names, never the local
        // database's (ADR 0034, section 9): it flushes first, with one
        // upload budget. Past it nothing is cleared now (an entry left
        // costs one wake-up); on a failure the actor is given up.
        let indexed = match self.batched_replica() {
            Some(slot) => {
                let deadline = self.upload_deadline().await;
                match self.flush_to_acknowledged_head(Some(deadline)).await {
                    Some(Barrier::Flushed) => {}
                    Some(Barrier::GaveUp(_)) => {
                        self.abandon("replication stopped before clearing alarm entries");
                        return true;
                    }
                    None => return true,
                }
                slot.lock().await.acknowledged_entry()
            }
            None => indexed,
        };
        let Some(indexed) = indexed else {
            return true;
        };
        // R2 relies on the replicated state being this owner's; until its
        // own upload ends the history, an earlier owner's late upload can
        // still become it (a late commit) and name an entry removed here.
        if !self.fence().await {
            tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), hint, "not clearing stale alarm entries: no upload of this owner yet");
            return false;
        }
        // The fence reads an acknowledged head, and a tenure with a witness
        // (ADR 0046) acknowledges before the bucket has the write, the fence's
        // own included. Until the backlog is there, the bucket's state may
        // name an entry at this time, and an accepted loss brings that state
        // back: nothing goes, as in [`Self::retirable`]. The entry stays due,
        // and a later delivery clears it. The hold is kept: `true`.
        if self.peer_held()
            && let Some(slot) = self.replica().cloned()
            && !slot.lock().await.backlog_empty()
        {
            tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), hint, "not clearing stale alarm entries: the bucket does not have this hold's last writes yet");
            return true;
        }
        let Some((cluster, generation)) = self.may_index().await else {
            return true;
        };
        // What a page leaves is still due: the next sweep delivers it again.
        let listed = cluster.alarm_entries_at(&self.address, hint, ENTRIES_AT_ONCE);
        let listed = match listed.await {
            Ok(listed) => listed,
            Err(e) => {
                tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "listing stale alarm entries failed");
                return true;
            }
        };
        // Selected here, serialized with the hold's next event; the tagged
        // keys' DELETEs finish off the actor's path (ADR 0034, section 9): a
        // late one cannot remove a newer entry, tagged keys are never reused
        // (R1). The legacy key at `hint` is no fresh key (a node of an older
        // version writes it again for that millisecond): deleted here, as
        // before, so a late DELETE cannot remove the one it wrote since.
        let (legacy, stale): (Vec<_>, Vec<_>) =
            alarm_index::entries_to_clear(hint, &listed, indexed.as_ref(), generation)
                .into_iter()
                .partition(|e| e.tag.is_none());
        let epoch = self.hold_epoch();
        delete_behind(&cluster, &self.address, legacy, epoch).await;
        delete_behind(&cluster, &self.address, stale, epoch).await;
        true
    }

    /// Makes sure the bucket's history ends in an upload of this owner's
    /// generation, uploading a one-line change (`OWNER_FENCE_KEY`) if this
    /// owner has uploaded nothing yet. Until then, an earlier owner's
    /// upload that lands late, after this owner restored, is on no chain
    /// anyone built on, so it becomes the actor's state (a late commit,
    /// ADR 0007): what this owner restored is not yet the state. Returns
    /// whether the history now ends in this generation (`false`:
    /// replication stopped, or the fence could not be written).
    pub(super) async fn fence(&mut self) -> bool {
        let Some(slot) = self.replica().cloned() else {
            return false;
        };
        let generation = {
            let replica = slot.lock().await;
            if replica.failed().is_some() {
                return false;
            }
            if replica.head_generation() == replica.generation() {
                return true;
            }
            // The bucket had nothing for this actor when it was restored,
            // and this owner has uploaded nothing. An earlier owner lists
            // an alarm its data already held before its first snapshot
            // (`index_first_alarm`), so that snapshot, landing late, can
            // name an entry: nothing may be removed as stale. Uploading
            // here instead is not an option either: it would create the
            // actor in the bucket, empty, and the earlier owner's data
            // (single-node data it never managed to upload) would be
            // replaced by it when that node restores the actor.
            if replica.needs_snapshot() {
                return false;
            }
            replica.generation()
        };
        let why = "fencing before clearing alarm entries";
        if !self
            .write_host_meta(OWNER_FENCE_KEY, generation.to_string(), why)
            .await
        {
            return false;
        }
        let Some(slot) = self.replica().cloned() else {
            return false;
        };
        let replica = slot.lock().await;
        replica.failed().is_none() && replica.head_generation() == replica.generation()
    }

    /// Writes host metadata `key` in the actor's open database, and has it
    /// uploaded, outside any event. `false`: not known to be in the bucket,
    /// the actor given up if its replication failed (`why`: what for).
    pub(super) async fn write_host_meta(
        &mut self,
        key: &'static str,
        value: String,
        why: &str,
    ) -> bool {
        let Some(slot) = self.replica().cloned() else {
            return false;
        };
        // An instance's database counted it before it was made.
        let mark = match self.live {
            Some(_) => None,
            None => self.put_back().await,
        };
        let counted = mark.is_some();
        let write = move |db: &mut ActorDb| {
            if let Some(mark) = &mark {
                super::incarnation::count_whole_app(db, mark)?;
            }
            db.set_meta(key, &value).map_err(|e| e.to_string())
        };
        // A batched hold writes through its uploader, in both paths (ADR
        // 0034, section 9): the row written, then flushed to its barrier,
        // acknowledged when this returns.
        if self.batched_replica().is_some() {
            // Capturing before the row is written, so its segment has it.
            if self.ensure_batched_capture().await.is_err() {
                return false;
            }
            let wrote = match (self.live.as_mut(), self.db.as_mut()) {
                (Some(live), _) => {
                    matches!(with_db(&mut live.store, write).await, Ok(Ok(())))
                }
                (None, Some(db)) => write(db).is_ok(),
                (None, None) => false,
            };
            if !wrote {
                return false;
            }
            if counted {
                self.put_back_counted().await;
            }
            let deadline = self.upload_deadline().await;
            match self.flush_to_acknowledged_head(Some(deadline)).await {
                Some(Barrier::Flushed) => {}
                Some(Barrier::GaveUp(_)) => {
                    self.abandon(&format!("{why}: replication stopped"));
                    return false;
                }
                None => return false,
            }
        } else if let Some(live) = self.live.as_mut() {
            let wrote = with_db(&mut live.store, write).await;
            if !matches!(wrote, Ok(Ok(()))) {
                return false;
            }
            self.replicate().await;
        } else if let Some(db) = self.db.take() {
            // No instance (the deleted-actor guard): capture, write and
            // ship from the database itself, as `prepare` and an event do.
            let done = tokio::task::spawn_blocking(move || {
                let mut db = db;
                let changes = (|| {
                    if db.captured_checksum().is_none() {
                        db.start_capture().map_err(|e| e.to_string())?;
                    }
                    write(&mut db)?;
                    let changes = db.take_changes().map_err(|e| e.to_string())?;
                    Ok::<_, String>((changes, db.captured_checksum()))
                })();
                (db, changes)
            })
            .await;
            let Ok((db, changes)) = done else {
                return false;
            };
            self.db = Some(db);
            if counted && changes.is_ok() {
                self.put_back_counted().await;
            }
            let shipped = match changes {
                Ok((changes, at)) => slot
                    .lock()
                    .await
                    .ship_captured(changes.as_ref(), at)
                    .await
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e),
            };
            if let Err(e) = shipped {
                self.abandon(&format!("{why}: {e}"));
                return false;
            }
        } else {
            return false;
        }
        if counted {
            // What was read before is of the life that ended.
            self.incarnation = None;
        }
        true
    }

    /// Schedules the alarm again on this node with exponential backoff,
    /// when the database could not be used (the actor is not ready). A
    /// failing handler's retries are in the database instead (`alarm`).
    ///
    /// A deploy brings it forward once and leaves the count: an actor that is
    /// still broken then waits its long pause again (ADR 0009, amendment of
    /// 2026-12-26).
    pub(super) async fn retry_alarm(&mut self) {
        let at = retry_at(&self.limits, self.alarm_failures);
        self.alarm_failures = self.alarm_failures.saturating_add(1);
        self.alarms
            .back_off(self.address.clone(), at, self.class.seq);
    }

    /// Tells the timer of the alarm `at` that an event ended with. An event
    /// that could not start the actor changed nothing of an alarm that is
    /// due: were it registered again, it would come at once, and each time
    /// count as one more failure (ADR 0009, amendment of 2026-12-26).
    pub(super) fn tell_timer(&self, at: u64) {
        let address = self.address.clone();
        match self.starting {
            // The alarm's own delivery: its retry follows.
            Some(Start::Alarm) => {}
            // It has its pause already.
            Some(Start::Event) if self.alarm_failures > 0 => {
                self.alarms.sweep(address, at, self.limits.retry_max);
            }
            _ => self.alarms.sync(address, at),
        }
    }
}

/// What an actor is started for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Start {
    Alarm,
    Event,
}

/// Removes `entry` of `address` from the index; one that stays costs one
/// wake-up when it comes due.
async fn delete_entry(cluster: &Cluster, address: &ActorAddress, entry: &Entry, epoch: u64) {
    if let Err(e) = cluster.delete_alarm_entry(address, entry, epoch).await {
        tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), error = %e, "removing a stale alarm entry failed");
    }
}

/// Removes `entries`, which no state in the bucket names any more, without
/// their actor waiting for the DELETEs (ADR 0009, amendment of 2026-12-23; as
/// a batched hold's do on their upload task, ADR 0034, section 9). A late one
/// removes nothing newer: no actor writes a tagged key again (R1), and a
/// restore of the whole app, which does, waits for what was sent under this
/// node's lease; none is sent after the lease of `epoch`, the hold's that chose
/// them, whatever lease this node has by then
/// ([`Cluster::delete_alarm_entry`]). Waited
/// for when one is a legacy key, which a node of an older version may write
/// again, and when [`crate::cluster::ALARM_DELETES`] such calls of this app
/// are under way on this node: a bucket that answers none slows the actors
/// down rather than piling them up. A clean stop waits for them
/// ([`Cluster::alarm_deletes_done`]).
pub(super) async fn delete_behind(
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    entries: Vec<Entry>,
    epoch: u64,
) {
    if entries.is_empty() {
        return;
    }
    let legacy = entries.iter().any(Entry::is_legacy);
    let room = Arc::clone(&cluster.alarm_deletes).try_acquire_owned();
    let Some(room) = room.ok().filter(|_| !legacy) else {
        for entry in &entries {
            delete_entry(cluster, address, entry, epoch).await;
        }
        return;
    };
    let (cluster, address) = (Arc::clone(cluster), address.clone());
    let context = crate::traces::current();
    tokio::spawn(crate::traces::scope(context, async move {
        for entry in &entries {
            delete_entry(&cluster, &address, entry, epoch).await;
        }
        drop(room);
    }));
}

/// How much later than its entry an alarm may move while the entry is kept
/// on `cluster` (ms; ADR 0009, amendment of 2026-12-18): the sweep period,
/// at most the age at which a sweep lists an entry
/// ([`alarm_index::keep_window_ms`]). Events and mid-event uploads
/// (`exec-durable`, `storage.flush`) use the same window.
pub(super) fn keep_window(cluster: &Cluster) -> u64 {
    let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    alarm_index::keep_window_ms(ms(cluster.alarm_sweep), ms(cluster.alarm_overdue))
}

/// When to retry an alarm that failed `failures` times before (0: the
/// first failure): `retry_initial`, doubling up to `retry_max`.
pub(super) fn retry_at(limits: &EventLimits, failures: u32) -> u64 {
    let factor = 2u32.saturating_pow(failures.min(20));
    let delay = limits
        .retry_initial
        .saturating_mul(factor)
        .min(limits.retry_max);
    now_ms().saturating_add(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX))
}

/// Most entries of one actor due at one time that a delivery lists and
/// removes. One is the rule; each first upload that failed leaves one more,
/// and a delivery holds one of the node's few slots meanwhile.
pub(super) const ENTRIES_AT_ONCE: usize = 32;

/// How long a delivery that finds nothing of its actor may spend on the
/// entries left ([`ActorState::nothing_left`]); past it, they are tried again
/// after a pause.
const LEFTOVERS_WITHIN: Duration = Duration::from_secs(10);

/// Most alarms one sweep delivers on a node, and most index entries it
/// reads; the next sweep resumes where this one stopped, so entries no node
/// can act on (a class nobody serves, an actor that cannot start) cannot
/// hold the rest back.
pub(super) const SWEEP_DELIVER: usize = 256;

pub(super) const SWEEP_SCAN: usize = 2_048;

/// Reads the bucket's alarm index up to "now minus a
/// lease period plus grace" and delivers what it finds: by then the owner
/// had fired those alarms (or moved them, retries included), or it is gone
/// and the actor's lease is free. The live nodes share the work by a hash
/// of the address; an entry overdue three times longer is anyone's (the
/// nodes may disagree about who is alive). A node delivers its own share
/// first and anyone's entries with what the cap leaves
/// ([`alarm_index::plan_sweep`]), so in a long backlog each live node
/// delivers a different share instead of all the same entries.
/// Anyone's entries the walk meets keep an eighth of the cap, and entries
/// this node already has in flight or retrying do not count
/// ([`AlarmHandle::pending`]). Delivering one runs the usual
/// alarm event, which takes the actor (restoring it from the bucket) and
/// checks its committed alarm. A time this node already has registered
/// earlier, or within the longest backoff, keeps priority.
///
/// When (ADR 0009, amendment of 2026-11-14): `alarm_sweep` after a sweep
/// that found entries due, failed or stopped at its scan cap; otherwise
/// when the earliest entry it listed becomes the sweep's, at least
/// `alarm_sweep` and at most [`alarm_index::IDLE_SWEEP_FACTOR`] times it
/// later ([`alarm_index::next_sweep_wait_ms`]); and at once when the view
/// of the nodes changes (a node joined, left, went stale, was fenced or
/// released), at most once per `alarm_sweep`.
pub(super) async fn sweep_alarms(
    service: std::sync::Weak<ServiceInner>,
    cluster: Arc<Cluster>,
    alarms: AlarmHandle,
    retry_max: Duration,
) {
    let overdue = u64::try_from(cluster.alarm_overdue.as_millis()).unwrap_or(u64::MAX);
    let mut cursor: Option<object_store::path::Path> = None;
    let period = cluster.alarm_sweep;
    let period_ms = u64::try_from(period.as_millis()).unwrap_or(u64::MAX);
    let mut wait = period;
    loop {
        let started = tokio::time::Instant::now();
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = cluster.view_changed.notified() => {
                // At most one sweep a period, the cadence before the
                // amendment.
                tokio::time::sleep_until(started + period.min(wait)).await;
                tracing::debug!("alarm sweep: the view of the nodes changed");
            }
        }
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return; // shutting down: other nodes take over
        }
        let now = now_ms();
        let (before, anyones) = (
            now.saturating_sub(overdue),
            now.saturating_sub(overdue.saturating_mul(3)),
        );
        let resumed = cursor.is_some();
        match cluster
            .alarm_page(before, cursor.as_ref(), SWEEP_SCAN)
            .await
        {
            Ok(crate::cluster::AlarmPage { due, next, next_at }) => {
                // A backlog (entries due, a page cut at the cap, or one
                // resumed after an earlier page, whose skipped entries
                // stay due) keeps the period; otherwise wait for the
                // earliest entry.
                let found = if due.is_empty() && next.is_none() && !resumed {
                    SweepFound::Idle { next_at }
                } else {
                    SweepFound::Backlog
                };
                wait = Duration::from_millis(alarm_index::next_sweep_wait_ms(
                    found,
                    now_ms(),
                    period_ms,
                    overdue,
                ));
                // Entries this node would deliver for nothing (in flight,
                // backing off, registered soon) do not count against the
                // cap: actors that cannot start stay in the index.
                let pending = alarms
                    .pending(
                        due.iter()
                            .map(|(address, at, _)| (address.clone(), *at))
                            .collect(),
                        retry_max,
                    )
                    .await;
                // One view of the live nodes and classes for the whole page.
                let shards = cluster.alarm_shards();
                let claims: Vec<SweepClaim> = {
                    let classes = read(&inner.classes);
                    due.iter()
                        .zip(&pending)
                        .map(|((address, at, _), pending)| {
                            if *pending || !classes.contains_key(address.class()) {
                                SweepClaim::Skip
                            } else if shards.is_mine(address) {
                                SweepClaim::Mine
                            } else if *at < anyones {
                                SweepClaim::Anyones
                            } else {
                                SweepClaim::Skip
                            }
                        })
                        .collect()
                };
                // A fresh rotation every sweep: which anyone's entries get
                // their share changes from pass to pass and node to node.
                let rotation =
                    std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), now);
                let plan = alarm_index::plan_sweep(&claims, SWEEP_DELIVER, rotation);
                // Listings resume strictly after the cursor: if the walk
                // stopped short of the page, resume after its last entry.
                if plan.walked < due.len() {
                    if let Some(last) = plan.walked.checked_sub(1) {
                        cursor = due.get(last).map(|(_, _, key)| key.clone());
                    }
                } else {
                    cursor = next;
                }
                for i in plan.deliver {
                    let Some((address, at, _)) = due.get(i) else {
                        continue;
                    };
                    tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), at, "alarm sweep: delivering an overdue alarm");
                    alarms.sweep(address.clone(), *at, retry_max);
                }
            }
            Err(e) => {
                cursor = None;
                wait = period;
                crate::traces::warn!(error = %e, "alarm sweep: listing the index failed");
            }
        }
    }
}
