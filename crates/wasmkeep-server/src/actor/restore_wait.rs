//! A restored actor runs once nothing sent in its past can still start
//! (ADR 0058, section 1.2): the wait, by the clock of the node that loaded
//! it. What its database says of it is `wasmkeep_cluster::restore_wait`.
//!
//! The wait is remembered for the node, not with the actor's state: the
//! state is dropped when the actor hibernates, and an actor asked for once
//! a minute would otherwise begin again each time and never answer. A node
//! that loaded the actor after a restore knows that the restore was over by
//! then, whoever held the actor since: [`Waits`] counts from the first load.
//! What must have passed is time since the restore, not time as the holder:
//! no holder runs the actor before its own wait is over, and calls made
//! after that are not of the past.

use tokio::time::Instant;
use wasmkeep_cluster::restore_wait::{KEY, Said, must_wait, over};

use super::*;

/// An entry is forgotten this long after its wait ended. Forgotten too
/// early (the mark's removal was lost, and the actor asked for again only
/// now), the actor waits once more.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(3600);

/// One restored actor this node loaded.
#[derive(Debug)]
struct Wait {
    /// The restore, by its marker.
    restore: String,
    until: Instant,
}

/// The restored actors this node loaded, and until when each waits.
#[derive(Debug, Default)]
pub(super) struct Waits(std::sync::Mutex<HashMap<ActorAddress, Wait>>);

impl Waits {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ActorAddress, Wait>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Until when `address` waits after `restore`: `wait` from now if this
    /// node had not loaded it since, and `true` then.
    fn begin(&self, address: &ActorAddress, restore: &str, wait: Duration) -> (Instant, bool) {
        let now = Instant::now();
        let mut waits = self.lock();
        if let Some(known) = waits.get(address)
            && known.restore == restore
        {
            return (known.until, false);
        }
        waits.retain(|_, w| now < w.until + FORGOTTEN_AFTER);
        let until = now + wait;
        waits.insert(
            address.clone(),
            Wait {
                restore: restore.to_owned(),
                until,
            },
        );
        (until, true)
    }

    /// `address` was deleted, or need not wait: its next life is another.
    pub(super) fn forget(&self, address: &ActorAddress) {
        self.lock().remove(address);
    }

    /// Whether `address` is remembered for `restore`.
    fn is_for(&self, address: &ActorAddress, restore: &str) -> bool {
        self.lock()
            .get(address)
            .is_some_and(|w| w.restore == restore)
    }

    /// How long `address` still waits, if it does.
    pub(super) fn left(&self, address: &ActorAddress) -> Option<Duration> {
        let until = self.lock().get(address)?.until;
        left(until)
    }

    /// The actors that wait now, for the metrics page.
    pub(super) fn waiting(&self) -> usize {
        let now = Instant::now();
        self.lock().values().filter(|w| now < w.until).count()
    }
}

fn left(until: Instant) -> Option<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    (!left.is_zero()).then_some(left)
}

/// `503` for a request or a call to an actor that waits `left` more. Not
/// marked as "not run here" for a placed event's sender, which would run it
/// itself: this node holds the actor. `hop`: another node sent it, and must
/// not take this node for a failed one.
pub(super) fn waiting_response(left: Duration, hop: bool) -> Response<HyperOutgoingBody> {
    let mut response = text_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "actor restored; it waits before it runs again; retry\n",
    );
    let headers = response.headers_mut();
    headers.insert(hyper::header::RETRY_AFTER, seconds(left).into());
    if hop {
        headers.insert(
            crate::cluster::ACTOR_BUSY,
            hyper::header::HeaderValue::from_static("1"),
        );
    }
    response
}

/// `left` in whole seconds, rounded up.
fn seconds(left: Duration) -> u64 {
    left.as_secs() + u64::from(left.subsec_nanos() > 0)
}

/// Why an event of an actor that waits `left` more was refused.
pub(super) fn why(left: Duration) -> String {
    format!(
        "it was restored, and waits {} s more for calls sent before that to be over",
        seconds(left)
    )
}

impl ActorState {
    /// Asked of every hold's database before anything of the guest is
    /// built on it, start functions included: how long the actor must still
    /// wait after a restore. Once it need not, the mark says so, uploaded
    /// with what the event writes: lost with this node, the next one waits
    /// once more. Costs nothing for an actor never restored: the restore's
    /// marker was read with the incarnation ([`Self::learn_incarnation`]).
    pub(super) fn wait_after_restore(
        &mut self,
        db: &mut ActorDb,
    ) -> Result<Option<Duration>, String> {
        let Some((restore, uncounted)) = self.last_restore() else {
            return Ok(None);
        };
        if self.must_wait(db, &restore, uncounted)? {
            if let Some(left) = left(self.begin_wait(&restore)) {
                return Ok(Some(left));
            }
            db.set_meta(KEY, &over(&restore))
                .map_err(|e| format!("recording that a restore's wait is over: {e}"))?;
        } else {
            // Over, by another node's word.
            self.forget_wait();
        }
        self.restore_waited();
        Ok(None)
    }

    /// What this node remembers of the actor's wait is not true of the
    /// database at hand: deleted elsewhere, say, or waited for there.
    pub(super) fn forget_wait(&self) {
        if let Some(inner) = self.service.get().and_then(std::sync::Weak::upgrade) {
            inner.restore_waits.forget(&self.address);
        }
    }

    fn must_wait(&self, db: &mut ActorDb, restore: &str, uncounted: bool) -> Result<bool, String> {
        let failed = |e| format!("reading a restore's mark: {e}");
        let mark = db.meta(KEY).map_err(failed)?;
        let said = Said {
            restore,
            uncounted,
            mark: mark.as_deref(),
        };
        Ok(must_wait(said))
    }

    /// Until when the actor waits on this node after `restore`, which its
    /// loaded database names, or which this node just carried out. The
    /// first time, a job is left for that moment: it arms the actor's alarm
    /// and records that the wait is over, so that an actor nobody asked for
    /// meanwhile answers its first request at once.
    pub(super) fn begin_wait(&self, restore: &str) -> Instant {
        let Some((inner, cluster)) = self
            .service
            .get()
            .and_then(std::sync::Weak::upgrade)
            .zip(self.cluster.as_ref())
        else {
            return Instant::now();
        };
        let wait = cluster.restore_wait();
        let (until, first) = inner.restore_waits.begin(&self.address, restore, wait);
        if first && left(until).is_some() {
            tracing::info!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), seconds = seconds(wait), "the actor was restored: it answers 503 until no call sent before that can still start");
            let (inner, address) = (Arc::downgrade(&inner), self.address.clone());
            let restore = restore.to_owned();
            tokio::spawn(async move {
                tokio::time::sleep_until(until).await;
                let Some(inner) = inner.upgrade() else {
                    return;
                };
                // Deleted, or restored again, whose own job ends it.
                if !inner.restore_waits.is_for(&address, &restore) {
                    return;
                }
                // No room or stopping: the next event finds the wait over.
                let _ = inner
                    .mailboxes
                    .submit_wait(&address, ADMISSION_WAIT, |state: &mut ActorState| {
                        Box::pin(state.end_wait())
                    })
                    .await;
            });
        }
        until
    }

    /// The wait this node began is over. No guest code runs here. An actor
    /// another node took meanwhile is that node's, which waits by its own
    /// clock.
    async fn end_wait(&mut self) {
        if self.live.is_some() || self.ensure_owner().await.is_err() {
            return;
        }
        // Opens the database if it was not.
        self.arm_committed_alarm().await;
        let Some(mut db) = self.db.take() else {
            return;
        };
        let restore = match self.learn_incarnation(&mut db) {
            Ok(()) => self.last_restore(),
            Err(_) => None,
        };
        let waits = restore
            .as_ref()
            .is_some_and(|(r, uncounted)| self.must_wait(&mut db, r, *uncounted) == Ok(true));
        self.db = Some(db);
        let Some((restore, _)) = restore.filter(|_| waits) else {
            // Deleted elsewhere, or waited for: not this node's to keep.
            self.forget_wait();
            return;
        };
        // Restored again elsewhere meanwhile: begun now, and not over.
        if left(self.begin_wait(&restore)).is_some() {
            return;
        }
        if self
            .write_host_meta(
                KEY,
                over(&restore),
                "recording that a restore's wait is over",
            )
            .await
        {
            tracing::info!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), "the restored actor's wait is over: it runs again");
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_wait_counts_from_the_first_load_and_anew_for_another_restore() {
        let waits = Waits::default();
        let x = ActorAddress::new("t", "c", "x").unwrap();
        let wait = Duration::from_secs(31);
        let start = Instant::now();
        assert_eq!(waits.begin(&x, "1 a", wait), (start + wait, true));
        assert_eq!(waits.waiting(), 1);
        tokio::time::advance(Duration::from_secs(30)).await;
        assert_eq!(waits.begin(&x, "1 a", wait), (start + wait, false));
        assert_eq!(waits.left(&x), Some(Duration::from_secs(1)));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!((waits.left(&x), waits.waiting()), (None, 0));
        assert_eq!(waits.begin(&x, "1 a", wait), (start + wait, false));
        let again = Instant::now();
        assert_eq!(waits.begin(&x, "2 b", wait), (again + wait, true));
        // A deleted actor's is not its next life's.
        waits.forget(&x);
        assert_eq!((waits.left(&x), waits.waiting()), (None, 0));
        assert!(!waits.is_for(&x, "2 b"));
        waits.begin(&x, "2 b", wait);
        // Old ones go when another begins.
        tokio::time::advance(wait + FORGOTTEN_AFTER).await;
        let y = ActorAddress::new("t", "c", "y").unwrap();
        waits.begin(&y, "3 c", wait);
        assert_eq!(waits.lock().len(), 1);
    }

    #[test]
    fn the_retry_time_is_rounded_up() {
        for (left, header) in [
            (Duration::from_millis(1), "1"),
            (Duration::from_secs(1), "1"),
            (Duration::from_millis(30_001), "31"),
        ] {
            let r = waiting_response(left, true);
            assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(r.headers()[hyper::header::RETRY_AFTER], header);
            assert!(!peer_failed(&r));
            assert!(
                !waiting_response(left, false)
                    .headers()
                    .contains_key(crate::cluster::ACTOR_BUSY)
            );
        }
    }
}
