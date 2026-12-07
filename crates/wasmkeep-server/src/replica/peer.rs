//! The owner's side of a tenure with a witness ([ADR 0046]): a write
//! acknowledged once another node holds it.
//!
//! A hold whose tenure names a witness, in a class that uses the level,
//! ships each segment twice, in order: appended to the witness, and queued
//! for the bucket, which its uploader task sends one at a time, as a
//! strict hold would. The write is acknowledged at the witness's answer
//! when the answer is "held", the backlog counting the segment is within
//! 4 MiB and 2 s, and the hold is still valid, read under the hold cell's
//! lock after the round trip; otherwise it waits until the backlog is back
//! within the bounds or its own segment has landed, whichever comes first
//! (that is the strict acknowledgement). The rules themselves are
//! `wasmkeep_cluster::backlog`, which the simulation drives too.
//!
//! - The hold's acknowledged head, and so its recorded head (ADR 0035),
//!   moves at the acknowledgement: at the witness's answer for a write the
//!   witness holds.
//! - A witness that does not answer within a second, or answers with an
//!   error, ends the level for the tenure: every later write waits for the
//!   bucket. "No room" keeps the level: that write waits, the next asks
//!   again.
//! - When the bucket holds a segment the witness held, the witness is told
//!   (`landed`) in the background, never at a write's expense (after the
//!   level ended too, so that it drops what it held). One that reached the
//!   bucket without the
//!   witness ("no room", a segment larger than the backlog's bound, which
//!   is never sent, a reset or a first snapshot) leaves the witness's head
//!   behind: its landing is owed, and told before the next append.
//! - Once the level ended there is no next append: a landing still owed is
//!   told in the background like the others, since the witness may hold a
//!   segment whose answer came late or never. When the hold ends, the last
//!   landing of the tenure is told once more, for the ones that were lost:
//!   a witness told nothing keeps those bytes, and they count against what
//!   it may hold.
//! - Once the backlog is empty the hold is marked drained: its release then
//!   names neither the witness nor a tail (rule 5). A hold that ends with a
//!   backlog releases its witness as a tail at its own generation.
//! - A failed upload stops the uploads for good: replication has failed,
//!   the actor is given up, and the backlog stays on the witness for the
//!   takeover to carry to the bucket.
//! - `storage.flush`, a snapshot, a reset and `delete-self-durable` wait
//!   for an empty backlog first ([`Replica::drain_backlog`]): their
//!   meaning does not change.
//!
//! The witness's calls are behind [`WitnessCalls`]: the node's client is
//! `cluster::witness_client`, tests use doubles. The witness is named in
//! the record at acquisition (`LeaseHold::acquire_for`), and the takeover
//! that resolves a tail is `replica::takeover`. A tenure whose record names
//! a witness it does not start on (the level refused) is strict, and
//! drained at every acknowledgement ([`Replica::bucket_acknowledged`]).
//!
//! [ADR 0046]: ../../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::sync::Mutex as SyncMutex;
use std::time::Duration;

use futures_util::future::BoxFuture;
use wasmkeep_cluster::backlog::Queue;
use wasmkeep_cluster::recorded_head::Witness;
use wasmkeep_cluster::witness::{self as wire, ANSWER_WAIT, Answer, Decision, WitnessReply};

use super::*;

/// The witness's two calls the owner makes (ADR 0046): `append` a segment,
/// and tell it a position `landed` in the bucket. An `Err` is an error
/// answer or no answer at all; the caller bounds each call by
/// [`ANSWER_WAIT`].
pub(crate) trait WitnessCalls: Send + Sync + std::fmt::Debug {
    /// Whether `witness` takes a landing told outside the level (after the
    /// level ended, at the end of the hold): its node announces
    /// `witness-landings` now. A witness of 0.12.0 does not, and is told
    /// only what that version's owner told it.
    fn takes_late_landings(&self, witness: Witness) -> bool;
    /// Asks `witness` to hold `append`.
    fn append(
        &self,
        witness: Witness,
        append: wire::Append,
    ) -> BoxFuture<'static, Result<Answer, String>>;
    /// Tells `witness` the bucket holds `actor`'s tenure `generation` up
    /// to `at`.
    fn landed(
        &self,
        witness: Witness,
        actor: String,
        generation: u64,
        at: wire::Position,
    ) -> BoxFuture<'static, Result<(), String>>;
}

/// A tenure's level (ADR 0046): its witness and the calls that reach it.
/// Fixed for the hold, set when it is acquired.
#[derive(Debug, Clone)]
pub(crate) struct PeerLevel {
    /// The witness the hold's record names.
    pub(crate) witness: Witness,
    /// How the owner reaches it.
    pub(crate) calls: Arc<dyn WitnessCalls>,
}

/// What a segment of the backlog keeps until it lands: its key and bytes,
/// and its charge on the node's upload budget.
struct Queued {
    key: String,
    bytes: Vec<u8>,
    _permit: BudgetPermit,
}

impl std::fmt::Debug for Queued {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queued")
            .field("key", &self.key)
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

/// What the replica and its uploader share.
#[derive(Debug)]
struct Shared {
    /// Taken before the hold cell's lock, never across an await.
    queue: SyncMutex<Queue<Queued>>,
    /// Bumped at every change the waiters care for: a segment queued, one
    /// landed, the uploads stopped.
    changed: watch::Sender<u64>,
    /// The origin of the backlog's clock.
    base: tokio::time::Instant,
    /// Whether the witness was asked to hold anything in this tenure.
    asked: std::sync::atomic::AtomicBool,
    /// The last segment the witness was asked to hold.
    last_asked: std::sync::atomic::AtomicU64,
    /// Whether a landing at or past [`Self::last_asked`] was told after
    /// the level ended: the witness holds nothing later, so the landings
    /// that follow are not told.
    late_told: std::sync::atomic::AtomicBool,
}

impl Shared {
    fn queue(&self) -> std::sync::MutexGuard<'_, Queue<Queued>> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.base.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn bump(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }
}

/// Every live backlog of this process, for the gauges.
static BACKLOGS: SyncMutex<Vec<std::sync::Weak<Shared>>> = SyncMutex::new(Vec::new());

/// The largest backlog of one actor in bytes, and the oldest segment's age
/// in ms among them (ADR 0046's amendment: per node, the highest among its
/// actors).
pub(crate) fn backlog_gauges() -> (usize, u64) {
    let mut all = BACKLOGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    all.retain(|w| w.strong_count() > 0);
    all.iter()
        .filter_map(std::sync::Weak::upgrade)
        .fold((0, 0), |(bytes, age), shared| {
            let now = shared.now_ms();
            let b = shared.queue().bounds(now);
            (
                bytes.max(b.bytes),
                age.max(u64::try_from(b.oldest_age.as_millis()).unwrap_or(u64::MAX)),
            )
        })
}

/// Why a tenure of a `peer-held` class is strict, as the gauge's `reason`
/// labels it: `unnamed` (its record names no witness: the gate of
/// `wasmkeep-owner 3` closed, no peer could be the witness, or this node
/// withholds the word), `tail` (it carried a tail: rule 4), `refused` (its
/// record names a witness the level did not start on), `ended` (the
/// witness failed or went silent, or the uploads stopped, during the
/// tenure).
const STRICT_REASONS: [&str; 4] = ["unnamed", "tail", "refused", "ended"];

/// One resident tenure, for `wasmkeep_witness_tenures`: made when the hold
/// is restored, kept by the hold, gone with it. Nothing on a write's path
/// touches it; the gauge reads the backlog's state at scrape time.
#[derive(Debug)]
pub(crate) struct TenureMark {
    /// The app's labels and the class's.
    labels: String,
    /// Whether the hold runs a `peer-held` class's mode now (a deploy can
    /// switch a strict hold's mode).
    peer_held: std::sync::atomic::AtomicBool,
    /// The level's backlog, if the level started.
    backlog: Option<std::sync::Weak<Shared>>,
    /// Why it is strict from the start, if the level did not start.
    strict: &'static str,
}

impl TenureMark {
    /// The hold now runs a `peer-held` class's mode, or no longer does.
    pub(crate) fn set_peer_held(&self, peer_held: bool) {
        self.peer_held
            .store(peer_held, std::sync::atomic::Ordering::Relaxed);
    }

    /// `None` if not counted; else its level and, if strict, why.
    fn level(&self) -> Option<Option<&'static str>> {
        if !self.peer_held.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let Some(backlog) = &self.backlog else {
            return Some(Some(self.strict));
        };
        // A level whose backlog is gone with its hold: not resident.
        let shared = backlog.upgrade()?;
        let queue = shared.queue();
        Some((queue.level_ended() || queue.stopped().is_some()).then_some("ended"))
    }
}

/// Every resident tenure of this process, and the classes counted so far
/// (each keeps its series at 0 once it has none).
static TENURES: SyncMutex<(
    Vec<std::sync::Weak<TenureMark>>,
    std::collections::BTreeSet<String>,
)> = SyncMutex::new((Vec::new(), std::collections::BTreeSet::new()));

/// `wasmkeep_witness_tenures`: per app and class counted so far, the
/// resident tenures at the level (`level="peer"`) and those strict, by
/// reason (`level="strict"`), as rendered labels and counts. Read at
/// scrape time: each backlog's lock is taken briefly, as the backlog's
/// gauges take it.
pub(crate) fn tenure_gauges() -> Vec<(String, u64)> {
    let mut counts: std::collections::BTreeMap<(String, Option<&'static str>), u64> =
        std::collections::BTreeMap::new();
    let marks: Vec<Arc<TenureMark>> = {
        let mut all = TENURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        all.0.retain(|w| w.strong_count() > 0);
        all.0.iter().filter_map(std::sync::Weak::upgrade).collect()
    };
    let mut seen = Vec::new();
    for mark in &marks {
        if let Some(level) = mark.level() {
            seen.push(mark.labels.clone());
            *counts.entry((mark.labels.clone(), level)).or_default() += 1;
        }
    }
    let classes = {
        let mut all = TENURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        all.1.extend(seen);
        all.1.clone()
    };
    let mut out = Vec::new();
    for class in classes {
        let n = |level| counts.get(&(class.clone(), level)).copied().unwrap_or(0);
        out.push((format!("{class},level=\"peer\""), n(None)));
        for reason in STRICT_REASONS {
            out.push((
                format!("{class},level=\"strict\",reason=\"{reason}\""),
                n(Some(reason)),
            ));
        }
    }
    out
}

/// A replica's level: the backlog and its uploader task, which ends with
/// it (no upload outlives the hold that started it).
#[derive(Debug)]
pub(super) struct Peer {
    level: PeerLevel,
    /// The actor as the witness names it: its history prefix.
    actor: String,
    /// The tenure's generation.
    generation: u64,
    shared: Arc<Shared>,
    uploader: tokio::task::JoinHandle<()>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.uploader.abort();
        // The end of the hold: the last landing told once more. A `landed`
        // is best effort, and one that was lost left bytes on the witness
        // that nothing else of this tenure will drop.
        if !self.shared.asked.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let Some(txid) = self.shared.queue().bucket_head() else {
            return;
        };
        if self.level.calls.takes_late_landings(self.level.witness)
            && tokio::runtime::Handle::try_current().is_ok()
        {
            tell_landed(&self.level, &self.actor, self.generation, txid);
        }
    }
}

/// Tells the witness a landing it is owed once the level ended: only a
/// witness that takes one, and only until a landing at or past the last
/// segment it was asked to hold has been told (it holds nothing later, and
/// every later write of the tenure would otherwise cost it a call).
fn tell_late(shared: &Shared, level: &PeerLevel, actor: &str, generation: u64, txid: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    if shared.late_told.load(Relaxed) || !level.calls.takes_late_landings(level.witness) {
        return;
    }
    if txid >= shared.last_asked.load(Relaxed) {
        shared.late_told.store(true, Relaxed);
    }
    tell_landed(level, actor, generation, txid);
}

/// Tells the witness, in the background, that the bucket holds the tenure
/// up to `txid`. Best effort: a witness that misses it keeps the bytes
/// until the next one, the end of the hold, or a takeover that seals them.
fn tell_landed(level: &PeerLevel, actor: &str, generation: u64, txid: u64) {
    let told = level.calls.landed(
        level.witness,
        actor.to_owned(),
        generation,
        wire::Position { generation, txid },
    );
    tokio::spawn(async move {
        if let Ok(Err(e)) | Err(e) = tokio::time::timeout(ANSWER_WAIT, told)
            .await
            .map_err(|_| "no answer".to_owned())
        {
            tracing::debug!(error = %crate::logging::text(&e), "telling the witness a segment landed failed");
        }
    });
}

fn wire_position(id: SegmentId) -> wire::Position {
    wire::Position {
        generation: id.generation,
        txid: id.txid,
    }
}

impl Peer {
    fn start(level: PeerLevel, actor: String, target: UploadTarget, generation: u64) -> Self {
        let (changed, _) = watch::channel(0);
        let shared = Arc::new(Shared {
            queue: SyncMutex::new(Queue::new()),
            changed,
            base: tokio::time::Instant::now(),
            asked: std::sync::atomic::AtomicBool::new(false),
            last_asked: std::sync::atomic::AtomicU64::new(0),
            late_told: std::sync::atomic::AtomicBool::new(false),
        });
        BACKLOGS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Arc::downgrade(&shared));
        let uploader = tokio::spawn(upload(
            Arc::clone(&shared),
            target,
            level.clone(),
            actor.clone(),
            generation,
        ));
        Self {
            level,
            actor,
            generation,
            shared,
            uploader,
        }
    }

    /// Why the uploads stopped, if they did.
    fn stopped(&self) -> Option<String> {
        self.shared.queue().stopped().map(str::to_owned)
    }

    fn is_empty(&self) -> bool {
        self.shared.queue().is_empty()
    }

    /// Marks the hold drained if nothing is queued.
    pub(super) fn drained_if_empty(&self, lease: &LeaseView) {
        lease.drained_if_empty(&self.shared.queue());
    }

    /// Queues `segment`, asks the witness to hold it, and waits for its
    /// acknowledgement: at the witness's answer, or at its landing.
    async fn hold(
        &self,
        lease: &LeaseView,
        segment: Segment,
        key: String,
        bytes: Vec<u8>,
        position: Position,
        permit: BudgetPermit,
    ) -> Result<(), ReplicaError> {
        let txid = segment.id.txid;
        let append = wire::Append {
            actor: self.actor.clone(),
            generation: segment.id.generation,
            segment: wire_position(segment.id),
            parent: wire::Position {
                generation: segment.parent_generation,
                txid: txid.saturating_sub(1),
            },
            bytes: bytes.clone(),
        };
        // Subscribed before anything can change: no landing is missed.
        let mut changes = self.shared.changed.subscribe();
        // A segment the witness could never hold within the level is not
        // sent: it waits for the bucket, as after "no room".
        let fits = bytes.len() <= wire::ACTOR_BYTES;
        let (ended, owed, late) = {
            let mut queue = self.shared.queue();
            if let Some(reason) = queue.stopped() {
                return Err(ReplicaError::Bucket(reason.to_owned()));
            }
            let len = bytes.len();
            let now = self.shared.now_ms();
            queue.push(
                txid,
                position,
                len,
                now,
                Queued {
                    key,
                    bytes,
                    _permit: permit,
                },
            );
            let ended = queue.level_ended();
            let owed = if ended || !fits {
                None
            } else {
                queue.take_owed()
            };
            (ended, owed, queue.take_owed_after_end())
        };
        self.shared.bump();
        // Owed when the level ended (the answer that ended it came after
        // that landing): no append will carry it.
        if let Some(at) = late {
            tell_late(&self.shared, &self.level, &self.actor, self.generation, at);
        }
        let (reply, elapsed) = if ended {
            (WitnessReply::Pending, Duration::ZERO)
        } else if !fits {
            (WitnessReply::NoRoom, Duration::ZERO)
        } else {
            self.shared
                .asked
                .store(true, std::sync::atomic::Ordering::Relaxed);
            self.shared
                .last_asked
                .store(txid, std::sync::atomic::Ordering::Relaxed);
            let asked = tokio::time::Instant::now();
            let answer = tokio::time::timeout(ANSWER_WAIT, async {
                // A segment that reached the bucket without the witness
                // first: its head must be this append's parent.
                if let Some(at) = owed {
                    self.level
                        .calls
                        .landed(
                            self.level.witness,
                            self.actor.clone(),
                            segment.id.generation,
                            wire::Position {
                                generation: segment.id.generation,
                                txid: at,
                            },
                        )
                        .await
                        .map_err(|e| format!("telling it a segment landed: {e}"))?;
                }
                self.level.calls.append(self.level.witness, append).await
            })
            .await;
            let reply = match answer {
                Ok(Ok(Answer::Held)) => WitnessReply::Held,
                Ok(Ok(Answer::NoRoom)) => WitnessReply::NoRoom,
                Ok(Err(e)) => {
                    tracing::warn!(actor = %crate::logging::text(&self.actor), witness = %self.level.witness.node.as_str(), error = %crate::logging::text(&e), "the witness answered with an error; writes wait for the bucket for the rest of this tenure");
                    WitnessReply::Failed
                }
                Err(_) => {
                    tracing::warn!(actor = %crate::logging::text(&self.actor), witness = %self.level.witness.node.as_str(), "the witness did not answer within a second; writes wait for the bucket for the rest of this tenure");
                    WitnessReply::Pending
                }
            };
            (reply, asked.elapsed())
        };
        let (mut decision, late) = {
            let mut queue = self.shared.queue();
            let now = self.shared.now_ms();
            let decision = lease.answered(&mut queue, txid, reply, elapsed, now);
            (decision, queue.take_owed_after_end())
        };
        // This answer ended the level after its segment landed (or with an
        // earlier landing owed): told now, since no append will carry it.
        if let Some(at) = late {
            tell_late(&self.shared, &self.level, &self.actor, self.generation, at);
        }
        // Held by the witness, yet past the backlog's bounds: it waits for
        // the bucket (the amendment's counted wait).
        if reply == WitnessReply::Held && decision == Decision::Wait {
            crate::metrics::inc(&crate::metrics::METRICS.witness_backlog_waits);
        }
        loop {
            match decision {
                Decision::PeerHeld | Decision::Bucket => return Ok(()),
                Decision::Invalid => return Err(ReplicaError::Late),
                Decision::Wait => {}
            }
            if let Some(reason) = self.stopped() {
                return Err(ReplicaError::Bucket(reason));
            }
            if changes.changed().await.is_err() {
                return Err(ReplicaError::Local("the backlog's uploader ended".into()));
            }
            decision = {
                let mut queue = self.shared.queue();
                let now = self.shared.now_ms();
                lease.recheck(&mut queue, txid, now)
            };
        }
    }

    /// Waits, by `deadline`, for the bucket to hold every segment queued:
    /// `Ok(true)` then, `Ok(false)` past the deadline, an error if the
    /// uploads stopped.
    async fn drain(&self, deadline: Option<tokio::time::Instant>) -> Result<bool, ReplicaError> {
        let mut changes = self.shared.changed.subscribe();
        loop {
            {
                let queue = self.shared.queue();
                if let Some(reason) = queue.stopped() {
                    return Err(ReplicaError::Bucket(reason.to_owned()));
                }
                if queue.is_empty() {
                    return Ok(true);
                }
            }
            let changed = match deadline {
                Some(at) => match tokio::time::timeout_at(at, changes.changed()).await {
                    Ok(changed) => changed,
                    Err(_) => return Ok(false),
                },
                None => changes.changed().await,
            };
            if changed.is_err() {
                return Err(ReplicaError::Local("the backlog's uploader ended".into()));
            }
        }
    }
}

/// The uploader: the oldest segment of the backlog, one at a time, under
/// the same bounds as a strict upload; on its landing the backlog drops it
/// (acknowledging it if nothing did yet) and the witness is told. The
/// first failure stops it for good.
async fn upload(
    shared: Arc<Shared>,
    target: UploadTarget,
    level: PeerLevel,
    actor: String,
    generation: u64,
) {
    let mut changes = shared.changed.subscribe();
    loop {
        let next = {
            let queue = shared.queue();
            if queue.stopped().is_some() {
                return;
            }
            queue
                .front()
                .map(|(txid, q)| (txid, q.key.clone(), q.bytes.clone()))
        };
        let Some((txid, key, bytes)) = next else {
            if changes.changed().await.is_err() {
                return;
            }
            continue;
        };
        // A check, not an advance: the backlog decides what the landing
        // acknowledges, under its own lock.
        let sent = target.put_bounded(&key, bytes, "segment", None).await;
        let outcome = match sent {
            Err(e) => Err(e.to_string()),
            Ok(()) => {
                let mut queue = shared.queue();
                // Told of a segment the witness held, in the background
                // (after the level ended too: it holds the bytes until
                // told); one it did not hold is owed before the next
                // append, or told now if the level ended (its answer may
                // have been late: the witness may hold it all the same).
                match target.lease.landed(&mut queue, txid) {
                    Some(Ok(landed)) => Ok((landed.held, queue.take_owed_after_end())),
                    Some(Err(_)) => Err(ReplicaError::Late.to_string()),
                    None => Err(format!("segment {txid} landed out of order")),
                }
            }
        };
        let tell = match outcome {
            Ok(tell) => tell,
            Err(reason) => {
                tracing::warn!(prefix = %crate::logging::text(&target.prefix), txid, %reason, "an upload of the backlog failed: replication stops, the witness keeps the backlog");
                shared.queue().stop(reason);
                shared.bump();
                return;
            }
        };
        shared.bump();
        match tell {
            (true, _) => tell_landed(&level, &actor, generation, txid),
            (false, Some(at)) => tell_late(&shared, &level, &actor, generation, at),
            (false, None) => {}
        }
    }
}

impl Replica {
    /// Starts the level for this hold (ADR 0046) with `level`'s witness:
    /// right after the restore, before anything is shipped. Refused (and
    /// the tenure stays strict) unless the hold names that witness and
    /// carries no tail (rule 4), or if it was started already.
    pub(crate) fn start_peer_held(&mut self, level: PeerLevel) -> bool {
        let named = self
            .lease
            .peers()
            .is_some_and(|p| p.tail.is_none() && p.witness == Some(level.witness));
        if !named || self.peer.is_some() || self.in_flight.is_some() {
            return false;
        }
        // Its name on the witness, relative to the app (the witness puts
        // the signed app in front); none valid: a strict tenure.
        let Some(actor) = crate::cluster::witness_actor(&self.address) else {
            return false;
        };
        let peer = Peer::start(level, actor, self.target(), self.generation);
        // Nothing queued yet: a release now names no witness.
        peer.drained_if_empty(&self.lease);
        self.peer = Some(peer);
        true
    }

    /// The mark of this tenure for `wasmkeep_witness_tenures`, under the
    /// app's labels `app` and its class, counted while `peer_held` (the
    /// hold runs a `peer-held` class's mode): at the level if it started,
    /// else strict for the reason its record gives. Made once the level
    /// is settled, right after the restore; the hold keeps it.
    pub(crate) fn tenure_mark(&self, app: &str, peer_held: bool) -> Arc<TenureMark> {
        let strict = match self.lease.peers() {
            _ if self.peer.is_some() => "",
            Some(p) if p.tail.is_some() => "tail",
            Some(p) if p.witness.is_some() => "refused",
            _ => "unnamed",
        };
        let mark = Arc::new(TenureMark {
            labels: crate::metrics::labels_in(app, &[("class", self.address.class())]),
            peer_held: std::sync::atomic::AtomicBool::new(peer_held),
            backlog: self.peer.as_ref().map(|p| Arc::downgrade(&p.shared)),
            strict,
        });
        let mut all = TENURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Pruned here too, amortized, so that a node never scraped keeps
        // only its live tenures and a bounded slack.
        if all.0.len() == all.0.capacity() {
            all.0.retain(|w| w.strong_count() > 0);
        }
        all.0.push(Arc::downgrade(&mark));
        drop(all);
        mark
    }

    /// Uploads to `store` from now on (tests: a bucket held still).
    #[cfg(test)]
    pub(crate) fn use_store(&mut self, store: Arc<dyn ObjectStore>) {
        self.store = store;
    }

    /// After a write the bucket acknowledged alone, at `at` (a reset, a
    /// first snapshot): with the level, the witness is owed that landing
    /// before the next append, and the hold is drained if its backlog is
    /// empty; without it (a tenure whose record names a witness it never
    /// started on), it is drained, since nothing of it is on the witness
    /// (rule 5).
    pub(crate) fn bucket_acknowledged(&self, at: Option<SegmentId>) {
        match &self.peer {
            Some(peer) => {
                if let Some(at) = at.filter(|a| a.generation == self.generation) {
                    peer.shared.queue().bypassed(at.txid);
                }
                peer.drained_if_empty(&self.lease);
            }
            None => self.lease.drained_strict(),
        }
    }

    /// Whether the bucket holds every write this hold acknowledged.
    pub(crate) fn backlog_empty(&self) -> bool {
        self.peer.as_ref().is_none_or(Peer::is_empty)
    }

    /// Takes a stop of the backlog's uploads into `failed`: the actor is
    /// then given up at its next boundary.
    pub(crate) fn settle_peer(&mut self) {
        if let Some(reason) = self.peer.as_ref().and_then(Peer::stopped) {
            self.fail(reason);
        }
    }

    /// Waits, by `deadline`, for an empty backlog: `Ok(true)` with every
    /// acknowledged write in the bucket (at once without a witness),
    /// `Ok(false)` past the deadline, an error (replication stopped) if an
    /// upload failed.
    pub(crate) async fn drain_backlog(
        &mut self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<bool, ReplicaError> {
        let Some(peer) = &self.peer else {
            return Ok(true);
        };
        let drained = peer.drain(deadline).await;
        if let Err(e) = &drained {
            self.fail(e.to_string());
        }
        drained
    }

    /// [`Self::ship`] at this level: the segment queued for the bucket and
    /// appended to the witness, acknowledged as the module says.
    pub(super) async fn ship_peer(&mut self, changes: &Changes) -> Result<(), ReplicaError> {
        let (segment, bytes) = self.segment_for(changes).await?;
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let permit = crate::actor::reserve_upload(&self.app, len).await?;
        let position = position_of(segment.id, changes.post_apply);
        // As an inline upload: failed until acknowledged, so a write cut
        // half-way stops replication.
        self.fail(INTERRUPTED);
        self.in_flight = Some(segment.id);
        let Some(peer) = &self.peer else {
            return Err(ReplicaError::Local("no witness".into()));
        };
        let held = peer
            .hold(
                &self.lease,
                segment,
                segment_key(&segment),
                bytes,
                position,
                permit,
            )
            .await;
        self.in_flight = None;
        if let Err(e) = held {
            self.fail(e.to_string());
            return Err(e);
        }
        self.shipped(segment.id, changes.post_apply).await
    }
}
