//! Uploading segments: the bounded, retried put and its read-back.

use super::*;
use crate::sealed;

/// A segment upload (one transaction, usually a few pages) is bounded too:
/// an attempt the bucket has not answered within this, plus a second per
/// started megabyte, is given up and sent again, the next attempt allowed
/// twice as long, up to [`UPLOAD_ATTEMPTS`] times. Without it one hung PUT
/// waited for the client's own 30 s timeout, the event was cut and the
/// actor given up (seen in a smoke run against a real bucket).
///
/// An attempt here is one call to the bucket's client, which may send
/// more than one request within it: after an error answer (a 5xx, 429 or
/// 408) or a request it could not send, it pauses and sends again. It
/// has a timeout of its own on each request, 30 s from connecting to the
/// last byte of the answer (its default, which `wasmkeep serve` leaves
/// as the environment has it), and a conditional create that times out,
/// or whose connection breaks, it does not send again: the call fails.
/// So the bound above is the only limit on an attempt (one answered with
/// errors can hold several requests and last past 30 s where the bound
/// allows), and 30 s is the limit on a request: the second per megabyte
/// gives a first attempt's request more time up to 25 MB and no further,
/// and an object the bucket cannot take within 30 s in one request is
/// never uploaded, whatever the deadline allows.
///
/// An actor's first snapshot and the one after a delete (the whole
/// database) are uploaded under these bounds; a periodic snapshot under
/// shorter ones, see [`periodic_snapshot_bound`]. An upload holds the
/// actor's replica, and with it the actor, until it ends.
pub(super) const UPLOAD_IDLE: std::time::Duration = std::time::Duration::from_secs(5);
/// Attempts per upload before it fails (a segment's stops replication;
/// a periodic snapshot has one, and is tried again later).
pub(super) const UPLOAD_ATTEMPTS: u32 = 3;
/// The whole upload (every attempt and any read-back) ends within this
/// many [`UPLOAD_IDLE`]s, plus the same second per started megabyte: 21 s
/// for a segment under a megabyte, so one stalled upload leaves an event
/// (30 s) some room; the bound is per upload, not per event. The last
/// attempt has whatever is left. Attempts before it are cut at their
/// limit even while moving, so a multi-megabyte upload slower than about
/// a megabyte a second still fails, as it did under the client's 30 s.
pub(super) const UPLOAD_BUDGET_IDLES: u32 = 4;

/// A file longer than this is sealed on a blocking thread: at this size it
/// takes about a tenth of a millisecond.
const SEAL_INLINE: usize = 256 << 10;

/// What [`Replica::put_bounded`] uploads with: the bucket, the actor's
/// history prefix, the hold's validity and the attempt's base bound; and what
/// the actor's history is sealed with.
#[derive(Debug, Clone)]
pub(super) struct UploadTarget {
    store: Arc<dyn ObjectStore>,
    sealing: Arc<Sealing>,
    address: ActorAddress,
    pub(super) prefix: String,
    pub(super) lease: LeaseView,
    pub(super) upload_idle: std::time::Duration,
}

impl UploadTarget {
    /// Uploads to `store` under `prefix` while `lease` is valid, with the
    /// base bound [`UPLOAD_IDLE`]: a takeover's uploads of a tail (ADR 0046).
    pub(super) fn new(
        cluster: &Cluster,
        address: &ActorAddress,
        prefix: String,
        lease: LeaseView,
    ) -> Self {
        Self {
            store: Arc::clone(&cluster.store),
            sealing: Arc::clone(cluster.sealing()),
            address: address.clone(),
            prefix,
            lease,
            upload_idle: UPLOAD_IDLE,
        }
    }

    /// The bytes that an encoder of this history leaves free at its end:
    /// [`Changes::to_ltx_with_room`].
    pub(super) fn room(&self) -> usize {
        self.sealing.room()
    }

    /// Before a file of this history is encoded: how the app is encrypted, if this node has
    /// to look again before it writes.
    pub(super) async fn catches_up(&self) {
        self.sealing.catches_up().await;
    }

    /// The same on the worker of a database.
    pub(super) fn waits_for_a_look(&self) {
        self.sealing.waits_for_a_look();
    }

    /// The object `key` of the LTX file `ltx`: what an upload takes. Made once:
    /// see [`HistoryObject`].
    pub(super) fn seal_now(
        &self,
        writer: Writer,
        key: String,
        ltx: Vec<u8>,
    ) -> Result<HistoryObject, ReplicaError> {
        Ok(self.sealing.seal(writer, |key| self.name(key), key, ltx)?)
    }

    /// [`Self::seal_now`], for an async thread.
    pub(super) async fn seal(
        &self,
        writer: Writer,
        key: String,
        ltx: Vec<u8>,
    ) -> Result<HistoryObject, ReplicaError> {
        self.catches_up().await;
        if ltx.len() <= SEAL_INLINE || self.room() == 0 {
            return self.seal_now(writer, key, ltx);
        }
        let target = self.clone();
        tokio::task::spawn_blocking(move || target.seal_now(writer, key, ltx))
            .await
            .map_err(|e| ReplicaError::Local(format!("sealing: {e}")))?
    }

    /// One segment of a tail to the bucket, `held` being what its witness held of
    /// it: as its owner made it, or, in an app whose state is encrypted, sealed
    /// again under the data key in use if that is another, or none. What the
    /// owner sealed may be under a number that nobody takes by now: it was not in
    /// the bucket when a rotation or a conversion ended there, and its owner, dead
    /// since, reported nothing.
    ///
    /// The owner, or a taker before this one, may have landed the same segment
    /// with other bytes: it counts if it holds the same file.
    ///
    /// # Errors
    /// As [`Self::put_bounded`]; or neither can be opened here.
    pub(super) async fn put_tail(&self, key: String, held: Vec<u8>) -> Result<(), ReplicaError> {
        let location = StorePath::from(format!("{}{key}", self.prefix));
        let held = bytes::Bytes::from(held);
        let name = || self.name(&key);
        let under = Sealing::number_of(&held);
        let mut ltx = None;
        if under != self.sealing.number() {
            let opened = self.sealing.open_held(name, &location, held.clone());
            ltx = Some(opened.await?);
        }
        let object = match ltx {
            // Opening it may have taught this node a line that it had not read.
            Some(ltx) if under != self.sealing.number() => {
                let key = key.clone();
                self.seal(Writer::WitnessTail, key, ltx.into()).await?
            }
            _ => self.pass_on(key.clone(), held.to_vec())?,
        };
        let sent = self.put_bounded(object, "witness tail", None).await;
        if !matches!(sent, Err(ReplicaError::Exists)) || self.sealing.number().is_none() {
            return sent;
        }
        if self.holds(&key, held).await? {
            tracing::info!(object = %location, "a segment of the tail was in the bucket already, sealed otherwise");
            let still = self.lease.acknowledge(None);
            return still.map_err(|_| ReplicaError::Late);
        }
        sent
    }

    /// Whether the object `key` in the bucket holds the same file as `held`, its
    /// witness's copy, and the app takes it there.
    ///
    /// # Errors
    /// The app takes the one in the bucket no more, or one of them does not open.
    pub(super) async fn holds(&self, key: &str, held: bytes::Bytes) -> Result<bool, ReplicaError> {
        let location = StorePath::from(format!("{}{key}", self.prefix));
        let name = || self.name(key);
        // One may be sealed and the other not.
        let most = (held.len() + sealed::OVERHEAD) as u64;
        let head = tokio::time::timeout(self.upload_idle, self.store.head(&location));
        let size = match head.await {
            Ok(Ok(meta)) => meta.size,
            Ok(Err(e)) => return Err(ReplicaError::Bucket(e.to_string())),
            Err(_) => return Err(ReplicaError::Bucket(format!("{location}: no answer"))),
        };
        if size > most {
            return Ok(false);
        }
        let there = get_expected(&self.store, &location, size).await?;
        // By the bucket's rules, whatever was looked at before.
        let there = self
            .sealing
            .open_stored(name, &location, there, most)
            .await?;
        let ours = self.sealing.open_held(name, &location, held).await?;
        Ok(there == ours)
    }

    fn name(&self, key: &str) -> sealed::ObjectName {
        self.sealing.name_of(&self.address, key)
    }

    /// The object `key`, of the bytes a witness held.
    pub(super) fn pass_on(
        &self,
        key: String,
        bytes: Vec<u8>,
    ) -> Result<HistoryObject, ReplicaError> {
        Ok(self.sealing.pass_on(key, bytes)?)
    }

    /// One request of `object`, to `location`: a create. **Every request of an
    /// actor's history is made here**, and none for an object that its app does
    /// not take ([`Sealing::sends`]).
    ///
    /// Given up as soon as the hold's lease is not valid any more, and not sent at
    /// all by a process that was paused until then ([`LeaseView::while_valid`]): the
    /// client sends a request again by itself after an error, for minutes, and an
    /// upload of `n` megabytes is tried for `20 + n` seconds. A restore of the whole
    /// app waits 41 s after the lease's last write, then writes these keys again. Its
    /// outcome is then unknown, as that of one without an answer: it may have
    /// landed.
    pub(super) fn create<'a>(
        &'a self,
        location: &'a StorePath,
        object: &HistoryObject,
    ) -> Result<
        impl Future<Output = object_store::Result<object_store::PutResult>> + Send + use<'a>,
        ReplicaError,
    > {
        self.sealing.sends(object)?;
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        let payload = PutPayload::from(object.bytes().clone());
        let sent = self.store.put_opts(location, payload, opts);
        Ok(async move {
            let ended = || object_store::Error::Generic {
                store: "bucket",
                source: "the lease ran out before the answer".into(),
            };
            let answered = self.lease.while_valid(sent).await;
            answered.unwrap_or_else(|| Err(ended()))
        })
    }

    /// Another object is at `location`: that it exists, if it is one that the
    /// app takes. One that it takes no more is not "already there": relied on,
    /// what it stands for would be deleted.
    async fn other(&self, location: &StorePath, until: tokio::time::Instant) -> Result<(), String> {
        let looked = async {
            if self.sealing.looks_first() {
                self.sealing.takes(self.store.as_ref(), location).await
            } else {
                self.store.head(location).await.map(|_| true)
            }
        };
        match tokio::time::timeout_at(until, looked).await {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => {
                tracing::error!(object = %location, "an object that the app takes no more has this name: it landed after the end of a key rotation or of a conversion. Move it aside, under a name of its own outside of the app's state, and keep it: it may hold a write that was acknowledged");
                Err("an object that the app takes no more has its name".into())
            }
            Ok(Err(e)) => Err(format!("refused as existing, then: {e}")),
            Err(_) => Err("refused as existing, then no answer in time".into()),
        }
    }

    /// A periodic snapshot's upload: one conditional create (one call
    /// to the client, which may send it again after an error answer),
    /// given up after `bound` and not called again, then the
    /// acknowledgement rule as
    /// in [`Self::put_bounded`]. What is given up may still land: no
    /// restore depends on it, and a delete's second erase removes one
    /// that lands after the delete's own erase (`ClusterConfig::late_landing`).
    /// A create refused as existing counts as "already there" only if the
    /// object is seen within the same bound.
    pub(super) async fn put_once(
        &self,
        object: HistoryObject,
        bound: std::time::Duration,
    ) -> Result<(), ReplicaError> {
        use tokio::time::timeout_at;
        // As in `put_bounded_attempts`: the time first, then the lease.
        let until = tokio::time::Instant::now() + bound;
        if !self.lease.is_valid() {
            return Err(ReplicaError::Late);
        }
        let location = StorePath::from(format!("{}{}", self.prefix, object.key()));
        let sent = self.create(&location, &object)?;
        self.lease.sending();
        let reason = match timeout_at(until, sent).await {
            // A snapshot at the head: a check, never an advance.
            Ok(Ok(_)) => return self.acknowledged(None),
            Ok(Err(object_store::Error::AlreadyExists { .. })) => {
                match self.other(&location, until).await {
                    Ok(()) => {
                        // Nothing lands on a key that is taken.
                        self.lease.answered();
                        return Err(ReplicaError::Exists);
                    }
                    Err(why) => why,
                }
            }
            Ok(Err(e)) => e.to_string(),
            Err(_) => format!("no answer within {bound:?}"),
        };
        tracing::warn!(object = %location, what = "snapshot", %reason, "a periodic snapshot's upload was given up");
        Err(ReplicaError::Bucket(format!("{location}: {reason}")))
    }

    /// See [`Replica::put_bounded`].
    pub(super) async fn put_bounded(
        &self,
        object: HistoryObject,
        what: &'static str,
        advance: Option<Position>,
    ) -> Result<(), ReplicaError> {
        self.put_bounded_by(object, what, advance, None).await
    }

    /// The upload's budget for `len` bytes: its base idle bounds plus a
    /// second per started megabyte (what [`Self::put_bounded`] allows).
    pub(super) fn budget_for(&self, len: usize) -> std::time::Duration {
        let megabytes = started_mib(len);
        self.upload_idle
            .saturating_mul(UPLOAD_BUDGET_IDLES)
            .saturating_add(std::time::Duration::from_secs(1).saturating_mul(megabytes))
    }

    /// [`Self::put_bounded`], ending by `cap` at the latest: a batched
    /// segment whose alarm entry went first, within the same budget (ADR
    /// 0034, section 9).
    pub(super) async fn put_bounded_by(
        &self,
        object: HistoryObject,
        what: &'static str,
        advance: Option<Position>,
        cap: Option<tokio::time::Instant>,
    ) -> Result<(), ReplicaError> {
        let started = std::time::Instant::now();
        let mut resends = 0u64;
        let result = self
            .put_bounded_attempts(&object, what, advance, cap, &mut resends)
            .await;
        if what == "segment" {
            crate::metrics::segment_upload(started.elapsed(), resends, result.is_ok());
        }
        result
    }

    /// [`Self::put_bounded_by`]'s attempts; `resends` counts the PUTs sent
    /// again after the first.
    async fn put_bounded_attempts(
        &self,
        object: &HistoryObject,
        what: &'static str,
        advance: Option<Position>,
        cap: Option<tokio::time::Instant>,
        resends: &mut u64,
    ) -> Result<(), ReplicaError> {
        use tokio::time::{Instant, timeout_at};
        // Before the look at the lease: a process paused between the two would have
        // the whole time again from when it wakes.
        let began = Instant::now();
        // Nothing is sent by a hold that ended, the first time as at every
        // resend: a process frozen before this would land its upload
        // whenever it wakes (ADR 0030, section 5, counts on it). (A renewal
        // that read the clock just before the lease ran out, recorded just
        // after, can be refused here though it holds: nothing was
        // sent, and the write is not acknowledged.)
        if !self.lease.is_valid() {
            return Err(ReplicaError::Late);
        }
        let location = StorePath::from(format!("{}{}", self.prefix, object.key()));
        // Shared, not copied, by each attempt.
        let bytes = object.bytes();
        let megabytes = started_mib(bytes.len());
        let per_size = std::time::Duration::from_secs(1).saturating_mul(megabytes);
        let first = self.upload_idle.saturating_add(per_size);
        let budget = self.upload_idle.saturating_mul(UPLOAD_BUDGET_IDLES);
        let deadline = began + budget.saturating_add(per_size);
        let deadline = cap.map_or(deadline, |cap| deadline.min(cap));
        let mut last: String;
        // Attempts given up unanswered; a refusal with nothing there does
        // not count (the attempt it raced may be about to land), it is
        // sent again after a pause that grows, until the deadline.
        let mut stalled = 0;
        let mut pause = self.upload_idle / 10;
        let mut counted = false;
        loop {
            let until = if stalled + 1 >= UPLOAD_ATTEMPTS {
                deadline
            } else {
                deadline.min(Instant::now() + first.saturating_mul(1 << stalled))
            };
            let sent = self.create(&location, object)?;
            if !std::mem::replace(&mut counted, true) {
                self.lease.sending();
            }
            match timeout_at(until, sent).await {
                Ok(Ok(_)) => return self.acknowledged(advance),
                Ok(Err(object_store::Error::AlreadyExists { .. })) => {
                    match self.read_back(&location, bytes, deadline).await {
                        ReadBack::Ours => {
                            tracing::info!(object = %location, what, "an upload had landed unanswered; acknowledged");
                            return self.acknowledged(advance);
                        }
                        // As it says, whoever sent it: but of one that
                        // the app takes no more, that it is there says
                        // nothing.
                        ReadBack::Other if self.sealing.looks_first() => {
                            return Err(match self.other(&location, deadline).await {
                                Ok(()) => {
                                    self.lease.answered();
                                    ReplicaError::Exists
                                }
                                Err(why) => ReplicaError::Bucket(format!("{location}: {why}")),
                            });
                        }
                        ReadBack::Other => {
                            self.lease.answered();
                            return Err(ReplicaError::Exists);
                        }
                        ReadBack::Refused(e) => return Err(e),
                        ReadBack::Missing => {
                            last = "refused as existing, yet not there".into();
                            if !self.lease.is_valid() {
                                last = format!("{last}; the lease ran out meanwhile");
                                break;
                            }
                            *resends += 1;
                            tracing::info!(object = %location, what, reason = %last, "an upload raced an earlier attempt; sending it again");
                            let left = deadline.saturating_duration_since(Instant::now());
                            tokio::time::sleep(pause.min(left)).await;
                            pause = pause.saturating_mul(2).min(self.upload_idle);
                        }
                        // Maybe this upload's own: asked again until the
                        // deadline, as a refusal with nothing there is.
                        ReadBack::Failed(e) => {
                            last = format!("reading back an existing object: {e}");
                            if !self.lease.is_valid() {
                                last = format!("{last}; the lease ran out meanwhile");
                                break;
                            }
                            *resends += 1;
                            tracing::info!(object = %location, what, reason = %last, "an upload's read-back failed; trying again");
                            let left = deadline.saturating_duration_since(Instant::now());
                            tokio::time::sleep(pause.min(left)).await;
                            pause = pause.saturating_mul(2).min(self.upload_idle);
                        }
                        ReadBack::OutOfTime => {
                            last = "reading back an existing object ran out of time".into();
                            break;
                        }
                    }
                }
                Ok(Err(e)) if definite(&e) => {
                    // Refused, and no attempt before it may still land.
                    if stalled == 0 && *resends == 0 {
                        self.lease.answered();
                    }
                    return Err(ReplicaError::Bucket(e.to_string()));
                }
                // A failure a resend may get past (a reset connection, a
                // 5xx once the client's own retries are spent): an attempt
                // used, sent again after a pause; a resend that meets an
                // object it had landed reads it back.
                Ok(Err(e)) => {
                    stalled += 1;
                    last = e.to_string();
                    if stalled >= UPLOAD_ATTEMPTS {
                        break;
                    }
                    if !self.lease.is_valid() {
                        last = format!("{last}; the lease ran out meanwhile");
                        break;
                    }
                    *resends += 1;
                    tracing::info!(object = %location, what, reason = %last, "an upload failed; sending it again");
                    let left = deadline.saturating_duration_since(Instant::now());
                    tokio::time::sleep(pause.min(left)).await;
                    pause = pause.saturating_mul(2).min(self.upload_idle);
                }
                Err(_) => {
                    stalled += 1;
                    last = "no answer in time".into();
                    if stalled >= UPLOAD_ATTEMPTS {
                        break;
                    }
                    *resends += 1;
                    tracing::info!(object = %location, what, reason = %last, "an upload stalled; sending it again");
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            // No resend once the hold may not act: what lands then would
            // not be acknowledged anyway (`Late`), and the event ends.
            if !self.lease.is_valid() {
                last = format!("{last}; the lease ran out meanwhile");
                break;
            }
        }
        tracing::warn!(object = %location, what, reason = %last, "an upload kept failing");
        Err(ReplicaError::Bucket(format!("{location}: {last}")))
    }
}

/// A history position and the database checksum after it, as the hold
/// cell records an acknowledged head (ADR 0035, section 2).
pub(crate) fn position_of(head: SegmentId, checksum: DbChecksum) -> Position {
    if head == EMPTY {
        Position::Empty
    } else {
        Position::Known {
            generation: head.generation,
            txid: head.txid,
            checksum: checksum.value(),
        }
    }
}

/// A failure no resend changes: the bucket refused the request itself (on
/// an upload, `NotFound` is the bucket missing, and a precondition cannot
/// fail a create). An attempt in flight ends with the lease; a pause runs out
/// before a lapse is seen.
pub(super) fn definite(e: &object_store::Error) -> bool {
    matches!(
        e,
        object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. }
            | object_store::Error::NotFound { .. }
            | object_store::Error::InvalidPath { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotImplemented { .. }
            | object_store::Error::NotSupported { .. }
    )
}

impl UploadTarget {
    /// What sits at `location` after a create was refused, read before
    /// `deadline`.
    async fn read_back(
        &self,
        location: &StorePath,
        bytes: &[u8],
        deadline: tokio::time::Instant,
    ) -> ReadBack {
        use tokio::time::timeout_at;
        match timeout_at(deadline, self.store.head(location)).await {
            Err(_) => return ReadBack::OutOfTime,
            Ok(Err(object_store::Error::NotFound { .. })) => return ReadBack::Missing,
            Ok(Err(e)) if definite(&e) => {
                return ReadBack::Refused(ReplicaError::Bucket(e.to_string()));
            }
            Ok(Err(e)) => return ReadBack::Failed(ReplicaError::Bucket(e.to_string())),
            Ok(Ok(meta)) if meta.size != u64::try_from(bytes.len()).unwrap_or(u64::MAX) => {
                return ReadBack::Other;
            }
            Ok(Ok(_)) => {}
        }
        let max = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        match timeout_at(deadline, get_expected(&self.store, location, max)).await {
            Err(_) => ReadBack::OutOfTime,
            Ok(Ok(found)) if found.as_ref() == bytes => ReadBack::Ours,
            // Other bytes, or more of them than this upload sent.
            Ok(Ok(_) | Err(ReplicaError::Restore(_))) => ReadBack::Other,
            Ok(Err(e)) => ReadBack::Failed(e),
        }
    }

    /// The acknowledgement rule: an upload counts only if it completed
    /// while the hold could still act. Checked and, with `advance`, the
    /// hold's acknowledged head moved, in one critical section of the hold
    /// cell (ADR 0035, section 2), so an ending hold freezes it or this is
    /// late.
    fn acknowledged(&self, advance: Option<Position>) -> Result<(), ReplicaError> {
        let acknowledged = self.lease.acknowledge(advance);
        // After it, not before: between the two the hold has its own head.
        self.lease.answered();
        acknowledged.map_err(|_| ReplicaError::Late)
    }
}

/// What a refused create found at its key.
enum ReadBack {
    /// This upload's own bytes: an earlier attempt landed.
    Ours,
    /// Anything else: a conflict.
    Other,
    /// Nothing yet (the refusal raced an attempt still in flight).
    Missing,
    /// The bucket failed the read; a resend may get past it.
    Failed(ReplicaError),
    /// The bucket refused the read itself (permission, authentication):
    /// no resend changes it.
    Refused(ReplicaError),
    /// The upload's deadline passed first.
    OutOfTime,
}

impl Replica {
    /// Uploads one transaction. `Ok` means durable: in the bucket, or, in
    /// a tenure with a witness, held by the witness within the backlog's
    /// bounds ([`super::peer`]). Refuses changes that do not follow the
    /// current head, and anything after a failure.
    pub(crate) async fn ship(&mut self, changes: &Changes) -> Result<(), ReplicaError> {
        if self.peer.is_some() {
            return self.ship_peer(changes).await;
        }
        self.ship_inline(changes).await
    }

    /// Uploads what a capture of the strict database found, `None` included:
    /// `Ok` means that everything committed before the capture is durable.
    ///
    /// `None` alone does not mean that. A capture moves its position on, and
    /// an event cut before its result was in hand loses it: the next capture
    /// finds nothing, though the bucket lacks the commit. So the database
    /// `at` the captured position is compared with the head's, and one that
    /// differs stops replication: the actor is given up and restored from the
    /// bucket. That commit goes with it, but no event was told it is durable.
    pub(crate) async fn ship_captured(
        &mut self,
        changes: Option<&Changes>,
        at: Option<DbChecksum>,
    ) -> Result<(), ReplicaError> {
        let Some(changes) = changes else {
            return self.nothing_lost(at);
        };
        // Any error, one before the upload began too: the capture is used
        // up, so a later event would read a commit the bucket lacks.
        let shipped = self.ship(changes).await;
        shipped.inspect_err(|e| self.fail(e.to_string()))
    }

    /// Whether the database `at` its captured position is the one this
    /// replica holds or has on its way ([`Self::ship_captured`]); replication
    /// stops if it is not.
    pub(crate) fn nothing_lost(&mut self, at: Option<DbChecksum>) -> Result<(), ReplicaError> {
        let (head, shipped) = self.captured();
        if at == Some(shipped) {
            return Ok(());
        }
        let reason = format!(
            "a committed change was captured and never shipped: the database is {:x}, the head {head:?} is {:x}",
            at.map_or(0, DbChecksum::value),
            shipped.value()
        );
        self.fail(reason.clone());
        Err(ReplicaError::Local(reason))
    }

    /// The next segment for `changes`, and its object: refused after a
    /// failure, beside a segment in flight, or when the changes do not
    /// follow the head.
    pub(super) async fn segment_for(
        &mut self,
        changes: &Changes,
    ) -> Result<(Segment, HistoryObject), ReplicaError> {
        self.finish_sidecar().await?;
        self.settle_peer();
        if let Some(reason) = &self.failed {
            return Err(ReplicaError::Local(format!(
                "replication stopped: {reason}"
            )));
        }
        if self.put_back.is_some() {
            // Sent, it would hide for good that the actor was put back. A bug,
            // since whoever opens the database counts it first: a visible one.
            return Err(self.refuse("a segment before the restore of the app is counted".into()));
        }
        self.settle_abandoned();
        // Only a batched segment can be in flight here (a strict `ship`
        // cut half-way left `failed` set, refused above): an inline upload
        // beside it would be a second segment in flight (ADR 0034,
        // section 2), and a mode switch waits for a `Flushed` barrier.
        if let Some(segment) = self.in_flight {
            return Err(self.refuse(format!("a segment while {segment:?} is in flight")));
        }
        if changes.pre_apply != self.checksum {
            // Something committed locally was never shipped: building on
            // the bucket's head now would fork the history.
            self.fail("local changes do not follow the replicated head");
            return Err(ReplicaError::Local(
                "local database is ahead of the bucket".into(),
            ));
        }
        let segment = Segment {
            id: SegmentId {
                generation: self.generation,
                txid: self.next_txid()?,
            },
            parent_generation: self.head.generation,
        };
        let target = self.target();
        target.catches_up().await;
        let (txid, now) = (segment.id.txid, crate::alarm::now_ms_i64());
        let made = match changes.to_ltx_with_room(txid, txid, now, target.room()) {
            Ok(ltx) => {
                let key = segment_key(&segment);
                target.seal(Writer::Segment, key, ltx).await
            }
            Err(e) => Err(ReplicaError::Local(e.to_string())),
        };
        // Committed locally, and nothing of it will ever be sent: as an upload
        // that failed, or this hold would answer reads with what the bucket
        // lacks.
        let object = made.inspect_err(|e| self.fail(e.to_string()))?;
        Ok((segment, object))
    }

    /// One transaction uploaded inline, acknowledged when the bucket
    /// answers: a strict class's every write, and a reset.
    async fn ship_inline(&mut self, changes: &Changes) -> Result<(), ReplicaError> {
        let (segment, object) = self.segment_for(changes).await?;
        // Marked failed until the upload is known to have succeeded, so a
        // cancelled upload (the event was cut mid-way) stops replication;
        // and in flight until it ends, which a cancelled one never does.
        self.fail(INTERRUPTED);
        self.in_flight = Some(segment.id);
        let sent = self
            .put_bounded(
                object,
                "segment",
                Some(position_of(segment.id, changes.post_apply)),
            )
            .await;
        self.in_flight = None;
        if let Err(e) = sent {
            self.fail(e.to_string());
            return Err(e);
        }
        // Acknowledged by the bucket with nothing on the witness: a
        // release names no witness (ADR 0046, rule 5).
        self.bucket_acknowledged(Some(segment.id));
        self.shipped(segment.id, changes.post_apply, AckedBy::Bucket)
            .await
    }

    /// After `segment` was acknowledged: the head, the count towards the
    /// next snapshot, the sidecar.
    pub(super) async fn shipped(
        &mut self,
        segment: SegmentId,
        post_apply: DbChecksum,
        by: AckedBy,
    ) -> Result<(), ReplicaError> {
        self.head = segment;
        self.since_snapshot += 1;
        if let Err(e) = self.record(post_apply, by).await {
            self.fail(e.to_string());
            return Err(e);
        }
        self.failed = None;
        self.batched.shared.failure.send_replace(None);
        Ok(())
    }

    /// Replaces the whole database in the history (after `delete-self`):
    /// one segment holding every page of the new database, applied on top
    /// of the current head, so the current chain ends in the new state.
    ///
    /// Refused, and replication stopped, while a segment is in flight
    /// (ADR 0034, section 7): the reset's key would be that segment's.
    /// It needs no checksum guard: it chains on the acknowledged head's
    /// checksum by construction, whatever the database it replaces.
    pub(crate) async fn ship_reset(&mut self, all: Changes) -> Result<(), ReplicaError> {
        self.ship_reset_if(all, &|| true).await
    }

    /// [`Self::ship_reset`], if `still` says so once all that has to end
    /// before it has ended: right before it is sent. Nothing is, otherwise.
    pub(crate) async fn ship_reset_if(
        &mut self,
        all: Changes,
        still: &(dyn Fn() -> bool + Sync),
    ) -> Result<(), ReplicaError> {
        // A periodic snapshot still uploading ends first: one that landed
        // after the reset (and the erasure after it) would bring back what
        // the reset erases. One whose attempt was given up counts as ended
        // although its request may still land: the delete's second erase
        // covers that (`ClusterConfig::late_landing`). One that has not sent
        // anything yet is given up: the reset replaces what it copied.
        self.periodic_flights.cancel(&self.address);
        self.settle_periodic_upload().await;
        self.finish_sidecar().await?;
        if let Some(reason) = &self.failed {
            return Err(ReplicaError::Local(format!(
                "replication stopped: {reason}"
            )));
        }
        self.settle_abandoned();
        if let Some(segment) = self.in_flight {
            return Err(self.refuse(format!("a reset while segment {segment:?} is in flight")));
        }
        // In a tenure with a witness, only on an empty backlog, and in the
        // bucket before it returns (ADR 0046): its meaning does not change.
        self.drain_backlog(None).await?;
        if !still() {
            return Err(ReplicaError::Local("too late for this reset".into()));
        }
        // The database that would count it is gone with this.
        self.put_back = None;
        let changes = Changes {
            pre_apply: self.checksum,
            ..all
        };
        self.ship_inline(&changes).await
    }

    /// The guard of [`Self::ship_snapshot`] (ADR 0034, section 7): a
    /// snapshot is refused while a segment is in flight, and one labelled
    /// at the head (periodic, after a delete) unless it holds the database
    /// at the head: its post-apply checksum must be the acknowledged
    /// head's. Without it, a snapshot of a database that moved past the
    /// head would be labelled at the head, collection would delete what
    /// lies below it, and the next segment's pre-apply checksum would not
    /// match it: an actor that never restores again. The first snapshot
    /// is at a new position on an empty bucket, and keeps today's rule.
    ///
    /// Neither case can happen with strict writes (a periodic snapshot is
    /// taken right after the event's segment, the one after a delete
    /// right after the reset, and nothing is in flight then): a refusal
    /// is a bug, so it stops replication ([`Self::failed`]) and the actor
    /// is given up as after a failed upload (its next event restores from
    /// the bucket), rather than a history built on a wrong label. Logged
    /// as an error.
    pub(super) fn refuse_unless_at_head(
        &mut self,
        all: &Changes,
        kind: SnapshotKind,
        queued: bool,
    ) -> Result<(), ReplicaError> {
        self.settle_abandoned();
        if let Some(segment) = self.in_flight {
            return Err(self.refuse(format!("a snapshot while segment {segment:?} is in flight")));
        }
        // Its callers wait for an empty backlog first (ADR 0046), but for one
        // whose upload waits for the segment at the head.
        if !queued && !self.backlog_empty() {
            return Err(self.refuse("a snapshot with acknowledged writes not in the bucket".into()));
        }
        if kind != SnapshotKind::First && all.post_apply != self.checksum {
            return Err(self.refuse(format!(
                "a snapshot of database {:x} labelled at head {:?}, whose database is {:x}",
                all.post_apply.value(),
                self.head,
                self.checksum.value()
            )));
        }
        Ok(())
    }

    /// Stops replication for `reason`, a refused snapshot or reset.
    pub(super) fn refuse(&mut self, reason: String) -> ReplicaError {
        tracing::error!(prefix = %crate::logging::text(&self.prefix), head = ?self.head, %reason, "refused: replication stops");
        self.fail(format!("refused: {reason}"));
        ReplicaError::Refused(reason)
    }

    /// See [`UploadTarget::put_once`].
    pub(super) async fn put_once(
        &self,
        object: HistoryObject,
        bound: std::time::Duration,
    ) -> Result<(), ReplicaError> {
        self.target().put_once(object, bound).await
    }

    pub(super) async fn record(
        &mut self,
        sum: DbChecksum,
        by: AckedBy,
    ) -> Result<(), ReplicaError> {
        self.checksum = sum;
        let (path, head) = (self.db_path.clone(), self.head);
        tokio::task::spawn_blocking(move || write_sidecar(&path, head, sum, by, false))
            .await
            .map_err(|e| ReplicaError::Local(e.to_string()))?
    }

    /// A segment's upload, or a first or after-delete snapshot's (`what`,
    /// for the log): a
    /// conditional create, each attempt bounded and sent again when the
    /// bucket does not answer, the whole upload within one deadline, then
    /// the acknowledgement rule: the upload counts only if it completed
    /// while the lease was still valid. A resend that finds the object (an
    /// earlier attempt landed with its reply lost, or the client's own
    /// retry did) reads it back: this upload's own bytes are acknowledged,
    /// as any landed upload is; anything else is a conflict. Nobody else
    /// writes these bytes at this key, which names this hold's generation
    /// and the transaction, and every attempt sends the same bytes (a
    /// snapshot's carry the time it was taken, so one taken again at the
    /// same position is a conflict, which its caller reads as "already
    /// there"). A refusal with nothing there yet (a bucket answering 409
    /// to a create racing an earlier attempt still in flight) is sent
    /// again.
    ///
    /// `advance`: the position this upload makes durable, which its
    /// acknowledgement moves the hold's head to; `None` for an upload at
    /// the head (ADR 0035, section 2).
    pub(super) async fn put_bounded(
        &self,
        object: HistoryObject,
        what: &'static str,
        advance: Option<Position>,
    ) -> Result<(), ReplicaError> {
        self.target().put_bounded(object, what, advance).await
    }

    /// What an upload needs of this replica, owned: a batched segment's
    /// upload runs on a task of its own, after the event that captured it
    /// (ADR 0034, section 2).
    pub(super) fn target(&self) -> UploadTarget {
        UploadTarget {
            store: Arc::clone(&self.store),
            sealing: Arc::clone(&self.sealing),
            address: self.address.clone(),
            prefix: self.prefix.clone(),
            lease: self.lease.clone(),
            upload_idle: self.upload_idle,
        }
    }
}

impl From<NotSealed> for ReplicaError {
    fn from(e: NotSealed) -> Self {
        match e {
            NotSealed::Refused(why) => Self::Keys(why),
            NotSealed::Failed(_) => Self::Local(e.to_string()),
        }
    }
}

#[cfg(test)]
mod longest_tests {
    use super::*;

    #[test]
    fn an_upload_of_the_largest_database_ends_well_before_a_leftover_is_removed() {
        use std::time::Duration;
        let largest = wasmkeep_storage::StorageConfig::new("").max_db_bytes;
        // Twice its size: an upload is a copy of its pages, with headers.
        let seconds = u64::from(started_mib(largest * 2));
        let upload = UPLOAD_IDLE * UPLOAD_BUDGET_IDLES + Duration::from_secs(seconds);
        let lands = upload + crate::cluster::LATE_LANDING;
        let age = crate::cluster::ALARM_LEFTOVER_AGE;
        assert!(lands < age, "{lands:?}");
        let removed = Duration::from_millis(wasmkeep_cluster::removal::MIN_AGE_MS);
        assert!(age * 2 <= removed, "{removed:?}");
    }
}
