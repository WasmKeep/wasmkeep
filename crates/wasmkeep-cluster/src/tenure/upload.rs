//! An object of a hold's own to the actor's history, sent again until it is known to be there
//! or its time is over, and what then counts as acknowledged.
//!
//! The simulations run all of it but the branch of [`HistoryStore::looks_first`], an app whose
//! state is encrypted: that one has the server's tests of sealed histories alone.

use std::fmt::Display;
use std::pin::{Pin, pin};
use std::time::Duration;

use futures_util::future::{Either, select};

#[cfg(madsim)]
use super::Stall;
use super::{LeaseView, Timer};
use crate::lease::Clock;
use crate::recorded_head::Position;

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
/// last byte of the answer (its default), and a conditional create that times out,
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
/// a shorter one. An upload holds the
/// actor's replica, and with it the actor, until it ends.
pub const UPLOAD_IDLE: Duration = Duration::from_secs(5);
/// Attempts per upload before it fails (a segment's stops replication;
/// a periodic snapshot has one, and is tried again later).
pub const UPLOAD_ATTEMPTS: u32 = 3;
/// The whole upload (every attempt and any read-back) ends within this
/// many [`UPLOAD_IDLE`]s, plus the same second per started megabyte: 21 s
/// for a segment under a megabyte, so one stalled upload leaves an event
/// (30 s) some room; the bound is per upload, not per event. The last
/// attempt has whatever is left. Attempts before it are cut at their
/// limit even while moving, so a multi-megabyte upload slower than about
/// a megabyte a second still fails, as it did under the client's 30 s.
pub const UPLOAD_BUDGET_IDLES: u32 = 4;

/// The started megabytes of `bytes`, saturating at `u32::MAX`: what the
/// per-megabyte time and permit allowances count.
pub fn started_mib(bytes: impl TryInto<u64>) -> u32 {
    u32::try_from(bytes.try_into().unwrap_or(u64::MAX).div_ceil(1 << 20)).unwrap_or(u32::MAX)
}

/// How long an upload of `len` bytes may take at most, `idle` being the base bound of an
/// attempt: that a few times, and a second for each started megabyte.
#[must_use]
pub fn budget_for(idle: Duration, len: usize) -> Duration {
    idle.saturating_mul(UPLOAD_BUDGET_IDLES)
        .saturating_add(Duration::from_secs(1).saturating_mul(started_mib(len)))
}

/// What a hold needs of the bucket for its actor's history. The adapter sorts the errors and
/// writes the log; it asks nothing of the lease and sends nothing again by itself, but for
/// what a client of the bucket does within one call.
pub trait HistoryStore {
    /// An object's name in the bucket.
    type Key: Display;
    /// What is sent there.
    type Object;
    /// What is read back.
    type Bytes: AsRef<[u8]>;
    /// Why an object is not sent at all.
    type Refused;

    fn bytes(object: &Self::Object) -> &[u8];

    /// `object` at `key`, if nothing is there.
    ///
    /// # Errors
    /// The app does not take it.
    fn create<'a>(
        &'a self,
        key: &'a Self::Key,
        object: &'a Self::Object,
    ) -> Result<impl Future<Output = Result<(), Failure>>, Self::Refused>;

    /// How long the object at `key` is.
    fn size(&self, key: &Self::Key) -> impl Future<Output = Result<u64, Failure>>;

    /// The object at `key`; `None` if it is longer than `max`.
    fn read(
        &self,
        key: &Self::Key,
        max: u64,
    ) -> impl Future<Output = Result<Option<Self::Bytes>, Failure>>;

    /// Whether one at `key` says something only once it was looked at ([`Self::taken`]).
    fn looks_first(&self) -> bool;

    /// Whether the object at `key` is one that the app takes.
    fn taken(&self, key: &Self::Key) -> impl Future<Output = Result<bool, Failure>>;

    /// What happened to the upload of `what` at `key`, for the log.
    fn note(&self, what: &'static str, key: &Self::Key, note: Note<'_>);
}

/// Why the bucket did not do what it was asked, with what it said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// Something is at the key of a create.
    Exists,
    /// Nothing is there; or, of a create, not even the bucket.
    Missing(String),
    /// The request itself was refused: the next one would be too.
    Definite(String),
    /// Anything else, a missing answer too: it may have been done, and the next may be.
    Other(String),
}

impl Failure {
    fn text(self) -> String {
        match self {
            Self::Exists => "exists".into(),
            Self::Missing(e) | Self::Definite(e) | Self::Other(e) => e,
        }
    }
}

/// What an upload tells of itself.
#[derive(Debug, Clone, Copy)]
pub enum Note<'a> {
    /// It is sent again, or read back again, and what happened before.
    Again(Again, &'a str),
    /// An attempt without an answer had landed.
    Landed,
    /// What is at its key is an object that the app takes no more.
    TakenNoMore,
    /// The one attempt that it had failed.
    GivenUp(&'a str),
    /// All its attempts or its time were used up.
    KeptFailing(&'a str),
}

/// Why an upload is sent again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Again {
    /// Refused as existing with nothing there: it raced an attempt before it.
    Raced,
    ReadBackFailed,
    Failed,
    /// No answer in time.
    Stalled,
}

/// Why an upload is not acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotUploaded<R> {
    /// The hold may not act any more.
    Late,
    /// Another object has its name.
    Exists,
    /// The app does not take it: nothing was sent.
    Refused(R),
    /// The bucket did not take it, or did not say so in time: it may be there.
    Bucket(String),
}

/// What a simulation breaks in an upload (simulation builds only).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum UploadFault {
    /// The real code.
    #[default]
    None,
    /// What the bucket has is acknowledged without asking whether the hold may still act.
    Unchecked,
    /// An attempt after the first is sent whether the lease is valid or not.
    ResendsLate,
    /// What became of the object is known before it is acknowledged.
    AnsweredFirst,
    /// Its time begins only after the look at the lease.
    BeginsLate,
    /// A definite refusal says that nothing of it lands, whatever was sent before.
    RefusedForAll,
}

/// The uploads of one hold: where to, under which lease, and the base bound of an attempt.
#[derive(Debug)]
pub struct Uploads<'a, S, C, T> {
    store: &'a S,
    lease: &'a LeaseView<C, T>,
    idle: Duration,
    #[cfg(madsim)]
    fault: UploadFault,
    /// Attempts were made before this one.
    #[cfg(madsim)]
    again: bool,
}

impl<S, C, T> Clone for Uploads<'_, S, C, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S, C, T> Copy for Uploads<'_, S, C, T> {}

#[cfg(madsim)]
impl<S: HistoryStore, C: Clock, T: Timer> Uploads<'_, S, C, T> {
    /// A simulation's broken variant.
    #[must_use]
    pub fn with_fault(mut self, fault: UploadFault) -> Self {
        self.fault = fault;
        self
    }

    /// Between the moment that an upload's time goes from and the look at the lease.
    async fn began(self, at: T::Moment, from: impl FnOnce(T::Moment) -> T::Moment) -> T::Moment {
        self.timer().stalls(Stall::Began).await;
        match self.fault {
            UploadFault::BeginsLate => from(self.timer().now()),
            _ => at,
        }
    }

    /// The sender of the attempt after `resends` others.
    fn sends_as(mut self, resends: u64) -> Self {
        self.again = resends > 0;
        self
    }
}

impl<'a, S: HistoryStore, C: Clock, T: Timer> Uploads<'a, S, C, T> {
    /// To `store` while `lease` is valid, an attempt bounded by `idle` and what its size adds.
    pub fn new(store: &'a S, lease: &'a LeaseView<C, T>, idle: Duration) -> Self {
        Self {
            store,
            lease,
            idle,
            #[cfg(madsim)]
            fault: UploadFault::None,
            #[cfg(madsim)]
            again: false,
        }
    }

    fn timer(self) -> &'a T {
        self.lease.validity.timer()
    }

    /// The answer to `request`, if it comes before `until`. Pinned by the caller: moved in
    /// here, an upload would have room for it twice.
    async fn within<R>(
        self,
        until: T::Moment,
        request: Pin<&mut impl Future<Output = R>>,
    ) -> Option<R> {
        let over = pin!(self.timer().sleep_until(until));
        match select(request, over).await {
            Either::Left((answer, _)) => Some(answer),
            Either::Right(_) => None,
        }
    }

    /// Whether an attempt may follow.
    fn may_send_again(self) -> bool {
        #[cfg(madsim)]
        if self.fault == UploadFault::ResendsLate {
            return true;
        }
        self.lease.is_valid()
    }

    /// One request of `object`, to `key`: a create. **Every request of an
    /// actor's history is made here**, and none for an object that its app does
    /// not take ([`HistoryStore::create`]).
    ///
    /// Given up as soon as the hold's lease is not valid any more, and not sent at
    /// all by a process that was paused until then ([`LeaseView::while_valid`]): the
    /// client sends a request again by itself after an error, for minutes, and an
    /// upload of `n` megabytes is tried for `20 + n` seconds. A restore of the whole
    /// app waits 41 s after the lease's last write, then writes these keys again. Its
    /// outcome is then unknown, as that of one without an answer: it may have
    /// landed.
    ///
    /// # Errors
    /// Refused before anything is sent.
    pub fn create(
        self,
        key: &'a S::Key,
        object: &'a S::Object,
    ) -> Result<impl Future<Output = Result<(), Failure>> + use<'a, S, C, T>, S::Refused> {
        let sent = self.store.create(key, object)?;
        Ok(async move {
            #[cfg(madsim)]
            if self.again && self.fault == UploadFault::ResendsLate {
                return sent.await;
            }
            let ended = || Failure::Other("the lease ran out before the answer".into());
            let answered = self.lease.while_valid(sent).await;
            answered.unwrap_or_else(|| Err(ended()))
        })
    }

    /// Another object is at `key`: that it exists, if it is one that the
    /// app takes. One that it takes no more is not "already there": relied on,
    /// what it stands for would be deleted.
    async fn other(self, what: &'static str, key: &S::Key, until: T::Moment) -> Result<(), String> {
        match self.within(until, pin!(self.store.taken(key))).await {
            Some(Ok(true)) => Ok(()),
            Some(Ok(false)) => {
                self.store.note(what, key, Note::TakenNoMore);
                Err("an object that the app takes no more has its name".into())
            }
            Some(Err(e)) => Err(format!("refused as existing, then: {}", e.text())),
            None => Err("refused as existing, then no answer in time".into()),
        }
    }

    /// A periodic snapshot's upload: one conditional create (one call
    /// to the client, which may send it again after an error answer),
    /// given up after `bound` and not called again, then the
    /// acknowledgement rule as
    /// in [`Self::put_bounded`]. What is given up may still land: no
    /// restore depends on it, and a delete's second erase removes one
    /// that lands after the delete's own erase (the server's `ClusterConfig::late_landing`).
    /// A create refused as existing counts as "already there" only if the
    /// object is seen within the same bound.
    ///
    /// Waits for the answer, for the look at what is there, and before an acknowledgement
    /// in a simulation. Dropped at any of them, the object is counted as sent and what became
    /// of it as unknown.
    ///
    /// # Errors
    /// Not acknowledged: [`NotUploaded`].
    pub async fn put_once(
        self,
        what: &'static str,
        key: &S::Key,
        object: &S::Object,
        bound: Duration,
    ) -> Result<(), NotUploaded<S::Refused>> {
        // As in `put_bounded`: the time first, then the lease.
        let until = self.timer().now() + bound;
        #[cfg(madsim)]
        let until = self.began(until, |now| now + bound).await;
        if !self.lease.is_valid() {
            return Err(NotUploaded::Late);
        }
        let sent = self.create(key, object).map_err(NotUploaded::Refused)?;
        self.lease.sending();
        let reason = match self.within(until, pin!(sent)).await {
            // A snapshot at the head: a check, never an advance.
            Some(Ok(())) => return self.acknowledged(None).await,
            Some(Err(Failure::Exists)) => {
                match self.other(what, key, until).await {
                    Ok(()) => {
                        // Nothing lands on a key that is taken.
                        self.lease.answered();
                        return Err(NotUploaded::Exists);
                    }
                    Err(why) => why,
                }
            }
            Some(Err(e)) => e.text(),
            None => format!("no answer within {bound:?}"),
        };
        self.store.note(what, key, Note::GivenUp(&reason));
        Err(NotUploaded::Bucket(format!("{key}: {reason}")))
    }

    /// An upload that is sent again: a conditional create, each attempt
    /// bounded and sent again when the bucket does not answer, the whole
    /// upload within one deadline, then the acknowledgement rule: it counts
    /// only if it completed while the lease was still valid. A resend that
    /// finds the object (an earlier attempt landed with its reply lost, or
    /// the client's own retry did) reads it back: this upload's own bytes are
    /// acknowledged, as any landed upload is; anything else is a conflict.
    /// Nobody else writes these bytes at this key, which names this hold's
    /// generation and the transaction, and every attempt sends the same
    /// bytes (a snapshot's carry the time it was taken, so one taken again at
    /// the same position is a conflict, which its caller reads as "already
    /// there"). A refusal with nothing there yet (a bucket answering 409 to a
    /// create racing an earlier attempt still in flight) is sent again.
    ///
    /// `advance`: the position this upload makes durable, however many
    /// transactions it holds, which its acknowledgement moves the hold's head
    /// to; `None` for an upload at the head (ADR 0035, section 2). `cap`: it
    /// ends by then at the latest. `resends` counts the PUTs sent again after
    /// the first.
    ///
    /// Waits for each answer, for what is read back, in the pauses between
    /// attempts, and before an acknowledgement in a simulation. Dropped at
    /// any of them, the object is counted as sent and what became of it as
    /// unknown: only an answer that says so takes that back.
    ///
    /// # Errors
    /// Not acknowledged: [`NotUploaded`].
    pub async fn put_bounded(
        self,
        what: &'static str,
        key: &S::Key,
        object: &S::Object,
        advance: Option<Position>,
        cap: Option<T::Moment>,
        resends: &mut u64,
    ) -> Result<(), NotUploaded<S::Refused>> {
        // Before the look at the lease: a process paused between the two would have
        // the whole time again from when it wakes.
        let began = self.timer().now();
        #[cfg(madsim)]
        let began = self.began(began, |now| now).await;
        // Nothing is sent by a hold that ended, the first time as at every
        // resend: a process frozen before this would land its upload
        // whenever it wakes (ADR 0030, section 5, counts on it). (A renewal
        // that read the clock just before the lease ran out, recorded just
        // after, can be refused here though it holds: nothing was
        // sent, and the write is not acknowledged.)
        if !self.lease.is_valid() {
            return Err(NotUploaded::Late);
        }
        let bytes = S::bytes(object);
        let megabytes = started_mib(bytes.len());
        let per_size = Duration::from_secs(1).saturating_mul(megabytes);
        let first = self.idle.saturating_add(per_size);
        let budget = self.idle.saturating_mul(UPLOAD_BUDGET_IDLES);
        let deadline = began + budget.saturating_add(per_size);
        let deadline = cap.map_or(deadline, |cap| deadline.min(cap));
        let mut last: String;
        // Attempts given up unanswered; a refusal with nothing there does
        // not count (the attempt it raced may be about to land), it is
        // sent again after a pause that grows, until the deadline.
        let mut stalled = 0;
        let mut pause = self.idle / 10;
        let mut counted = false;
        loop {
            let until = if stalled + 1 >= UPLOAD_ATTEMPTS {
                deadline
            } else {
                deadline.min(self.timer().now() + first.saturating_mul(1 << stalled))
            };
            #[cfg(madsim)]
            let sender = self.sends_as(*resends);
            #[cfg(not(madsim))]
            let sender = self;
            let sent = sender.create(key, object).map_err(NotUploaded::Refused)?;
            if !std::mem::replace(&mut counted, true) {
                self.lease.sending();
            }
            match self.within(until, pin!(sent)).await {
                Some(Ok(())) => return self.acknowledged(advance).await,
                Some(Err(Failure::Exists)) => {
                    match self.read_back(key, bytes, deadline).await {
                        ReadBack::Ours => {
                            self.store.note(what, key, Note::Landed);
                            return self.acknowledged(advance).await;
                        }
                        // As it says, whoever sent it: but of one that
                        // the app takes no more, that it is there says
                        // nothing.
                        ReadBack::Other if self.store.looks_first() => {
                            return Err(match self.other(what, key, deadline).await {
                                Ok(()) => {
                                    self.lease.answered();
                                    NotUploaded::Exists
                                }
                                Err(why) => NotUploaded::Bucket(format!("{key}: {why}")),
                            });
                        }
                        ReadBack::Other => {
                            self.lease.answered();
                            return Err(NotUploaded::Exists);
                        }
                        ReadBack::Refused(e) => return Err(NotUploaded::Bucket(e)),
                        ReadBack::Missing => {
                            last = "refused as existing, yet not there".into();
                            if !self.may_send_again() {
                                last = format!("{last}; the lease ran out meanwhile");
                                break;
                            }
                            *resends += 1;
                            self.store.note(what, key, Note::Again(Again::Raced, &last));
                            let left = self.timer().left(deadline);
                            self.timer().sleep(pause.min(left)).await;
                            pause = pause.saturating_mul(2).min(self.idle);
                        }
                        // Maybe this upload's own: asked again until the
                        // deadline, as a refusal with nothing there is.
                        ReadBack::Failed(e) => {
                            last = format!("reading back an existing object: {e}");
                            if !self.may_send_again() {
                                last = format!("{last}; the lease ran out meanwhile");
                                break;
                            }
                            *resends += 1;
                            self.store
                                .note(what, key, Note::Again(Again::ReadBackFailed, &last));
                            let left = self.timer().left(deadline);
                            self.timer().sleep(pause.min(left)).await;
                            pause = pause.saturating_mul(2).min(self.idle);
                        }
                        ReadBack::OutOfTime => {
                            last = "reading back an existing object ran out of time".into();
                            break;
                        }
                    }
                }
                Some(Err(Failure::Missing(e) | Failure::Definite(e))) => {
                    // Refused, and no attempt before it may still land.
                    let first = stalled == 0 && *resends == 0;
                    #[cfg(madsim)]
                    let first = first || self.fault == UploadFault::RefusedForAll;
                    if first {
                        self.lease.answered();
                    }
                    return Err(NotUploaded::Bucket(e));
                }
                // A failure a resend may get past (a reset connection, a
                // 5xx once the client's own retries are spent): an attempt
                // used, sent again after a pause; a resend that meets an
                // object it had landed reads it back.
                Some(Err(Failure::Other(e))) => {
                    stalled += 1;
                    last = e;
                    if stalled >= UPLOAD_ATTEMPTS {
                        break;
                    }
                    if !self.may_send_again() {
                        last = format!("{last}; the lease ran out meanwhile");
                        break;
                    }
                    *resends += 1;
                    self.store
                        .note(what, key, Note::Again(Again::Failed, &last));
                    let left = self.timer().left(deadline);
                    self.timer().sleep(pause.min(left)).await;
                    pause = pause.saturating_mul(2).min(self.idle);
                }
                None => {
                    stalled += 1;
                    last = "no answer in time".into();
                    if stalled >= UPLOAD_ATTEMPTS {
                        break;
                    }
                    *resends += 1;
                    self.store
                        .note(what, key, Note::Again(Again::Stalled, &last));
                }
            }
            if self.timer().now() >= deadline {
                break;
            }
            // No resend once the hold may not act: what lands then would
            // not be acknowledged anyway (`Late`), and the event ends.
            if !self.may_send_again() {
                last = format!("{last}; the lease ran out meanwhile");
                break;
            }
        }
        self.store.note(what, key, Note::KeptFailing(&last));
        Err(NotUploaded::Bucket(format!("{key}: {last}")))
    }

    /// What sits at `key` after a create was refused, read before
    /// `deadline`.
    async fn read_back(self, key: &S::Key, bytes: &[u8], deadline: T::Moment) -> ReadBack {
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        match self.within(deadline, pin!(self.store.size(key))).await {
            None => return ReadBack::OutOfTime,
            Some(Err(Failure::Missing(_))) => return ReadBack::Missing,
            Some(Err(Failure::Definite(e))) => return ReadBack::Refused(e),
            Some(Err(e)) => return ReadBack::Failed(e.text()),
            Some(Ok(size)) if size != len => return ReadBack::Other,
            Some(Ok(_)) => {}
        }
        match self.within(deadline, pin!(self.store.read(key, len))).await {
            None => ReadBack::OutOfTime,
            Some(Ok(Some(found))) if found.as_ref() == bytes => ReadBack::Ours,
            // Other bytes, or more of them than this upload sent.
            Some(Ok(_)) => ReadBack::Other,
            Some(Err(e)) => ReadBack::Failed(e.text()),
        }
    }

    /// The acknowledgement rule: an upload counts only if it completed
    /// while the hold could still act. Checked and, with `advance`, the
    /// hold's acknowledged head moved, in one critical section of the hold
    /// cell (ADR 0035, section 2), so an ending hold freezes it or this is
    /// late.
    #[allow(clippy::unused_async)] // waits in a simulation
    async fn acknowledged(self, advance: Option<Position>) -> Result<(), NotUploaded<S::Refused>> {
        #[cfg(madsim)]
        {
            if self.fault == UploadFault::AnsweredFirst {
                self.lease.answered();
            }
            self.timer().stalls(Stall::Answered).await;
            if self.fault == UploadFault::Unchecked {
                // The head of a hold that still is goes on; one that ended says nothing.
                let _ = crate::hold_cell::acknowledge(&self.lease.cell, || true, advance);
                self.lease.answered();
                return Ok(());
            }
            if self.fault == UploadFault::AnsweredFirst {
                let acknowledged = self.lease.acknowledge(advance);
                return acknowledged.map_err(|_| NotUploaded::Late);
            }
        }
        let acknowledged = self.lease.acknowledge(advance);
        // After it, not before: between the two the hold has its own head.
        self.lease.answered();
        acknowledged.map_err(|_| NotUploaded::Late)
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
    Failed(String),
    /// The bucket refused the read itself (permission, authentication):
    /// no resend changes it.
    Refused(String),
    /// The upload's deadline passed first.
    OutOfTime,
}
