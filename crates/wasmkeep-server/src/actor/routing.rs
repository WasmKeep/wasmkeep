//! Finding an actor's owner and calls between actors (`actors.call`),
//! and turning an HTTP request into a call and back.

use super::*;

/// Largest request or response body for `actors.call`, and for the
/// requests, and the responses, of one `calls.call-many` together.
pub(super) const MAX_CALL_BODY: usize = 16 * 1024 * 1024;

/// How an event that may have dropped its answer's sender ended, as the
/// event returns it ([`ActorState::owned_request`]); read only when its
/// caller got no answer (#814).
#[derive(Debug)]
pub(crate) enum Ended {
    /// Cut before it answered: its instance dropped mid event.
    Cut(super::host::Cut),
    /// The guest trapped, or the host failed the event, before it
    /// answered: why.
    Trapped(String),
    /// The guest returned without setting a response.
    NoResponse,
}

impl Ended {
    /// A trap, in one line: the guest's backtrace is in the node's log.
    pub(super) fn trapped(trap: &wasmtime::Error) -> Self {
        Self::Trapped(trap.root_cause().to_string().replace('\n', " "))
    }

    /// What it tells of the guest's.
    pub(super) fn words(&self) -> &str {
        match self {
            Self::Trapped(why) => why,
            Self::Cut(_) | Self::NoResponse => "",
        }
    }

    /// Its words, cut to what a place in the gates has for them.
    pub(super) fn cut_words(&mut self) {
        if let Self::Trapped(why) = self {
            super::gated::answer::cut_words(why);
        }
    }
}

/// Why a call got no answer from its callee's event (#814), as a
/// [`NotNow`] for [`ServiceInner::not_now`]: `event`, what the event's task
/// returned (an answer at the mailbox's capacity or a full queue is not
/// passed here: those are refused as such), `closed`, whether the node's
/// mailboxes are closed (a stop). Its `why` is what the caller gets after
/// `callee unavailable: ` when the event ran, and the mailbox's own error
/// otherwise.
pub(crate) fn unanswered(
    event: Result<Result<Option<Ended>, MailboxError>, tokio::task::JoinError>,
    closed: bool,
) -> NotNow {
    use crate::metrics::Unavailable;
    match event {
        Ok(Ok(Some(Ended::Cut(cut)))) => NotNow::new(Unavailable::Cut, format!("event {cut}")),
        Ok(Ok(Some(Ended::Trapped(why)))) => NotNow::new(
            Unavailable::Trapped,
            format!("the callee's event trapped: {why}"),
        ),
        Ok(Ok(Some(Ended::NoResponse))) => NotNow::new(
            Unavailable::NoResponse,
            "the callee's guest returned and set no response",
        ),
        // Every way an event drops its sender returns how; this one is
        // kept apart from them, never silent.
        Ok(Ok(None)) => NotNow::new(
            Unavailable::NoResponse,
            "the callee's event ended with no answer",
        ),
        // Its state could not be created: the event never ran.
        Ok(Err(e @ MailboxError::Init { .. })) => NotNow::new(Unavailable::Init, e.to_string()),
        // The node stopping: a queued or running event dropped with the
        // actor's task. It may have partly run, after a durable write:
        // never a refusal.
        Ok(Err(e @ MailboxError::Gone(_))) if closed => {
            NotNow::new(Unavailable::Interrupted, e.to_string())
        }
        // Not stopping: the event panicked, and the mailbox contained it.
        Ok(Err(e @ MailboxError::Gone(_))) => NotNow::new(Unavailable::Panicked, e.to_string()),
        // Refused before it ran: the node stopping (`Closed`). A full
        // queue or no capacity is never passed (see above).
        Ok(Err(e)) => NotNow::new(Unavailable::Stopping, e.to_string()),
        Err(e) if e.is_panic() => {
            NotNow::new(Unavailable::Panicked, "the call's event task panicked")
        }
        // Its event may have run meanwhile.
        Err(_) => NotNow::new(
            Unavailable::Interrupted,
            "the call's event task was cancelled (the runtime stopping)",
        ),
    }
}

/// Most entries in one `calls.call-many` (ADR 0025).
pub(crate) const MAX_BATCH: usize = 16;

/// What every entry of a batch past [`MAX_BATCH`] gets.
pub(crate) const TOO_MANY: &str = "too many calls: at most 16 in one call-many";

/// The response bytes calls may still buffer: one call's own
/// ([`BodyBudget::one`]), or shared by the entries of a batch, so that a
/// batch buffers no more than one call (ADR 0025).
#[derive(Debug)]
pub(crate) struct BodyBudget {
    remaining: std::sync::atomic::AtomicUsize,
    status_only: bool,
}

impl BodyBudget {
    /// [`MAX_CALL_BODY`], for one call or one batch.
    pub(crate) fn one() -> Self {
        Self {
            remaining: std::sync::atomic::AtomicUsize::new(MAX_CALL_BODY),
            status_only: false,
        }
    }

    fn job() -> Self {
        Self {
            remaining: std::sync::atomic::AtomicUsize::new(4096),
            status_only: true,
        }
    }

    /// Takes `n` bytes, or nothing and `false` if fewer are left.
    fn take(&self, n: usize) -> bool {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let mut left = self.remaining.load(Acquire);
        loop {
            let Some(rest) = left.checked_sub(n) else {
                return false;
            };
            match self
                .remaining
                .compare_exchange_weak(left, rest, AcqRel, Acquire)
            {
                Ok(_) => return true,
                Err(now) => left = now,
            }
        }
    }

    /// The bytes left.
    fn left(&self) -> usize {
        self.remaining.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Gives back `n` bytes taken by a response that was dropped.
    fn give(&self, n: usize) {
        self.remaining
            .fetch_add(n, std::sync::atomic::Ordering::AcqRel);
    }
}

/// The answer for every entry when a batch is refused as a whole, before
/// any call starts: more than [`MAX_BATCH`] entries, or request bodies
/// past [`MAX_CALL_BODY`] together (ADR 0025). `None`: the batch runs.
pub(crate) fn refuse_batch(
    calls: &[(String, CallRequest)],
) -> Option<Vec<Result<CallResponse, CallError>>> {
    let refusal = if calls.len() > MAX_BATCH {
        CallError::Failed(TOO_MANY.to_owned())
    } else if calls
        .iter()
        .try_fold(0usize, |sum, (_, r)| sum.checked_add(r.body.len()))
        .is_none_or(|sum| sum > MAX_CALL_BODY)
    {
        CallError::TooLarge
    } else {
        return None;
    };
    Some(calls.iter().map(|_| Err(refusal.clone())).collect())
}

/// How long answers keep a name remembered after it was last read or learned.
/// Each answer proves the owner held the actor when it ran, not that it holds
/// it still: an owner that lets go of it after every answer (it is full, or
/// its idle timeout is short) would take it back at every request sent on its
/// name, never placed again, for as long as they come. The record is read
/// again after this, and an actor nobody holds then goes where it should.
const RENEWED_FOR_MS: u64 = 10_000;

/// The node that holds an actor, as this node last learned it.
#[derive(Debug, Clone)]
pub(super) struct OwnerHint {
    pub(super) owner: String,
    /// Until when what was read or learned of it is used (ms).
    pub(super) until: u64,
    /// Until when its own answer is ([`ServiceInner::owner_answered`]), by
    /// requests and calls only: they are sent again if that node refuses
    /// them for another owner. An upgrade is not, and an alarm left to an
    /// owner that let go of the actor would wait for a sweep.
    pub(super) served_until: u64,
    /// When it was read or learned (ms): answers count until
    /// [`RENEWED_FOR_MS`] after.
    pub(super) learned: u64,
}

/// Where a cold address goes ([`ServiceInner::cold_route`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Cold {
    /// Another node holds it.
    Owner(String),
    /// Nobody holds it: a placeable wake-up may be placed.
    Nobody,
    /// Try here.
    Here,
    /// Try here, past the owner the actor's state remembers: its record was
    /// just read again ([`ServiceInner::reread_route`]). `nobody`: it names
    /// nobody, so a wake-up of this node's own may still go to its home or
    /// apart from its companion; `false` when the read says nothing of it.
    Reread { nobody: bool },
}

impl Cold {
    /// Whether the record read last names nobody.
    pub(super) fn nobody(&self) -> bool {
        matches!(self, Self::Nobody | Self::Reread { nobody: true })
    }

    /// The other node to send to, if that is where it goes.
    fn owner(self) -> Option<String> {
        match self {
            Self::Owner(owner) => Some(owner),
            Self::Nobody | Self::Here | Self::Reread { .. } => None,
        }
    }
}

impl ServiceInner {
    /// Route a cold address before it consumes a local actor slot. A live
    /// mailbox checks its own lease, preserving service during bucket
    /// outages. A missing/failed hint falls back to normal lease acquisition;
    /// the hint never authorizes execution or bypasses forwarding limits.
    ///
    /// A hint learned in the last `HINT_MS` is used without reading the
    /// bucket, as the per-actor hint was before relaying stopped keeping a
    /// local mailbox: a stale one costs one relay that the old owner sends
    /// back as "ownership is changing", which also drops the hint; a request
    /// with no body and a call then go once more, by the record.
    ///
    /// Three answers, from the same single read (ADR 0041, section 1):
    /// another node holds it, nobody does, or try here (resident or parked
    /// here, a record naming a node this read does not send to, or a read
    /// that failed or timed out). Only [`Cold::Nobody`] may lead to a
    /// placement, or to a spread actor's home taking it.
    pub(super) async fn cold_route(&self, address: &ActorAddress) -> Cold {
        self.cold_route_from(address, false).await
    }

    /// [`Self::cold_route`] for a request or a call, which the owner's own
    /// answers route too ([`Self::owner_answered`]).
    pub(super) async fn event_route(&self, address: &ActorAddress) -> Cold {
        self.cold_route_from(address, true).await
    }

    async fn cold_route_from(&self, address: &ActorAddress, answered: bool) -> Cold {
        let Some(cluster) = self.cluster.as_ref() else {
            return Cold::Here;
        };
        if self.mailboxes.contains(address) || cluster.is_parked(address) {
            return Cold::Here;
        }
        if answered
            && let Some(owner) = self.answering_owner(address)
            && cluster.trusts(&owner)
        {
            return Cold::Owner(owner);
        }
        Box::pin(self.read_route(cluster, address)).await
    }

    /// [`Self::cold_route`] past its local checks: the owner learned, or
    /// one bounded read of the record. `Here` when the read fails.
    async fn read_route(&self, cluster: &Cluster, address: &ActorAddress) -> Cold {
        if let Some(owner) = self.cached_owner(address) {
            return Cold::Owner(owner);
        }
        use wasmkeep_cluster::node_lease::Route;
        let asked_ms = now_ms();
        match self.read_record(cluster, address).await {
            Some(Route::Owner(owner)) => {
                self.remember_owner_asked_at(address, &owner, asked_ms);
                Cold::Owner(owner)
            }
            Some(Route::Nobody) => Cold::Nobody,
            Some(Route::Named) | None => Cold::Here,
        }
    }

    /// What a read of `address`'s record that begins now shows, for its
    /// route; `None` if it failed or had no answer within a lease attempt
    /// (2.67 s with the defaults). Not less: what follows a read given up is
    /// an acquisition, which asks for the record again from the start, so on
    /// a slow bucket giving up early costs the wait twice, and places no
    /// wake-up. No slot is held meanwhile, and long waits are bounded
    /// ([`slow_routes`]).
    async fn read_record(
        &self,
        cluster: &Cluster,
        address: &ActorAddress,
    ) -> Option<wasmkeep_cluster::node_lease::Route> {
        let read = async {
            tokio::time::timeout(cluster.lease_attempt, cluster.route(address))
                .await
                .ok()?
                .ok()
        };
        self.slow_routes.wait(address, read).await
    }

    /// Where an event another node sent for `address` goes once this node saw
    /// another owner, maybe from a hint, learned under a second ago and stale
    /// now (ADR 0040, amendments of 2026-11-22 and 2026-12-23): one read of
    /// the record itself, whatever is remembered meanwhile. [`Cold::Owner`]
    /// is then the record's word; else [`Cold::Reread`], whose job drops the
    /// state's own hint, so an owner it finds is the record's too.
    pub(super) async fn reread_route(&self, address: &ActorAddress) -> Cold {
        use wasmkeep_cluster::node_lease::Route;
        self.forget_owner(address);
        let Some(cluster) = self.cluster.as_ref() else {
            return Cold::Here;
        };
        match self.read_record(cluster, address).await {
            Some(Route::Owner(owner)) => Cold::Owner(owner),
            read => Cold::Reread {
                nobody: read == Some(Route::Nobody),
            },
        }
    }

    /// [`Self::cold_route`] for a WebSocket upgrade. A spread actor's
    /// mailbox here that holds no lease and is not parked (a stub another
    /// upgrade's admission probe left, a request waiting) does not make it
    /// this node's (ADR 0040, section 14, amendment of 2026-11-28): its
    /// record is read, so an actor nobody holds is taken by its home first
    /// as with no mailbox. Otherwise every socket that came after the first
    /// would wake it here, in the gap of a move between other nodes. A
    /// read that fails is `Here`, as before.
    ///
    /// A move of it from this node under way is never `Nobody`: between
    /// the release here and the target's take the record names nobody,
    /// and the first upgrade that followed the move sent the stub away
    /// (so later ones read the record). `Here` sends them to a state that
    /// answers with the move's target, as the first one was, instead of
    /// asking the actor's home to take it in the move's gap.
    pub(super) async fn upgrade_route(&self, address: &ActorAddress) -> Cold {
        let route = self.cold_route(address).await;
        let Some(cluster) = self.cluster.as_ref() else {
            return route;
        };
        // A move of it from this node is under way: the mailbox answers
        // with the move's target (`Elsewhere`), so the socket follows the
        // move, not the home in this node's view. Read after the record:
        // the move is recorded here before its release, so a record found
        // naming nobody because of it finds the move still recorded,
        // unless the move ended meanwhile (the target holds it, or the
        // take failed and the actor is anybody's again). One past its
        // deadline is no move, as the state's `moving_target` judges it.
        let moving = self
            .moves
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(address)
            .is_some_and(|m| now_ms() < m.until_ms);
        if moving && route == Cold::Nobody {
            return Cold::Here;
        }
        if route == Cold::Here
            && !moving
            && self.mailboxes.contains(address)
            && self.goes_home(cluster, address)
            && !cluster.holds_here(address)
            && !cluster.is_parked(address)
        {
            return self.read_route(cluster, address).await;
        }
        route
    }

    /// Whether `address`'s class spreads and rebalancing is on: its node is
    /// its home (ADR 0040, section 14), and the load rule of placement does
    /// not apply to it (ADR 0041, amendment of 2026-11-26). Without that
    /// exemption a placed hop would send it to a lighter node, and the
    /// rebalance would move it back at its next quiet pass.
    pub(super) fn goes_home(&self, cluster: &Cluster, address: &ActorAddress) -> bool {
        cluster.rebalance_on()
            && read(&self.classes)
                .get(address.class())
                .is_some_and(|c| c.spread)
    }

    /// Whether this node is `address`'s home in its own view: a spread
    /// class, rebalancing on, and the rendezvous choice this node.
    pub(super) fn is_home_here(&self, address: &ActorAddress) -> bool {
        self.cluster
            .as_ref()
            .is_some_and(|c| self.goes_home(c, address) && c.spread_home(address).is_none())
    }

    /// Whether this node holds an actor `address` is kept apart from (ADR
    /// 0041, amendment of 2026-11-22), by the class it takes now: from
    /// memory, no read.
    /// Off with placement (`--no-placement`).
    pub(super) fn companion_here(&self, cluster: &Cluster, address: &ActorAddress) -> bool {
        cluster.placement_on()
            && self
                .companion(address)
                .is_some_and(|c| cluster.holds_for_events(&c))
    }

    /// The actor `address` is kept apart from, by the class it takes now
    /// ([`companion_of`]).
    pub(super) fn companion(&self, address: &ActorAddress) -> Option<ActorAddress> {
        let class = read(&self.classes).get(address.class()).cloned()?;
        companion_of(&class, address)
    }

    pub(super) fn owner_hints(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<ActorAddress, OwnerHint>> {
        self.owner_hints.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// One past its time stays, unused, until another takes its place or the
    /// table is full: the answer to a hop it sent may still prolong it.
    pub(super) fn cached_owner(&self, address: &ActorAddress) -> Option<String> {
        let now = now_ms();
        let hints = self.owner_hints();
        let hint = hints.get(address).filter(|hint| now < hint.until);
        hint.map(|hint| hint.owner.clone())
    }

    /// The node whose answer to a hop still says that it holds `address`.
    fn answering_owner(&self, address: &ActorAddress) -> Option<String> {
        let now = now_ms();
        let hints = self.owner_hints();
        let hint = hints.get(address).filter(|hint| now < hint.served_until);
        hint.map(|hint| hint.owner.clone())
    }

    /// Records that `owner` (another node) holds `address`'s lease.
    pub(super) fn remember_owner(&self, address: &ActorAddress, owner: &str) {
        self.remember_owner_asked_at(address, owner, now_ms());
    }

    /// [`Self::remember_owner`], by an answer to what was asked at
    /// `asked_ms`: for [`HINT_MS`] from then, not from the answer, so that a
    /// name is never used longer after it was true because the bucket is
    /// slow. One that took all of that time is no route for others, but is
    /// kept, unless a newer one is, for the owner's own answers to prolong
    /// ([`Self::owner_answered`]).
    fn remember_owner_asked_at(&self, address: &ActorAddress, owner: &str, asked_ms: u64) {
        let now = now_ms();
        let until = asked_ms.saturating_add(HINT_MS);
        let mut hints = self.owner_hints();
        let known = hints.get(address);
        if until <= now && known.is_some_and(|hint| asked_ms < hint.learned) {
            return;
        }
        // The same name again: what its answers gave it stays. The ten
        // seconds then count from this read, rightly: it is fresh evidence
        // that this node holds the actor, which answers alone are not.
        let served_until = known
            .filter(|hint| hint.owner == owner)
            .map_or(0, |hint| hint.served_until);
        if hints.len() >= MAX_OWNER_HINTS {
            hints.retain(|_, hint| now < hint.until.max(hint.served_until));
            if hints.len() >= MAX_OWNER_HINTS {
                hints.clear();
            }
        }
        hints.insert(
            address.clone(),
            OwnerHint {
                owner: owner.to_owned(),
                until,
                served_until,
                learned: asked_ms,
            },
        );
    }

    /// `node` answered the hop sent to it at `sent_ms` for `address`. If the
    /// actor ran it there (the host's own header says so), it held the actor
    /// after `sent_ms`: what this node remembers of it holds for
    /// [`HINT_MS`] from then, as after a read of the record, and no longer.
    /// The owner may let go of the actor right after it answered (an
    /// eviction for room), and a request sent to it then wakes the actor
    /// there again, past placement (ADR 0041) and past a spread actor's home
    /// (ADR 0040): a forwarded request is never placed. So the time that can
    /// happen stays what it is without the renewal, for each answer, and
    /// about [`RENEWED_FOR_MS`] for all of them.
    ///
    /// Only prolonged, never learned: one forgotten meanwhile (another hop
    /// failed, a delete, a restore) stays forgotten, and one that now names
    /// another node is newer than this answer.
    pub(super) fn owner_answered<B>(
        &self,
        address: &ActorAddress,
        node: &str,
        sent_ms: u64,
        response: &Response<B>,
    ) {
        let ran = response
            .headers()
            .get(SERVED_BY)
            .is_some_and(|by| by.as_bytes() == node.as_bytes());
        // Restored, and waiting: that node acquired it to say so.
        if !ran && !waits_there(response) {
            return;
        }
        let until = sent_ms.saturating_add(HINT_MS);
        if let Some(hint) = self.owner_hints().get_mut(address)
            && hint.owner == node
        {
            let until = until.min(hint.learned.saturating_add(RENEWED_FOR_MS));
            hint.served_until = hint.served_until.max(until);
        }
    }

    /// Drops the hint for `address` (a relay to it failed).
    pub(super) fn forget_owner(&self, address: &ActorAddress) {
        self.owner_hints().remove(address);
    }

    /// The actor `address` (`class/name`) names in `tenant` (the caller's),
    /// for `actors.call`: `invalid-address` if it is malformed or its class
    /// is not served. `_front` is never a class (ADR 0023).
    pub(super) fn call_target(
        &self,
        tenant: &str,
        address: &str,
    ) -> Result<ActorAddress, CallError> {
        let invalid = |m: &str| CallError::InvalidAddress(m.to_owned());
        let (class, name) = address
            .split_once('/')
            .ok_or_else(|| invalid("expected class/name"))?;
        if !read(&self.classes).contains_key(class) {
            return Err(invalid("no such actor class"));
        }
        ActorAddress::new(tenant, class, name).map_err(|e| CallError::InvalidAddress(e.to_string()))
    }

    /// `actors.call`: delivers `request` to `target` (from
    /// [`call_target`](Self::call_target)) and returns its buffered response,
    /// or `timeout` after `limit`. The response takes its bytes from
    /// `budget`: past it, `too-large`. One entry of a `calls.call-many` is
    /// this call, with the batch's shared budget.
    ///
    /// A call to an actor already waiting in this chain (including the
    /// caller) fails with `reentrant`. A cycle across two independent chains
    /// cannot be seen here and ends in `timeout` at the caller's deadline.
    /// The front is never in a chain: it cannot be called back.
    pub(super) async fn call(
        self: Arc<Self>,
        caller: &Caller,
        chain: &Chain,
        target: ActorAddress,
        request: CallRequest,
        limit: Duration,
        budget: &BodyBudget,
    ) -> Result<CallResponse, CallError> {
        self.call_until(
            caller,
            chain,
            target,
            request,
            tokio::time::Instant::now() + limit,
            budget,
        )
        .await
    }

    /// Preserve the original deadline across admission, tracing and routing.
    pub(super) async fn call_until(
        self: Arc<Self>,
        caller: &Caller,
        chain: &Chain,
        target: ActorAddress,
        request: CallRequest,
        deadline: tokio::time::Instant,
        budget: &BodyBudget,
    ) -> Result<CallResponse, CallError> {
        let me = match caller {
            Caller::Actor(me, ..) => Some(me),
            Caller::Front | Caller::Command => None,
        };
        use wasmkeep_sdk::jobs::{JOB_NOT_SENT, SCHEDULER_CLASS, SEQUENCE_HEADER};
        if self.scheduler.is_some()
            && target.class() == SCHEDULER_CLASS
            && (!wasmkeep_runtime::is_identifier(target.name())
                || !matches!(caller, Caller::Command))
        {
            return Err(CallError::Failed("scheduler is private".into()));
        }
        // Check again after the actor's durable write. A deploy could
        // have landed meanwhile. build_request drops the private header.
        let job_budget;
        let mut dispatch = None;
        let (deadline, budget) = if self.scheduler.is_some()
            && let Some(me) = me.filter(|a| a.class() == SCHEDULER_CLASS)
        {
            let version = self
                .job_version()
                .ok_or_else(|| CallError::Failed(JOB_NOT_SENT.into()))?;
            let seq = request
                .headers
                .iter()
                .find(|(key, _)| key == SEQUENCE_HEADER)
                .and_then(|(_, s)| s.parse::<u64>().ok());
            let job = version
                .manifest
                .jobs
                .get(me.name())
                .filter(|job| {
                    seq == Some(version.seq)
                        && request.method.eq_ignore_ascii_case("POST")
                        && job.class == target.class()
                        && job.actor == target.name()
                        && job.path == request.path
                        && job.supported_timeout()
                })
                .ok_or_else(|| CallError::Failed(JOB_NOT_SENT.into()))?;
            dispatch = Some(crate::cluster::JobDispatch {
                sequence: version.seq,
                name: me.name().into(),
            });
            job_budget = BodyBudget::job();
            (
                deadline.min(
                    tokio::time::Instant::now() + Duration::from_secs(job.timeout_seconds.into()),
                ),
                &job_budget,
            )
        } else {
            (deadline, budget)
        };
        if me == Some(&target) || chain.contains(&target) {
            return Err(CallError::Reentrant);
        }
        if chain.len() + usize::from(me.is_some()) > MAX_CALL_CHAIN {
            return Err(CallError::Failed(format!(
                "call chain deeper than {MAX_CALL_CHAIN} actors"
            )));
        }
        if request.body.len() > MAX_CALL_BODY {
            return Err(CallError::TooLarge);
        }

        // One `call` span per call, in the calling event's or front's
        // trace (ADR 0044, section 1); the call's `traceparent` is set
        // inside it.
        let mut span = crate::traces::call(target.class(), target.name());
        let traced = span.recording();
        let answer = span
            .run(self.call_traced(caller, chain, target, request, deadline, budget, dispatch))
            .await;
        if traced {
            match &answer {
                Ok(response) => {
                    span.attribute("status", i64::from(response.status));
                    span.attribute("outcome", "answered");
                }
                Err(CallError::Timeout) => span.attribute("outcome", "timeout"),
                Err(_) => span.attribute("outcome", "failed"),
            }
        }
        answer
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_traced(
        self: Arc<Self>,
        caller: &Caller,
        chain: &Chain,
        target: ActorAddress,
        request: CallRequest,
        deadline: tokio::time::Instant,
        budget: &BodyBudget,
        dispatch: Option<crate::cluster::JobDispatch>,
    ) -> Result<CallResponse, CallError> {
        let me = match caller {
            Caller::Actor(me, ..) => Some(me),
            Caller::Front | Caller::Command => None,
        };
        let head = request.method.eq_ignore_ascii_case("HEAD");
        let mut req = build_request(caller, &target, request)?;
        if let Some(dispatch) = dispatch {
            req.extensions_mut().insert(dispatch);
        }
        // Checked where the call starts, here or once it is signed for
        // another node: not sent, nor run, once this node lost its caller.
        if let Caller::Actor(_, _, Some(hold)) = caller {
            req.extensions_mut().insert(hold.clone());
        }
        // The host's `traceparent`, before the call runs here or leaves the
        // node: never the guest's (ADR 0044, section 2).
        crate::traces::set_call_header(&mut req);
        let mut chain = chain.to_vec();
        if let Some(me) = me {
            chain.push(me.clone());
        }
        let chain: Chain = Arc::from(chain);
        let waiting = Arc::clone(&chain);

        // timeout_at polls its inner future first, even when the timer
        // has expired. Check again before dispatch, including retries.
        let check_deadline = || {
            if tokio::time::Instant::now() >= deadline {
                Err(CallError::Timeout)
            } else {
                Ok(())
            }
        };
        check_deadline()?;
        let call = async {
            let route = self.event_route(&target).await;
            let mut req = req;
            // Nobody holds it, by the last route read: only then is an
            // actor kept apart from a companion held here sent to a peer
            // (ADR 0041, amendment of 2026-11-22).
            let mut apart = route.nobody();
            // Nobody holds it: placement may send it to a lighter node,
            // once (ADR 0041). After a refusal it runs here: the record is
            // read again.
            let mut owner = route.owner();
            // Whether what the actor's state here remembers is passed over.
            let mut past_hints = false;
            if apart
                && let Some(cluster) = &self.cluster
                && !self.goes_home(cluster, &target)
            {
                check_deadline()?;
                match self
                    .place_call(cluster, &target, &waiting, req, budget, head)
                    .await
                {
                    Ok(done) => return done,
                    Err(back) => {
                        let (back, read_again) = *back;
                        req = back;
                        if read_again {
                            let again = self.reread_route(&target).await;
                            past_hints = true;
                            apart = again.nobody();
                            owner = again.owner();
                        }
                    }
                }
            }
            // Sent to its owner, whichever way that was learned, or run here;
            // and sent once more, by the record itself, if that node refuses
            // it for another owner: it did not run there.
            let mut resent = false;
            loop {
                check_deadline()?;
                if let Some(to) = owner.take()
                    && let Some(cluster) = &self.cluster
                {
                    let copy = (!resent).then(|| copy_request(&req));
                    let sent_ms = now_ms();
                    let response = match cluster.call(&to, &target, &waiting, req).await {
                        Ok(response) => response,
                        Err(error) => {
                            self.forget_owner(&target);
                            return Err(CallError::Failed(error));
                        }
                    };
                    if let Some(copy) = copy.filter(|_| owned_elsewhere(&response)) {
                        (req, resent, past_hints) = (copy, true, true);
                        let route = self.reread_route(&target).await;
                        apart = route.nobody();
                        owner = route.owner();
                        continue;
                    }
                    self.owner_answered(&target, &to, sent_ms, &response);
                    return collect_hop_response(response, budget, head).await;
                }
                let (response_tx, response_rx) = oneshot::channel();
                let chain = Arc::clone(&chain);
                let event = self.mailboxes.submit_wait_timed(
                    &target,
                    ADMISSION_WAIT,
                    move |state: &mut ActorState, waited| {
                        state.record_mailbox_wait(waited);
                        if past_hints {
                            state.owner_hint = None;
                        }
                        Box::pin(async move {
                            state
                                .owned_request(req, response_tx, chain, false, apart)
                                .await
                        })
                    },
                );
                let event = tokio::spawn(event);

                return match response_rx.await {
                    Ok(Outcome::Served(response)) => collect_response(response, budget, head).await,
                    Ok(Outcome::Failed(e)) => Err(CallError::Failed(e)),
                    Ok(Outcome::Refused(refused)) => {
                        self.not_now(&target, &refused, "call");
                        // The answer the call would get over a hop.
                        if let Some(left) = refused.after {
                            let waiting = super::restore_wait::waiting_response(left, false);
                            return collect_response(waiting, budget, head).await;
                        }
                        Err(CallError::Failed(refused.why))
                    }
                    Ok(Outcome::Ended(ended)) => {
                        Err(self.no_answer(&target, Ok(Ok(Some(ended))), budget))
                    }
                    // As over a hop: the caller must not take it for a refusal.
                    Ok(Outcome::Unknown) => {
                        collect_hop_response(super::gated::unknown_answer(), budget, head).await
                    }
                    Ok(Outcome::Missing) => {
                        crate::metrics::refused(crate::metrics::Refusal::Access);
                        Err(CallError::Failed("no such actor".into()))
                    }
                    Ok(Outcome::Forbidden) => {
                        crate::metrics::refused(crate::metrics::Refusal::Access);
                        Err(CallError::Failed("refused".into()))
                    }
                    Ok(Outcome::NotOwner(to, back)) => {
                        self.mailboxes.hibernate(&target);
                        if self.cluster.is_none() {
                            return Err(CallError::Failed("no cluster".into()));
                        }
                        self.remember_owner(&target, &to);
                        (owner, req) = (Some(to), back);
                        continue;
                    }
                    // Draining, or kept apart (ADR 0014, ADR 0041): the chosen
                    // peer claims; not an owner hint, and not chosen again for
                    // a while if it fails. Sent apart and not run there: run
                    // here, once.
                    Ok(Outcome::Elsewhere(peer, sent)) => {
                        self.mailboxes.hibernate(&target);
                        let Some(cluster) = &self.cluster else {
                            return Err(CallError::Failed("no cluster".into()));
                        };
                        let copy = apart.then(|| copy_request(&sent));
                        let asked = cluster.peer_instance(&peer);
                        check_deadline()?;
                        match cluster.call(&peer, &target, &waiting, sent).await {
                            Ok(response) if not_run_by_peer(&response) => {
                                // Not a peer that saw another owner: the
                                // ordinary path below goes to that owner.
                                if peer_failed(&response) {
                                    cluster.suspect_asked(&peer, asked);
                                }
                                if let Some(copy) = copy {
                                    (apart, req) = (false, copy);
                                    continue;
                                }
                                collect_hop_response(response, budget, head).await
                            }
                            Ok(response) => {
                                if peer_failed(&response) {
                                    cluster.suspect_asked(&peer, asked);
                                }
                                collect_hop_response(response, budget, head).await
                            }
                            Err(e) => {
                                cluster.suspect_asked(&peer, asked);
                                Err(CallError::Failed(e))
                            }
                        }
                    }
                    Err(_) => match event.await {
                        Ok(Err(MailboxError::Capacity(_))) => {
                            crate::metrics::refused(crate::metrics::Refusal::Capacity);
                            collect_response(capacity_response(), budget, false).await
                        }
                        Ok(Err(MailboxError::Full(_))) => {
                            crate::metrics::refused(crate::metrics::Refusal::Overloaded);
                            Err(CallError::Failed("callee overloaded".to_owned()))
                        }
                        // Not run (its state, a stop) or ended with no
                        // answer (cut, trapped, panicked): counted and
                        // logged by cause (#814). A mailbox error is the
                        // caller's as before; an event that ran and
                        // answered nothing is `callee unavailable`, with
                        // why.
                        Ok(Err(e)) => {
                            let refused = unanswered(Ok(Err(e)), self.mailboxes.is_closed());
                            self.not_now(&target, &refused, "call");
                            Err(CallError::Failed(refused.why))
                        }
                        ended => Err(self.no_answer(&target, ended, budget)),
                    },
                };
            }
        };
        tokio::time::timeout_at(deadline, call)
            .await
            .unwrap_or(Err(CallError::Timeout))
    }
}

impl ServiceInner {
    /// What the caller reads of a call whose event ran and answered nothing, counted and
    /// logged by cause.
    fn no_answer(
        &self,
        target: &ActorAddress,
        ended: Result<Result<Option<Ended>, MailboxError>, tokio::task::JoinError>,
        budget: &BodyBudget,
    ) -> CallError {
        let trap = budget.status_only && matches!(ended, Ok(Ok(Some(Ended::Trapped(_)))));
        let refused = unanswered(ended, self.mailboxes.is_closed());
        self.not_now(target, &refused, "call");
        CallError::Failed(if trap {
            "target trapped".into()
        } else {
            format!("callee unavailable: {}", refused.why)
        })
    }
}

impl ServiceInner {
    /// An `actors.call` of an actor nobody holds (ADR 0041): placed on a
    /// lighter node if the rule says so, the call's answer then. `Err`
    /// hands the call back to run here, with whether the record must be
    /// read again (a hop that was refused or never read).
    #[allow(clippy::type_complexity)]
    async fn place_call(
        &self,
        cluster: &crate::cluster::Cluster,
        target: &ActorAddress,
        chain: &[ActorAddress],
        req: Request<http_body_util::Full<bytes::Bytes>>,
        budget: &BodyBudget,
        head: bool,
    ) -> Result<
        Result<CallResponse, CallError>,
        Box<(Request<http_body_util::Full<bytes::Bytes>>, bool)>,
    > {
        use crate::cluster::{Choice, Hop};
        let (node, fill) = match cluster.choose_placement(target, super::load::rooms(self), true) {
            Choice::NotPlaceable => return Err(Box::new((req, false))),
            Choice::Keep(reason) => {
                crate::metrics::placement_kept(&self.app_labels, reason);
                return Err(Box::new((req, false)));
            }
            Choice::Place { node, fill } => (node, fill),
        };
        let (parts, body) = req.into_parts();
        let body = match http_body_util::BodyExt::collect(body).await {
            Ok(collected) => collected.to_bytes(),
            Err(never) => match never {},
        };
        let hop = Request::from_parts(parts.clone(), http_body_util::Full::new(body.clone()));
        let sent = cluster.call_placed(&node, target, chain, hop, fill).await;
        crate::metrics::placement_sent(&self.app_labels, "call", sent.outcome());
        match sent {
            Hop::Answered(response) => {
                if response
                    .headers()
                    .get(SERVED_BY)
                    .is_some_and(|v| v.as_bytes() == node.as_bytes())
                {
                    self.remember_owner(target, &node);
                }
                Ok(collect_hop_response(response, budget, head).await)
            }
            Hop::Refused | Hop::Unsent | Hop::Apart => {
                // A refusal because the receiver holds the actor's
                // companion says nothing of its load: no backoff.
                if !matches!(sent, Hop::Apart) {
                    cluster.placement_backoff(&node);
                }
                Err(Box::new((
                    Request::from_parts(parts, http_body_util::Full::new(body)),
                    true,
                )))
            }
            Hop::Failed(e) => {
                cluster.placement_backoff(&node);
                Ok(Err(CallError::Failed(e)))
            }
        }
    }
}

/// A copy of a call's buffered request, to run it here after a peer did
/// not: method, path, version, headers and body.
fn copy_request(
    req: &Request<http_body_util::Full<bytes::Bytes>>,
) -> Request<http_body_util::Full<bytes::Bytes>> {
    let mut copy = Request::new(req.body().clone());
    *copy.method_mut() = req.method().clone();
    *copy.uri_mut() = req.uri().clone();
    *copy.version_mut() = req.version();
    *copy.headers_mut() = req.headers().clone();
    // The call's trace context: the event it runs as here is the call's.
    if let Some(context) = req.extensions().get::<crate::traces::Trace>() {
        copy.extensions_mut().insert(*context);
    }
    if let Some(hold) = req.extensions().get::<crate::cluster::CallerHold>() {
        copy.extensions_mut().insert(hold.clone());
    }
    if let Some(dispatch) = req.extensions().get::<crate::cluster::JobDispatch>() {
        copy.extensions_mut().insert(dispatch.clone());
    }
    copy
}

/// Whether a peer's answer to an event sent to it (by a drain, or kept
/// apart) says the event did not run there: a host's `503` before the
/// actor, neither answered by it (`x-wasmkeep-node`) nor of unknown outcome
/// (a draining peer, no slot, ownership changing). Not that of an actor
/// that waits there after a restore ([`waits_there`]): it would here too.
pub(super) fn not_run_by_peer<B>(response: &Response<B>) -> bool {
    response.status() == StatusCode::SERVICE_UNAVAILABLE
        && !response.headers().contains_key(SERVED_BY)
        && !response.headers().contains_key(crate::cluster::OUTCOME)
        && !waits_there(response)
}

/// Whether a peer refused an event because the actor, which it holds, was
/// restored and must wait before it runs again (ADR 0058, section 1.2): what
/// is remembered of the owner is right, and there is nothing to send again,
/// here or there, before the time it names. The one `503` to a request or a
/// call that carries [`crate::cluster::ACTOR_BUSY`]; an upgrade's can also
/// come from an actor whose queue was full.
pub(super) fn waits_there<B>(response: &Response<B>) -> bool {
    response.status() == StatusCode::SERVICE_UNAVAILABLE
        && !response.headers().contains_key(SERVED_BY)
        && response.headers().contains_key(crate::cluster::ACTOR_BUSY)
}

/// Whether a peer refused an event because the actor's record names another
/// owner ([`crate::cluster::OWNER_SEEN`]): it neither ran it nor sent it on,
/// so it may be sent again. Never the actor's own answer, whatever headers
/// it sets.
pub(super) fn owned_elsewhere<B>(response: &Response<B>) -> bool {
    not_run_by_peer(response) && response.headers().contains_key(crate::cluster::OWNER_SEEN)
}

/// Whether a peer's answer to an event sent to it says the peer failed, so
/// it is suspected for a while: a host's `5xx` that its actor did not
/// answer. A `500` is the actor's error (a trap, a restore that failed) and
/// a `5xx` with `x-wasmkeep-node` the actor's own answer: neither is the
/// node's. Nor is "ownership is changing" from a peer that read the
/// actor's record as naming another owner ([`crate::cluster::OWNER_SEEN`]):
/// the event goes the ordinary path to that owner. Nor is a relayed
/// upgrade refused because its actor's mailbox was full
/// ([`crate::cluster::ACTOR_BUSY`]).
pub(super) fn peer_failed<B>(response: &Response<B>) -> bool {
    response.status().is_server_error()
        && response.status() != StatusCode::INTERNAL_SERVER_ERROR
        && !response.headers().contains_key(SERVED_BY)
        && !response.headers().contains_key(crate::cluster::OWNER_SEEN)
        && !response.headers().contains_key(crate::cluster::ACTOR_BUSY)
}

/// Headers `actors.call` drops from a guest's request.
pub(super) use crate::cluster::HOP_BY_HOP;

/// Longest a node's signed call may take to send its body.
pub(super) const SIGNED_BODY_TIMEOUT: Duration = Duration::from_secs(30);

/// Longest a client's request may take to send its body when it is read
/// into memory before anything runs: a wake-up that would be placed, or
/// one kept beside the actor's companion (at most
/// [`crate::cluster::MAX_PLACED_BODY`] either way).
pub(super) const PLACED_BODY_TIMEOUT: Duration = Duration::from_secs(30);

/// Headers one call may carry. The callee gets them as its request's,
/// which no `fields` size check covers, so a call is held to a client's
/// request head (`crate::http::MAX_REQUEST_HEADERS`), less room for the
/// headers the host adds (`host`, the body's length).
pub(super) const MAX_CALL_HEADERS: usize = crate::http::MAX_REQUEST_HEADERS - 4;

/// Bytes of path and headers one call may carry, counted as on the wire
/// (name, value and 4 bytes per header): a client's head cap
/// (`crate::http::MAX_REQUEST_HEAD_BYTES`) less room for what the host
/// adds (the `/actor/...` prefix of the path, `host`, the body's length).
pub(super) const MAX_CALL_HEAD_BYTES: usize = crate::http::MAX_REQUEST_HEAD_BYTES - 2 * 1024;

/// Callers a call's chain may hold, the caller included: a hop to another
/// node carries one header per caller, within the receiving port's
/// reserve for the hop's own headers.
pub(super) const MAX_CALL_CHAIN: usize = 16;

/// `request` as the callee gets it. Refused with `TooLarge` past
/// [`MAX_CALL_HEADERS`] headers or [`MAX_CALL_HEAD_BYTES`] of path and
/// headers.
pub(super) fn build_request(
    from: &Caller,
    to: &ActorAddress,
    request: CallRequest,
) -> Result<Request<http_body_util::Full<bytes::Bytes>>, CallError> {
    if !request.path.starts_with('/') {
        return Err(CallError::Failed("path must start with /".into()));
    }
    let head_bytes = request
        .headers
        .iter()
        .try_fold(request.path.len(), |sum, (n, v)| {
            sum.checked_add(n.len() + v.len() + 4)
        });
    if request.headers.len() > MAX_CALL_HEADERS
        || head_bytes.is_none_or(|n| n > MAX_CALL_HEAD_BYTES)
    {
        return Err(CallError::TooLarge);
    }
    let mut builder = Request::builder()
        .method(request.method.as_str())
        .uri(request.path.as_str())
        .header(hyper::header::HOST, "actor.wasmkeep.internal");
    for (name, value) in &request.headers {
        // The host frames the body and the connection; a guest's framing
        // or upgrade headers would cut the body or reroute the call.
        if HOP_BY_HOP.iter().any(|h| name.eq_ignore_ascii_case(h)) {
            continue;
        }
        // The `x-wasmkeep-` range is the host's, for every caller (ADR
        // 0023): who is calling, the chain, the forwarded mark, the node
        // markers, hand-offs, takes, the app, and any name added later. A
        // local call reaches the callee without the stripping requests from
        // the port get, so nothing of it may come from a guest, but for
        // the SDKs' own protocol between actors.
        if is_wasmkeep_header(name) && !SDK_HEADERS.iter().any(|h| name.eq_ignore_ascii_case(h)) {
            continue;
        }
        builder = builder.header(name.as_str(), value.as_str());
    }
    let mut req = builder
        .body(http_body_util::Full::new(bytes::Bytes::from(request.body)))
        .map_err(|e| CallError::Failed(format!("invalid request: {e}")))?;
    // The same encoding as calls arriving from another node: the name
    // percent-encoded, so the value is unambiguous and plain ASCII.
    for (header, value) in [
        ("x-wasmkeep-actor", encode_address(to)),
        ("x-wasmkeep-caller", from.value(to.tenant())),
    ] {
        if let Ok(value) = hyper::header::HeaderValue::from_str(&value) {
            req.headers_mut().insert(header, value);
        }
    }
    if let Some(value) = from.incarnation()
        && let Ok(value) = hyper::header::HeaderValue::from_str(value)
    {
        req.headers_mut()
            .insert(crate::cluster::CALLER_INCARNATION, value);
    }
    Ok(req)
}

/// Whether `name` is in the host's `x-wasmkeep-` range, in any case and with `_` for any
/// `-` of the prefix: many a library reads `x_wasmkeep_caller` as `x-wasmkeep-caller`, so
/// what is removed from a request is removed in both spellings, on every port.
pub(crate) fn is_wasmkeep_header(name: &str) -> bool {
    let prefix = WASMKEEP_PREFIX.as_bytes();
    name.as_bytes().get(..prefix.len()).is_some_and(|given| {
        let same = |(given, own): (&u8, &u8)| {
            given.eq_ignore_ascii_case(own) || (*own == b'-' && *given == b'_')
        };
        given.iter().zip(prefix).all(same)
    })
}

/// The names in the `x-wasmkeep-` range that guests send each other on
/// `actors.call`: the SDKs' key-value and queue protocol, in every SDK
/// since 0.1.0, and the sharded map's hint request, in the SDKs since 0.16
/// (ADR 0023, the notes under "Header hygiene"). The host gives them no
/// meaning. Exact names: any other name in the range is dropped.
const SDK_HEADERS: [&str; 5] = [
    "x-wasmkeep-kv-expect",
    "x-wasmkeep-kv-ttl-ms",
    "x-wasmkeep-kv-durable",
    "x-wasmkeep-queue-delay-ms",
    "x-wasmkeep-shard-hint",
];

/// The prefix of every header the host sets or reads itself.
const WASMKEEP_PREFIX: &str = "x-wasmkeep-";

/// [`collect_response`] for an answer that came over a hop. The host's
/// `x-wasmkeep-outcome: unknown` on an answer no guest made (no
/// `x-wasmkeep-node`) reaches the calling guest (ADR 0023): the request may
/// have run, and an SDK must not send it again. A guest's answer over a hop
/// always names its node, so a callee cannot pass one on.
pub(super) async fn collect_hop_response(
    response: Response<HyperOutgoingBody>,
    budget: &BodyBudget,
    head: bool,
) -> Result<CallResponse, CallError> {
    if budget.status_only && crate::cluster::is_job_not_sent(&response) {
        return Err(CallError::Failed(wasmkeep_sdk::jobs::JOB_NOT_SENT.into()));
    }
    let headers = response.headers();
    let unknown = !headers.contains_key(SERVED_BY)
        && headers
            .get(crate::cluster::OUTCOME)
            .is_some_and(|v| v.as_bytes() == b"unknown");
    let mut collected = collect_response(response, budget, head).await?;
    if unknown {
        collected
            .headers
            .push((crate::cluster::OUTCOME.to_owned(), "unknown".to_owned()));
    }
    Ok(collected)
}

/// Reads a call's answer into memory, its bytes taken from `budget`.
/// `head`: the call was a HEAD, whose answer has no body.
pub(super) async fn collect_response(
    response: Response<HyperOutgoingBody>,
    budget: &BodyBudget,
    head: bool,
) -> Result<CallResponse, CallError> {
    use http_body_util::BodyExt;
    let (parts, mut body) = response.into_parts();
    if budget.status_only {
        // Poll only up to the first 4 KiB. Drop the rest of the final
        // frame and the stream. No body bytes or headers enter the guest.
        let mut left = budget.left();
        while left > 0 {
            let Some(frame) = body.frame().await else {
                break;
            };
            let frame = frame.map_err(|_| CallError::Failed("answer cut off".into()))?;
            if let Ok(data) = frame.into_data() {
                left = left.saturating_sub(data.len());
            }
        }
        return Ok(CallResponse {
            status: parts.status.as_u16(),
            headers: vec![],
            body: vec![],
        });
    }
    // An answer that says it is larger than what is left fails before
    // taking anything, so it cannot push a sibling's answer out. An answer
    // known to have no body (a HEAD's, a 1xx, 204 or 304) may still give
    // the length a GET would get: only what arrives is counted there.
    let bodiless = head
        || parts.status.is_informational()
        || parts.status == StatusCode::NO_CONTENT
        || parts.status == StatusCode::NOT_MODIFIED;
    let declared = parts
        .headers
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if !bodiless && declared.is_some_and(|n| n > budget.left() as u64) {
        return Err(CallError::TooLarge);
    }
    // Counted as it arrives, so that the entries of a batch together
    // never hold more than the budget. Without a length, which entry of a
    // batch fails depends on arrival order (ADR 0025).
    // A timeout drops this future in the middle of a frame wait. Refund
    // partial bodies on cancellation as well as on a read error.
    struct PartialBody<'a> {
        budget: &'a BodyBudget,
        taken: usize,
    }
    impl Drop for PartialBody<'_> {
        fn drop(&mut self) {
            if self.taken != 0 {
                self.budget.give(self.taken);
            }
        }
    }
    let mut partial = PartialBody { budget, taken: 0 };
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame =
            frame.map_err(|e| CallError::Failed(format!("reading the response body: {e}")))?;
        if let Ok(data) = frame.into_data() {
            if !budget.take(data.len()) {
                return Err(CallError::TooLarge);
            }
            partial.taken += data.len();
            bytes.extend_from_slice(&data);
        }
    }
    partial.taken = 0;
    let body = bytes;
    // The SDK step marker is the only guest reply header in the
    // reserved range that reaches the caller (ADR 0023).
    // collect_hop_response adds back the host's unknown outcome.
    // Drop hop framing. The complete body keeps its content length.
    let headers = parts
        .headers
        .iter()
        .filter(|(k, _)| {
            let k = k.as_str();
            k == "x-wasmkeep-steps"
                || (!is_wasmkeep_header(k) && (k == "content-length" || !HOP_BY_HOP.contains(&k)))
        })
        .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
        .collect();
    Ok(CallResponse {
        status: parts.status.as_u16(),
        headers,
        body,
    })
}

#[cfg(test)]
mod budget_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

    use super::*;

    fn answer(len: usize, declared: Option<usize>) -> Response<HyperOutgoingBody> {
        let text = "x".repeat(len);
        let mut response = text_response(StatusCode::OK, &text);
        if let Some(n) = declared {
            response
                .headers_mut()
                .insert(hyper::header::CONTENT_LENGTH, n.into());
        }
        response
    }

    #[tokio::test]
    async fn a_job_stops_after_four_kib_and_keeps_only_status() {
        use http_body_util::{BodyExt, StreamBody};
        let mut frames = 0;
        let data = futures_util::stream::poll_fn(move |_| {
            frames += 1;
            assert!(frames <= 2, "read past the bound");
            let bytes = bytes::Bytes::from(vec![b'x'; 2048]);
            std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(bytes))))
        });
        let body: HyperOutgoingBody = StreamBody::new(data).boxed_unsync();
        let response = Response::builder()
            .status(201)
            .header("content-length", MAX_CALL_BODY + 1)
            .body(body)
            .unwrap();
        let reply = collect_response(response, &BodyBudget::job(), false)
            .await
            .unwrap();
        assert_eq!(reply.status, 201);
        assert!(reply.body.is_empty() && reply.headers.is_empty());
    }

    #[tokio::test]
    async fn cancelled_collector_refunds_partial_body() {
        use futures_util::{StreamExt, stream};
        use http_body_util::{BodyExt, StreamBody};
        let budget = BodyBudget::one();
        let frame = hyper::body::Frame::data(bytes::Bytes::from(vec![0; 9 << 20]));
        let stream = stream::iter([Ok(frame)]).chain(stream::pending());
        let response = Response::new(StreamBody::new(stream).boxed_unsync());
        let mut collecting = Box::pin(collect_response(response, &budget, false));
        assert!(futures_util::poll!(&mut collecting).is_pending());
        assert_eq!(budget.left(), 7 << 20);
        drop(collecting);
        let sibling = collect_response(answer(8 << 20, None), &budget, false)
            .await
            .unwrap();
        assert_eq!(sibling.body.len(), 8 << 20);
        assert_eq!(budget.left(), 8 << 20);
    }

    #[tokio::test]
    async fn a_batch_shares_one_response_budget() {
        let budget = BodyBudget::one();
        let nine = 9 << 20;
        assert_eq!(
            collect_response(answer(nine, None), &budget, false)
                .await
                .unwrap()
                .body
                .len(),
            nine
        );
        // The second 9 MiB answer passes the batch's 16 MiB: refused, and
        // what it had taken is given back.
        assert!(matches!(
            collect_response(answer(nine, None), &budget, false).await,
            Err(CallError::TooLarge)
        ));
        assert_eq!(budget.left(), MAX_CALL_BODY - nine);
        assert!(
            collect_response(answer(1 << 20, None), &budget, false)
                .await
                .is_ok()
        );
    }

    /// A HEAD's answer, a 204 and a 304 have no body whatever their
    /// `content-length` says (it describes the body a GET would get), so
    /// the declared length is not held against the budget.
    #[tokio::test]
    async fn an_answer_without_a_body_is_not_judged_on_its_length() {
        let budget = BodyBudget::one();
        let declared = MAX_CALL_BODY + 1;
        let mut ok = answer(0, Some(declared));
        let r = collect_response(ok, &budget, true).await.unwrap();
        assert_eq!((r.status, r.body.len()), (200, 0));
        assert!(
            r.headers
                .iter()
                .any(|(k, v)| k == "content-length" && *v == declared.to_string())
        );
        for status in [StatusCode::NO_CONTENT, StatusCode::NOT_MODIFIED] {
            ok = answer(0, Some(declared));
            *ok.status_mut() = status;
            let r = collect_response(ok, &budget, false).await.unwrap();
            assert_eq!(r.status, status.as_u16());
        }
        assert_eq!(budget.left(), MAX_CALL_BODY);
        // A GET's answer is still refused on its declared length.
        assert!(matches!(
            collect_response(answer(0, Some(declared)), &budget, false).await,
            Err(CallError::TooLarge)
        ));
    }

    #[tokio::test]
    async fn an_answer_declared_too_large_takes_nothing() {
        let budget = BodyBudget::one();
        assert!(matches!(
            collect_response(answer(10, Some(MAX_CALL_BODY + 1)), &budget, false).await,
            Err(CallError::TooLarge)
        ));
        assert_eq!(budget.left(), MAX_CALL_BODY);
        // A single call still takes its whole 16 MiB.
        let r = collect_response(answer(MAX_CALL_BODY, Some(MAX_CALL_BODY)), &budget, false).await;
        assert_eq!(r.unwrap().body.len(), MAX_CALL_BODY);
    }
}

#[cfg(test)]
mod peer_answer_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

    use super::*;

    fn answer(status: StatusCode, headers: &[(&'static str, &'static str)]) -> Response<()> {
        let mut r = Response::new(());
        *r.status_mut() = status;
        for (k, v) in headers {
            r.headers_mut()
                .insert(*k, hyper::header::HeaderValue::from_static(v));
        }
        r
    }

    /// ADR 0041, amendment of 2026-11-22: a peer's host `503` before the
    /// actor (draining, no slot, ownership changing) is "not run": run it
    /// here, the peer suspected. The actor's own answer, an unknown outcome
    /// or an actor error (`500`, a trap) never is, and a `500` never
    /// suspects the peer.
    #[test]
    fn a_peers_answer_says_whether_it_ran_and_whether_the_node_failed() {
        let unavailable = StatusCode::SERVICE_UNAVAILABLE;
        let host = answer(unavailable, &[("retry-after", "1")]);
        assert!(not_run_by_peer(&host) && peer_failed(&host));
        let actor = answer(unavailable, &[("x-wasmkeep-node", "b")]);
        assert!(!not_run_by_peer(&actor) && !peer_failed(&actor));
        let unknown = answer(unavailable, &[("x-wasmkeep-outcome", "unknown")]);
        assert!(!not_run_by_peer(&unknown) && peer_failed(&unknown));
        // A peer that read the record as naming another owner (ADR 0040,
        // amendment of 2026-11-22): not run, and nothing wrong with it.
        let seen = answer(
            unavailable,
            &[("retry-after", "1"), ("x-wasmkeep-owner-seen", "c")],
        );
        assert!(not_run_by_peer(&seen) && !peer_failed(&seen));
        // The one for an upgrade names nobody: a relay of 0.18.0 or earlier
        // passes the mark on to the client.
        let unnamed = crate::cluster::owner_changing(None);
        assert_eq!(unnamed.headers()[crate::cluster::OWNER_SEEN], "1");
        assert!(!peer_failed(&unnamed));
        // An upgrade's actor whose mailbox was full (ADR 0040, amendment
        // of 2026-12-09): the node is alive.
        let busy = answer(
            unavailable,
            &[("retry-after", "1"), ("x-wasmkeep-actor-busy", "1")],
        );
        assert!(!peer_failed(&busy));
        // A restored actor that waits: held there, so neither sent again nor
        // run here, and its node is not suspected.
        assert!(waits_there(&busy) && !not_run_by_peer(&busy) && !owned_elsewhere(&busy));
        for other in [&host, &actor, &seen] {
            assert!(!waits_there(other));
        }
        let trap = answer(StatusCode::INTERNAL_SERVER_ERROR, &[]);
        assert!(!not_run_by_peer(&trap) && !peer_failed(&trap));
        let late = answer(
            StatusCode::GATEWAY_TIMEOUT,
            &[("x-wasmkeep-outcome", "unknown")],
        );
        assert!(!not_run_by_peer(&late) && peer_failed(&late));
        let ok = answer(StatusCode::OK, &[("x-wasmkeep-node", "b")]);
        assert!(!not_run_by_peer(&ok) && !peer_failed(&ok));
    }

    fn hop_answer(
        status: StatusCode,
        headers: &[(&'static str, &'static str)],
    ) -> Response<HyperOutgoingBody> {
        let mut r = text_response(status, "");
        for (k, v) in headers {
            r.headers_mut()
                .insert(*k, hyper::header::HeaderValue::from_static(v));
        }
        r
    }

    fn has_unknown(response: &CallResponse) -> bool {
        response
            .headers
            .iter()
            .any(|(k, v)| k == "x-wasmkeep-outcome" && v == "unknown")
    }

    #[tokio::test]
    async fn the_step_marker_reaches_the_caller_locally_and_over_a_hop() {
        let budget = BodyBudget::one();
        let reply = || {
            hop_answer(
                StatusCode::CONFLICT,
                &[
                    ("x-wasmkeep-steps", "1;input=65536"),
                    ("x-wasmkeep-steps-extra", "x"),
                    ("x-wasmkeep-node", "b"),
                    ("x-wasmkeep-outcome", "unknown"),
                ],
            )
        };
        for answer in [
            collect_response(reply(), &budget, false).await.unwrap(),
            collect_hop_response(reply(), &budget, false).await.unwrap(),
        ] {
            let sdk: Vec<_> = answer
                .headers
                .iter()
                .filter(|(k, _)| k.starts_with("x-wasmkeep-"))
                .collect();
            assert_eq!(
                sdk,
                [&("x-wasmkeep-steps".to_string(), "1;input=65536".to_string())]
            );
        }
    }

    #[tokio::test]
    async fn only_a_remote_hosts_unsent_answer_does_not_count_as_a_job_attempt() {
        use wasmkeep_sdk::jobs;
        let response = crate::cluster::job_not_sent();
        let answer = collect_hop_response(response, &BodyBudget::job(), false).await;
        assert!(matches!(answer, Err(CallError::Failed(why)) if why == jobs::JOB_NOT_SENT));
        let mut guest = crate::cluster::job_not_sent();
        guest
            .headers_mut()
            .insert(crate::cluster::SERVED_BY, "b".parse().unwrap());
        assert_eq!(
            collect_hop_response(guest, &BodyBudget::job(), false)
                .await
                .unwrap()
                .status,
            503
        );
        // Ordinary callers retain the existing status response.
        assert_eq!(
            collect_hop_response(crate::cluster::job_not_sent(), &BodyBudget::one(), false)
                .await
                .unwrap()
                .status,
            503
        );
        let mut unknown =
            crate::http::text_response(hyper::StatusCode::SERVICE_UNAVAILABLE, "unknown");
        unknown
            .headers_mut()
            .insert(crate::cluster::OUTCOME, "unknown".parse().unwrap());
        assert_eq!(
            collect_hop_response(unknown, &BodyBudget::job(), false)
                .await
                .unwrap()
                .status,
            503
        );
    }

    /// ADR 0023, amendment of 2026-12-17: a hop's answer the host made to
    /// say the request may have run (a receiver whose caller's pin lapsed
    /// while it ran) keeps that outcome for the calling guest, so that an
    /// SDK does not send it again. A guest's answer, which always names
    /// its node, never passes one on.
    #[tokio::test]
    async fn a_hops_unknown_outcome_reaches_the_caller() {
        let budget = BodyBudget::one();
        let unavailable = StatusCode::SERVICE_UNAVAILABLE;
        let unknown = &[("x-wasmkeep-outcome", "unknown")];
        let host = collect_hop_response(hop_answer(unavailable, unknown), &budget, false)
            .await
            .unwrap();
        assert_eq!(host.status, 503);
        assert!(has_unknown(&host));
        let guest = collect_hop_response(
            hop_answer(
                unavailable,
                &[("x-wasmkeep-outcome", "unknown"), ("x-wasmkeep-node", "b")],
            ),
            &budget,
            false,
        )
        .await
        .unwrap();
        assert!(!has_unknown(&guest));
        assert!(
            guest
                .headers
                .iter()
                .all(|(k, _)| !k.starts_with("x-wasmkeep-"))
        );
        let ok = collect_hop_response(
            hop_answer(StatusCode::OK, &[("x-wasmkeep-node", "b")]),
            &budget,
            false,
        )
        .await
        .unwrap();
        assert!(
            ok.headers
                .iter()
                .all(|(k, _)| !k.starts_with("x-wasmkeep-"))
        );
        // A local callee's answer: whatever it set, dropped.
        let local = collect_response(hop_answer(unavailable, unknown), &budget, false)
            .await
            .unwrap();
        assert!(!has_unknown(&local));
    }
}

#[cfg(test)]
mod owner_hint_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

    use super::*;

    fn answer(by: &'static str) -> Response<()> {
        let mut response = Response::new(());
        response
            .headers_mut()
            .insert(SERVED_BY, hyper::header::HeaderValue::from_static(by));
        response
    }

    fn service(data: &std::path::Path) -> ActorService {
        let config = ActorConfig::new(data);
        ActorService::new(crate::test_runtime(), config, Vec::new()).unwrap()
    }

    /// An owner's answer keeps its name from the start of the hop, for
    /// requests only, and only what is still remembered of that owner.
    #[tokio::test]
    async fn an_owners_answer_prolongs_what_is_remembered_of_it_and_nothing_else() {
        let data = tempfile::tempdir().unwrap();
        let service = service(data.path());
        let inner = &service.inner;
        let x = ActorAddress::new("default", "t", "x").unwrap();
        let named = |owner: &str| Some(owner.to_owned());

        // Not remembered (never, or forgotten while the hop ran): not learned.
        inner.owner_answered(&x, "a", now_ms(), &answer("a"));
        assert_eq!(inner.answering_owner(&x), None);

        // Past its second, the answer still names it, but not for what may
        // not be sent again.
        inner.remember_owner(&x, "a");
        inner.owner_hints().get_mut(&x).unwrap().until = 0;
        inner.owner_answered(&x, "a", now_ms(), &answer("a"));
        assert_eq!(inner.answering_owner(&x), named("a"));
        assert_eq!(inner.cached_owner(&x), None);

        // Read again, the same name keeps what its answers gave it.
        inner.remember_owner(&x, "a");
        assert_eq!(inner.answering_owner(&x), named("a"));

        // From the start of the hop: an answer a second later says nothing.
        inner.forget_owner(&x);
        inner.remember_owner(&x, "a");
        inner.owner_answered(&x, "a", now_ms() - HINT_MS, &answer("a"));
        assert_eq!(inner.answering_owner(&x), None);

        // Restored, and waiting: that node holds it.
        inner.remember_owner(&x, "a");
        let mut waits = Response::new(());
        *waits.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        inner.owner_answered(&x, "a", now_ms(), &waits);
        assert_eq!(inner.answering_owner(&x), None, "any other 503");
        let mark = hyper::header::HeaderValue::from_static("1");
        waits.headers_mut().insert(crate::cluster::ACTOR_BUSY, mark);
        inner.owner_answered(&x, "a", now_ms(), &waits);
        assert_eq!(inner.answering_owner(&x), named("a"));
        inner.forget_owner(&x);

        // Another owner learned meanwhile is newer.
        inner.remember_owner(&x, "b");
        inner.owner_answered(&x, "a", now_ms(), &answer("a"));
        assert_eq!(inner.answering_owner(&x), None);
        assert_eq!(inner.cached_owner(&x), named("b"));

        // Answered by another node than the one asked, or by no actor.
        inner.owner_answered(&x, "b", now_ms(), &answer("a"));
        inner.owner_answered(&x, "b", now_ms(), &Response::new(()));
        assert_eq!(inner.answering_owner(&x), None);

        // Forgotten: both.
        inner.owner_answered(&x, "b", now_ms(), &answer("b"));
        assert_eq!(inner.answering_owner(&x), named("b"));
        inner.forget_owner(&x);
        assert_eq!(inner.answering_owner(&x), None);
        assert_eq!(inner.cached_owner(&x), None);
    }

    /// What a read of over a second finds routes no other request, but the
    /// answer of the one it routed keeps its name; not over a newer one.
    #[tokio::test]
    async fn a_name_read_too_slowly_waits_for_its_owners_answer() {
        let data = tempfile::tempdir().unwrap();
        let service = service(data.path());
        let inner = &service.inner;
        let x = ActorAddress::new("default", "t", "x").unwrap();
        let named = |owner: &str| Some(owner.to_owned());
        let slowly = now_ms() - HINT_MS - 200;

        inner.remember_owner_asked_at(&x, "a", slowly);
        assert_eq!(inner.cached_owner(&x), None);
        assert_eq!(inner.answering_owner(&x), None);
        inner.owner_answered(&x, "a", now_ms(), &answer("a"));
        assert_eq!(inner.answering_owner(&x), named("a"));

        inner.remember_owner(&x, "b");
        inner.remember_owner_asked_at(&x, "a", slowly);
        assert_eq!(inner.cached_owner(&x), named("b"));
    }

    /// Answer after answer, each within the last one's second: the name goes
    /// ten seconds after the record was read all the same.
    #[tokio::test]
    async fn answers_keep_a_name_for_a_bounded_time_however_many_come() {
        let data = tempfile::tempdir().unwrap();
        let service = service(data.path());
        let x = ActorAddress::new("default", "t", "x").unwrap();
        service.inner.remember_owner(&x, "a");
        let learned = service.inner.owner_hints().get(&x).unwrap().learned;
        for tenths in 1..=200 {
            let sent = learned + tenths * 100;
            service.inner.owner_answered(&x, "a", sent, &answer("a"));
            let hints = service.inner.owner_hints();
            let until = hints.get(&x).unwrap().served_until;
            assert_eq!(until, (sent + HINT_MS).min(learned + RENEWED_FOR_MS));
        }
        // A new read starts the time again.
        service.inner.remember_owner(&x, "a");
        let hints = service.inner.owner_hints();
        assert!(hints.get(&x).unwrap().learned >= learned);
    }
}
