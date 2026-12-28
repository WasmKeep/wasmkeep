//! `wasmkeep_cluster::node_lease` (ADR 0020) under madsim: three nodes with
//! skewed clocks plus a twin of the first (a second process configured
//! with its node id), one bucket, one actor, seeded faults (cut links that
//! drop requests and replies, slow writes that land late after their reply
//! was lost, crashes and restarts as a new instance, clean stops).
//!
//! Each process runs on the simulations' shared node (`wasmkeep_sim::node`,
//! the server's rules): the start check, its lease on a task of its own
//! (renewed on the server's schedule, `node_lease::Renewals`: a quarter
//! of `ttl - safety` after the last acknowledged write, a lapse ending its
//! holds into the
//! pending releases, stale peers watched and fenced, pending releases and
//! unresolved acquires retried under the actor's lock), and the workload:
//! it acquires the actor's ownership record when it holds nothing, acts
//! while the hold may act, gives the hold up now and then, and stops
//! cleanly now and then; a lost lease ends the process. Checked: never two
//! processes acting as owner at the same global moment (the twin counts as
//! another process), and never one generation for two holds. Each broken
//! variant must be caught on some seed. An operator fences nodes at
//! random, live or not, as `wasmkeep cluster fence` may. The correct run
//! must also take the record over each way the free rule allows (from
//! nobody, from a fenced node, from a node's older instance), and the twin
//! must hold the actor now and then.
//!
//! With waiters (`a_waiter_follows_the_owner_watch`), a process refused
//! because another node holds the actor may keep asking as the server
//! keeps a request for a dead node's actor: it feeds an
//! `OwnerWatch` (`wasmkeep_cluster::failover`) from its own reads of the
//! node leases (one per node; a node whose read fails is kept as last read
//! and passed as not read just now, as the server's rounds do) and asks
//! again only when its `Waiter` says so, until a
//! deadline. The same checks hold with those acquisitions; a waiter never
//! asks while the holder is only stale, nor more often than its retry
//! period; and after a crash with one request per survivor and no retry
//! (`a_waiter_takes_over_after_a_crash`), a survivor holds the actor
//! within the wait. This models acquisitions, not requests: what a kept
//! request's caller sees is the cluster tests' to show.
//!
//! With stale reads (`stale_lease_reads_never_free_a_held_record`), the
//! record clients' reads of node leases now and then return the body the
//! process was served before the newest one: the same checks hold, and
//! judging those bodies as read instead of reading them again is caught
//! (ADR 0020, amendment on lease reads). A first read that is stale, of a
//! body the process never saw past, is not modelled: the rule does not
//! close it. Sticky stale reads (`sticky_stale_reads_never_free_a_held_record`)
//! have a replica keep serving one old body to every read of the process
//! for up to twice the unpin window, a body of what the process saw
//! succeeded: the superseded instances and created fences hold it behind,
//! and unpinning it (the rules before) is caught.
//!
//! With moves (`rebalance_moves_and_cold_takes_keep_one_holder`, ADR 0040,
//! section 14), two more events run beside the others. A holder now and
//! then moves the actor as the rebalance pass does: it stops acting (its
//! sockets closed, instance and database dropped), releases its hold, and
//! once the release landed sends another node a take call, which that
//! node's process answers by acquiring, as any acquisition. And a process
//! holding nothing now and then sends a take call to another node first
//! (a cold socket asking its home), and acquires itself only if that take
//! was refused, lost or not answered in time. Take calls may be lost or
//! late, and land on whichever process runs that node id (the twin
//! included). The same checks hold; a mover that releases before it stops
//! acting, and a target that takes the call for a grant (the record
//! written whoever holds it), are caught.
//!
//! Ignoring the node's epoch rule is never caught here, and a test says
//! why (`ignoring_the_epoch_is_never_caught_here`).
//!
//! The generation floor (ADR 0045, as built in 0.11) is a bounded
//! interleaving model, not a seeded run (`support/generation_floor.rs`):
//! first acquisitions on a node of 0.10 and one of 0.11 (which reads no
//! marker and starts only under `markers none`), racing two runs of
//! `cluster markers clean` that may each stop at any step, over a marker a
//! restore before 0.10 left as the only carrier of a seed, and an actor's
//! delete and recreate. No record reuses a generation the actor's history
//! ever carried; the cleanup deleting or writing `markers none` before it
//! raises, and a node of 0.11 ignoring `markers kept`, are each caught.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::net::NetSim;
use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::failover::{OwnerWatch, Seen, Shown, Step, Verdict, Waiter};
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, NodeLeaseObject, NodeState, OwnerRecord, ReadEvent, ReadFault,
    created_fence, fence_window_ms, frees, older_than, operator_fence, tail,
};
use wasmkeep_sim::check::{DoubleOwnership, double_ownership, stop_process};
use wasmkeep_sim::driver::{Claim, Env, SkewedClock};
use wasmkeep_sim::node::{
    Breaks, Held, LeaseNode, NodeBuckets, NodeSetup, UNRESOLVED_WAIT_MS, take_fences,
    take_old_epoch_acts, take_unpins,
};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node_with};

const ACTOR: &str = "owners/t/c/a";
/// The madsim node running node n1's twin: a second process configured
/// with n1's id (an operator's mistake ADR 0020's start check survives).
const TWIN: usize = 3;
const NODES: &str = "nodes/";
const EPOCH_MS: u64 = 1_000_000;
/// The bucket client's timeout (`EpBucket::connect`): one attempt's limit.
const ATTEMPT_MS: u64 = 300;

#[derive(Clone, Copy)]
struct SimEnv(Instant);

impl SimEnv {
    fn now(&self) -> u64 {
        self.at(Instant::now())
    }

    fn at(&self, at: Instant) -> u64 {
        EPOCH_MS + u64::try_from(at.duration_since(self.0).as_millis()).unwrap()
    }
}

/// How long a node's lease counts as live in a waiter's view: three lease
/// periods plus the skew allowed, as the server's heartbeat horizon.
const HORIZON_MS: u64 = 1_300;
/// How often a waiting process lists the node leases.
const LISTING_MS: u64 = 300;
/// The least time between two tries of one waiter.
const RETRY_MS: u64 = 300;
/// How long a waiter keeps asking: ttl plus grace, the fence watch (a
/// lease period plus an attempt), a lease period until the fencer looks,
/// a listing, the jitter and a retry, and the skew allowed.
const WAIT_MS: u64 = 3_500;

/// ttl 1 s, grace 500 ms, safety 200 ms: tolerates 350 ms of skew.
fn config() -> LeaseConfig {
    LeaseConfig::new(1_000, 500, 200, 300).unwrap()
}

/// What the simulation deliberately breaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    Correct,
    /// The fence overwrites the node lease without its condition.
    UnconditionalFence,
    /// The look at the moment a lease and its grace end does not read the lease again.
    LookWithoutReading,
    /// The correct rules, the peers' reads stale now and then, for a node that dies for good
    /// ([`dies_for_good`]).
    StalePeersDeath,
    /// The same, and a node takes any end that a fence's read shows for the end of the
    /// lease it looked at.
    RemembersAnyEnd,
    /// The same, and a node never forgets a fence of its own.
    RemembersForGood,
    /// An acquisition writes the record's generation again.
    ReuseGeneration,
    /// A fenced node's records are free at once, without the time bound.
    FreeOnFenceAtOnce,
    /// The resolver releases what an unresolved acquire wrote even while
    /// this node holds the actor: a later acquisition that landed at the
    /// same generation is released under it (what the lock per actor and
    /// the check for a live hold close).
    ResolveWhileHeld,
    /// A lapse ends no hold: a hold acquired before it acts again once the
    /// lease is renewed (the node's epoch rule ignored).
    EpochIgnored,
    /// The correct rules, with waiters: a refused process may keep asking
    /// as its `OwnerWatch` and `Waiter` say.
    Waiters,
    /// Waiters that take the watch's `Free` for a grant: the record is
    /// written without asking whether its holder's node frees it.
    HintAsGrant,
    /// Waiters that never wait: a refusal is final, as without the wait.
    GiveUp,
    /// The correct rules, with a bucket whose node lease reads by the
    /// record clients now and then go back: they return the body this
    /// process was served before the newest one (a stale replica or cache).
    StaleReads,
    /// The same stale reads, judged as read: a record is freed on a body
    /// older than one of that lease the process already read (the rule
    /// before ADR 0020's amendment on lease reads).
    StaleReadsTrusted,
    /// The same stale reads, with the read back after a failed acquisition
    /// write judging its body as read.
    StaleReadBackUnchecked,
    /// The same stale reads, with a judgement whose every read was behind
    /// judging the last one anyway.
    StaleExhaustedJudged,
    /// Stale reads that may return a body this process was never served
    /// (the newest it was not given): a first stale read, which the rule
    /// does not close.
    StaleUnseen,
    /// The correct rules under stale reads, with every node's clock
    /// stepping back [`CLOCK_STEP_MS`] at [`CLOCK_STEP_AT_MS`] (the crash
    /// scenario only).
    StaleClockStep,
    /// The correct rules under stale reads, with a hot operator: it fences
    /// four times as often, deleting the lease before every fence, on a
    /// clock the full skew behind, so its created fences are dated before
    /// the bodies they follow.
    StaleHotOperator,
    /// The hot operator's stale reads, with a created fence ordered against
    /// named bodies by date alone (the rule before its window).
    StaleFenceByDate,
    /// The hot operator's stale reads, with a read that finds a lease
    /// absent leaving the unpin window running (the rule before).
    StaleAbsentKeepsWindow,
    /// The hot operator's stale reads, with the newest held unpinned onto
    /// whichever body is read once the window has passed, not onto the
    /// newest older body read since its last confirmation (the rule of
    /// 0.10.1 and before), and the window counted across gaps
    /// (`ReadFault::UnpinOntoRead`).
    StaleUnpinOntoRead,
    /// The hot operator's stale reads, with the window counted across gaps
    /// and every other rule kept (`ReadFault::RunAcrossGap`): the pair of
    /// `StaleUnpinOntoRead`.
    StaleRunAcrossGap,
    /// The correct rules under the hot operator's stale reads, with the
    /// peers' reads stale too: a process's heartbeat rounds, fence watch
    /// and start check may be served the body before the newest one they
    /// were served, as its record clients are.
    StalePeersHotOperator,
    /// Stale reads with a lease gone for the unpin window dropped from the
    /// newest reads (the rule of ADR 0020's amendment of 2026-11-27, never
    /// released): a lease deleted out of band and
    /// absent that long, then written again by a new process of its id,
    /// has the predecessor's bodies judged as first reads.
    StaleGoneDropped,
    /// Stale reads with the unpin window counted from the first behind
    /// read however long no read came since (the rule before), and no
    /// superseded instances kept, so the gap is what is tested.
    StaleUnpinAcrossGap,
    /// The correct rules under sticky stale reads: as `StaleReads`, but a
    /// stale answer naming what the process saw succeeded (a predecessor
    /// instance, or a created fence that a node's body replaced) is served
    /// on every read of that key for a while, up to twice the unpin window
    /// ([`StickyPins`]): a replica that keeps serving one old body.
    StaleSticky,
    /// Sticky stale reads with the unpin window allowed to make a
    /// superseded instance's body the newest (`ReadFault::UnpinsSuperseded`,
    /// the rule before ADR 0020's amendment of 2026-11-30 (2)).
    StaleStickyUnpinsSuperseded,
    /// The correct rules under the hot operator's sticky stale reads.
    StaleStickyHotOperator,
    /// The hot operator's sticky stale reads, with a created fence that a
    /// node's body replaced not kept as superseded
    /// (`ReadFault::FencesNotSuperseded`, the rule before ADR 0020's
    /// amendment of 2026-11-30 (3)).
    StaleStickyFencesNotSuperseded,
    /// The hot operator's stale reads, with its created fences dated by
    /// its clock when sent, not ahead (the rule before ADR 0020's
    /// amendment of 2026-11-28): a create that lands late, over a later
    /// absence, frees the records of a process that started meanwhile.
    StaleFenceDatedNow,
    /// The server's start as before ADR 0020's amendment of 2026-11-29:
    /// a first write without an answer is tried again, but a failed
    /// condition after it goes back to the start check, which takes a
    /// fence of the process's own instance for a stopped predecessor's, so
    /// the instance can write `live` after its own end.
    StartOverOwnEnd,
    /// The correct rules, with rebalance moves and cold takes (ADR 0040,
    /// section 14).
    Moves,
    /// Moves whose owner keeps acting a moment after its release, as if
    /// the move released before it dropped the instance. This tests the
    /// move's stop-then-release order: any acquirer in that moment catches
    /// it, the move's target or not.
    MoveActsAfterRelease,
    /// Moves whose target takes a take call for a grant: the record is
    /// written whoever holds it (the take not going through the free rule).
    TakeAsGrant,
}

/// When the clocks step back in [`Variant::StaleClockStep`] (global ms).
const CLOCK_STEP_AT_MS: u64 = EPOCH_MS + 5_000;
/// By how much.
const CLOCK_STEP_MS: u64 = 2_000;

impl Variant {
    fn moves(self) -> bool {
        matches!(
            self,
            Self::Moves | Self::MoveActsAfterRelease | Self::TakeAsGrant
        )
    }

    fn waiters(self) -> bool {
        matches!(self, Self::Waiters | Self::HintAsGrant | Self::GiveUp)
    }

    fn stale(self) -> bool {
        matches!(
            self,
            Self::StaleReads
                | Self::StaleReadsTrusted
                | Self::StaleReadBackUnchecked
                | Self::StaleExhaustedJudged
                | Self::StaleUnseen
                | Self::StaleClockStep
                | Self::StaleHotOperator
                | Self::StaleFenceByDate
                | Self::StaleAbsentKeepsWindow
                | Self::StaleUnpinOntoRead
                | Self::StaleRunAcrossGap
                | Self::StalePeersHotOperator
                | Self::StalePeersDeath
                | Self::RemembersAnyEnd
                | Self::StaleFenceDatedNow
                | Self::StaleGoneDropped
                | Self::StaleUnpinAcrossGap
                | Self::StaleSticky
                | Self::StaleStickyUnpinsSuperseded
                | Self::StaleStickyHotOperator
                | Self::StaleStickyFencesNotSuperseded
        )
    }

    /// Whether stale answers naming what the process saw succeeded stick.
    fn sticky(self) -> bool {
        matches!(
            self,
            Self::StaleSticky
                | Self::StaleStickyUnpinsSuperseded
                | Self::StaleStickyHotOperator
                | Self::StaleStickyFencesNotSuperseded
        )
    }

    /// Whether the peers' reads are stale now and then too.
    fn stale_peers(self) -> bool {
        matches!(
            self,
            Self::StalePeersHotOperator
                | Self::StalePeersDeath
                | Self::RemembersAnyEnd
                | Self::RemembersForGood
        )
    }

    /// Whether the operator deletes before every fence, the full skew
    /// behind.
    fn hot_operator(self) -> bool {
        matches!(
            self,
            Self::StaleHotOperator
                | Self::StaleFenceByDate
                | Self::StaleAbsentKeepsWindow
                | Self::StaleUnpinOntoRead
                | Self::StaleRunAcrossGap
                | Self::StalePeersHotOperator
                | Self::StaleFenceDatedNow
                | Self::StaleStickyHotOperator
                | Self::StaleStickyFencesNotSuperseded
        )
    }

    /// How far ahead the operator dates a fence it creates: as long as a
    /// create may take to land after its send (the client gives up after
    /// `ATTEMPT_MS`, and the bucket applies a slow one up to 2.5 s after it
    /// arrives; `UNRESOLVED_WAIT_MS` covers both). Not at all where the
    /// variant needs a fence dated when sent: the broken one, and the
    /// window of a created fence, which only such a fence (an older
    /// command's) can fall inside.
    fn fence_ahead_ms(self) -> u64 {
        match self {
            Self::StaleFenceDatedNow | Self::StaleFenceByDate => 0,
            _ => UNRESOLVED_WAIT_MS,
        }
    }

    fn read_fault(self) -> ReadFault {
        match self {
            Self::StaleReadsTrusted => ReadFault::Off,
            Self::StaleReadBackUnchecked => ReadFault::ReadBackUnchecked,
            Self::StaleExhaustedJudged => ReadFault::ExhaustedJudged,
            Self::StaleFenceByDate => ReadFault::FenceByDate,
            Self::StaleAbsentKeepsWindow => ReadFault::AbsentKeepsWindow,
            Self::StaleUnpinOntoRead => ReadFault::UnpinOntoRead,
            Self::StaleRunAcrossGap => ReadFault::RunAcrossGap,
            Self::StaleGoneDropped => ReadFault::GoneDropped,
            Self::StaleUnpinAcrossGap => ReadFault::UnpinAcrossGap,
            Self::StaleStickyUnpinsSuperseded => ReadFault::UnpinsSuperseded,
            Self::StaleStickyFencesNotSuperseded => ReadFault::FencesNotSuperseded,
            _ => ReadFault::None,
        }
    }

    /// How far back the nodes' clocks are at global `now`.
    fn stepped_back(self, now: u64) -> u64 {
        if self == Self::StaleClockStep && now >= CLOCK_STEP_AT_MS {
            CLOCK_STEP_MS
        } else {
            0
        }
    }
}

/// The bodies of each `nodes/` object a process's record clients were
/// served, by the store's version (the last few).
type Served = Arc<Mutex<HashMap<String, std::collections::BTreeMap<u64, Vec<u8>>>>>;

/// A process's bucket client. With `served`, a read of a node lease now
/// and then returns the body this process was served before the newest
/// one it was served, with that body's version: a read that goes back
/// behind what the process has already seen, never one it was not served.
/// With `unseen`, the current body counts as served even when the stale
/// one is returned instead, so a stale answer may be older than anything
/// this process was given since (a first stale read). With `sticky`, a
/// stale answer naming what the process saw succeeded sticks for a while
/// ([`StickyPins`]).
struct StaleNodes {
    inner: EpBucket,
    served: Option<Served>,
    unseen: bool,
    sticky: Option<StickyPins>,
    /// A record client: its reads of node leases go through the
    /// newest-reads table's judgement.
    judging: bool,
    /// A record client's process clock (global time, skew).
    reader: Option<(SimEnv, i64)>,
}

/// Sticky stale reads: per `nodes/` key, the old body a replica keeps
/// serving a process, and until when (`pins`), and the last body served
/// that a body of another instance replaced, that instance then served
/// writing again (`succeeded`). A stale answer sticks only when it names
/// what the process saw succeeded: a body of another instance than the
/// newest body served, or a created fence (no instance) that a named body
/// replaced, older than that body ([`older_than`]), and that instance
/// served again with a later, current `live` body, all to the record
/// clients. The newest-reads table holds such a body behind for good (a superseded
/// instance or fence), so the correct rules hold under it. The model
/// leaves out a replica that keeps serving any other old body (one of the
/// same instance, or of a predecessor the process never saw succeeded):
/// that still unpins after the window, a limit ADR 0020's amendment of
/// 2026-11-30 (2) keeps. When a stale answer is drawn and such a body
/// was served under the key, that body sticks, for 600 ms to 3 s, up to
/// twice the unpin window (1.5 s), so the window runs out under it.
type StickyPins = Arc<Mutex<Sticky>>;

/// A body served, with its version.
type Body = (Vec<u8>, Version);

/// [`StickyPins`]' state.
#[derive(Default)]
struct Sticky {
    pins: HashMap<String, (Vec<u8>, Version, Instant)>,
    succeeded: HashMap<String, (Vec<u8>, Version)>,
    /// The last current answer a record client was served, per key.
    judged: HashMap<String, (Vec<u8>, Version)>,
    /// A body that another instance's replaced, awaiting a newer body of
    /// that instance, per key.
    awaiting: HashMap<String, (Body, Vec<u8>)>,
}

impl StaleNodes {
    async fn connect(served: Option<Served>, unseen: bool) -> Self {
        Self {
            inner: EpBucket::connect().await,
            served,
            unseen,
            sticky: None,
            judging: false,
            reader: None,
        }
    }

    fn with_sticky(mut self, sticky: Option<StickyPins>) -> Self {
        self.sticky = sticky;
        self
    }

    /// A record client of a process whose clock is `env`'s time shifted by
    /// `skew_ms`.
    fn judging(mut self, env: SimEnv, skew_ms: i64) -> Self {
        self.judging = true;
        self.reader = Some((env, skew_ms));
        self
    }
}

/// Whether `later` is a `live` body of the instance `by` names, dated after
/// it and as a current one on the reader's clock (`reader`: global time and skew), as
/// the newest-reads table asks before it holds what `by` replaced as
/// succeeded.
fn writes_again(by: &[u8], later: &[u8], reader: Option<(SimEnv, i64)>) -> bool {
    let (Some(by), Some(later), Some((env, skew))) = (
        NodeLeaseObject::decode(by),
        NodeLeaseObject::decode(later),
        reader,
    ) else {
        return false;
    };
    let cfg = config();
    let wall = env.now().saturating_add_signed(skew);
    by.instance.is_some()
        && by.instance == later.instance
        && later.state == NodeState::Live
        && later.written_at_ms > by.written_at_ms
        && later.written_at_ms <= wall + fence_window_ms(&cfg)
        && later.written_at_ms + cfg.ttl_ms() + cfg.grace_ms() >= wall
}

/// Whether a stale answer `stale` sticks while `newest` is the newest body
/// served ([`StickyPins`]).
fn sticks(stale: &[u8], newest: &[u8]) -> bool {
    let (Some(stale), Some(newest)) = (
        NodeLeaseObject::decode(stale),
        NodeLeaseObject::decode(newest),
    ) else {
        return false;
    };
    newest.instance.is_some()
        && stale.instance != newest.instance
        && (stale.instance.is_some() || created_fence(&stale))
        && older_than(&stale, &newest, fence_window_ms(&config()))
}

impl Bucket for StaleNodes {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        let got = self.inner.get(key).await?;
        if let Some(sticky) = &self.sticky
            && let Some((body, v, until)) = sticky.lock().unwrap().pins.get(key)
            && Instant::now() < *until
        {
            return Ok(Some((body.clone(), v.clone())));
        }
        let Some(served) = self.served.as_ref().filter(|_| key.starts_with(NODES)) else {
            return Ok(got);
        };
        let mut served = served.lock().unwrap();
        let bodies = served.entry(key.to_owned()).or_default();
        if self.unseen
            && let Some((body, v)) = &got
        {
            bodies.insert(v.0.parse().unwrap(), body.clone());
        }
        // Now and then the body served before the newest one served (only
        // what this process was served is recorded, never a stale answer).
        if madsim::rand::random::<u64>().is_multiple_of(3)
            && let Some((v, body)) = bodies.iter().rev().nth(1)
        {
            // Sticky: the last body served that a body of another instance
            // replaced, if it still sticks, is served from now on for a
            // while instead.
            if let Some(sticky) = &self.sticky
                && let Some((_, newest)) = bodies.iter().next_back()
            {
                let mut sticky = sticky.lock().unwrap();
                if let Some((old, version)) = sticky.succeeded.get(key).cloned()
                    && sticks(&old, newest)
                {
                    let until = Instant::now()
                        + Duration::from_millis(600 + madsim::rand::random::<u64>() % 2_400);
                    sticky
                        .pins
                        .insert(key.to_owned(), (old.clone(), version.clone(), until));
                    return Ok(Some((old, version)));
                }
            }
            return Ok(Some((body.clone(), Version(v.to_string()))));
        }
        if let Some((body, v)) = &got {
            // Only the record clients' answers, which the newest-reads
            // table judges, pick what sticks: a peers client's read may be
            // a fence's or the start check's, which the table never sees.
            if self.judging
                && let Some(sticky) = &self.sticky
            {
                let mut sticky = sticky.lock().unwrap();
                // A body that another instance's replaced, and that
                // instance then read writing again (a newer body of it), is
                // one the table holds as succeeded.
                if let Some(prev) = sticky.judged.get(key)
                    && sticks(&prev.0, body)
                {
                    let prev = prev.clone();
                    sticky.awaiting.insert(key.to_owned(), (prev, body.clone()));
                } else if let Some((old, by)) = sticky.awaiting.get(key).cloned()
                    && writes_again(&by, body, self.reader)
                {
                    sticky.awaiting.remove(key);
                    sticky.succeeded.insert(key.to_owned(), old);
                }
                sticky
                    .judged
                    .insert(key.to_owned(), (body.clone(), v.clone()));
            }
            bodies.insert(v.0.parse().unwrap(), body.clone());
            while bodies.len() > 3 {
                bodies.pop_first();
            }
        }
        Ok(got)
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.inner.create(key, body).await
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.inner.replace(key, body, expected).await
    }
}

/// One process's wait for the actor another node holds.
struct Wait {
    owner: String,
    waiter: Waiter,
    /// When it began (this node's clock), and the tries made since.
    began_ms: u64,
    tries: u64,
}

/// What the waiters of a simulation did.
#[derive(Clone, Debug, Default)]
struct Waits {
    /// Waits begun, by the verdict that admitted them.
    suspect: u64,
    stale: u64,
    stopping: u64,
    /// How they ended: holding the actor, another node holding it, the
    /// holder shown alive, the deadline.
    took: u64,
    saw_other: u64,
    left: u64,
    expired: u64,
    /// Tries made while the holder was only stale, or fenced with its
    /// date not passed: none may be.
    tried_unfree: u64,
    /// Waits that tried more often than once per retry period.
    spun: u64,
}

/// One hold, as the checks see it.
#[derive(Clone, Debug)]
struct HoldSeen {
    node: u32,
    instance: String,
    generation: u64,
    serial: u64,
}

impl Env for SimEnv {
    fn global_ms(&self) -> u64 {
        self.now()
    }

    async fn sleep_ms(&self, ms: u64) {
        sleep(Duration::from_millis(ms)).await;
    }
}

#[derive(Default)]
struct Shared {
    claims: Vec<Claim>,
    /// See [`Outcome::live_deleted`].
    live_deleted: Vec<(u64, u64)>,
    /// Starts that stopped over a fence or release of their own instance.
    own_ended: u64,
    holds: Vec<HoldSeen>,
    acquired: u64,
    clean_stops: u64,
    /// Node objects the operator read without their node's payload (a
    /// fence or a release that dropped the heartbeat's fields).
    lost_payloads: u64,
    /// Node objects the operator deleted before fencing them as absent.
    deletions: u64,
    /// Acquisitions by what the record and its holder's node object said
    /// just before (see [`takeover_reason`]).
    reasons: HashMap<&'static str, u64>,
    /// The process each madsim node runs now (node id, instance): a crash
    /// ends that process's claims.
    running: HashMap<usize, (u32, u64)>,
    /// Acquisitions by the twin's processes.
    twin_acquired: u64,
    waits: Waits,
    /// The crash scenario: when the holder was killed (global ms). From
    /// then on each surviving process asks once, and waits or not.
    killed_at: Option<u64>,
    killed_node: u32,
    /// Lease reads found behind the process's newest and read again, by
    /// process (slot, instance).
    behind: HashMap<(usize, u64), u64>,
    /// Take calls sent and not yet answered.
    takes: Vec<Take>,
    moves: Moves,
}

/// What the moves and cold takes of a simulation did.
#[derive(Clone, Debug, Default)]
struct Moves {
    /// Rebalance moves whose release landed and that sent their take.
    moved: u64,
    /// Rebalance moves whose release did not land (no take sent).
    unreleased: u64,
    /// Take calls answered by acquiring the actor.
    taken: u64,
    /// Cold takes sent, answered held, and given up (refused, lost, late):
    /// the asking process then acquires itself.
    cold: u64,
    cold_held: u64,
    cold_fallback: u64,
}

/// A take call (ADR 0017) on its way to node `to`, delivered from
/// `at_ms` (global), dropped unanswered past `until_ms`. A cold one
/// carries the cell its sender waits on.
struct Take {
    to: u32,
    at_ms: u64,
    until_ms: u64,
    answer: Option<Arc<Mutex<Option<bool>>>>,
}

/// How long a cold take's sender waits for the answer before it acquires
/// itself: it stands for the server's 10 s take timeout, scaled to this
/// simulation's 1 s ttl.
const COLD_WAIT_MS: u64 = 500;

/// Sends a take call to `to`: lost one time in ten, delivered after up
/// to 200 ms otherwise. Only the call is lost or late: an answer, once a
/// process gives it, always reaches the cell its sender waits on (a lost
/// answer looks to the sender like a late one, which the wait covers).
fn send_take(
    shared: &Mutex<Shared>,
    rng: &mut Rng,
    now: u64,
    to: u32,
    answer: Option<Arc<Mutex<Option<bool>>>>,
) {
    if rng.chance(10) {
        return;
    }
    let at_ms = now + rng.below(200);
    shared.lock().unwrap().takes.push(Take {
        to,
        at_ms,
        until_ms: at_ms + COLD_WAIT_MS,
        answer,
    });
}

/// The next take call delivered to node `i` by `now`, if any; calls past
/// their time are dropped unanswered.
fn next_take(shared: &Mutex<Shared>, i: u32, now: u64) -> Option<Take> {
    let mut s = shared.lock().unwrap();
    s.takes.retain(|t| t.until_ms > now);
    let k = s.takes.iter().position(|t| t.to == i && t.at_ms <= now)?;
    Some(s.takes.remove(k))
}

/// Another node than `i`, at random.
fn other_node(rng: &mut Rng, i: u32) -> u32 {
    let k = u32::try_from(rng.below(2)).unwrap() + 1;
    (i + k - 1) % 3 + 1
}

/// What node `i` writes after its lease lines: the heartbeat's fields,
/// which every fence and release must keep.
fn payload(i: u64) -> Vec<u8> {
    format!("n{i}\nhttp://10.0.1.{i}:8080\n").into_bytes()
}

/// What an acquisition is about to take over, read just before it.
async fn takeover_reason<B: Bucket>(bucket: &B, node: &str, instance: &str) -> &'static str {
    let Ok(Some((body, _))) = bucket.get(ACTOR).await else {
        return "absent";
    };
    let Some((n, i)) = OwnerRecord::decode(&body).and_then(|r| r.holder) else {
        return "nobody";
    };
    if n == node && i == instance {
        return "this process";
    }
    match bucket
        .get(&format!("{NODES}{n}"))
        .await
        .ok()
        .flatten()
        .and_then(|(b, _)| NodeLeaseObject::decode(&b))
    {
        Some(o) if o.state == NodeState::Fenced => "fenced",
        Some(o) if o.state == NodeState::Released => "released",
        Some(o) if o.instance.as_deref() != Some(i.as_str()) => "another instance",
        _ => "held",
    }
}

/// An acquisition with the broken variants' changes (the correct path is
/// `Owners::acquire` itself).
async fn acquire_broken<B: Bucket, C: Clock>(
    bucket: &B,
    clock: &C,
    node: &str,
    instance: &str,
    variant: Variant,
    valid: &dyn Fn() -> bool,
) -> Result<Hold, AcquireError> {
    let cfg = config();
    let mine = |generation| {
        OwnerRecord {
            holder: Some((node.to_owned(), instance.to_owned())),
            generation,
            recorded: None,
        }
        .encode()
    };
    let read = bucket
        .get(ACTOR)
        .await
        .map_err(|_| AcquireError::Unavailable)?;
    let (generation, before, written) = match read {
        None => {
            if !valid() {
                return Err(AcquireError::LeaseInvalid);
            }
            (1, None, bucket.create(ACTOR, mine(1)).await)
        }
        Some((body, version)) => {
            let record = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
            if let Some((n, i)) = &record.holder
                && !(n == node && i == instance)
            {
                let obj = bucket
                    .get(&format!("{NODES}{n}"))
                    .await
                    .map_err(|_| AcquireError::Unavailable)?
                    .and_then(|(b, _)| NodeLeaseObject::decode(&b));
                let free = match (variant, &obj) {
                    (Variant::FreeOnFenceAtOnce, Some(o)) if o.state != NodeState::Live => true,
                    (Variant::HintAsGrant | Variant::TakeAsGrant, _) => true,
                    _ => frees(i, obj.as_ref(), clock.now_ms(), &cfg),
                };
                if !free {
                    return Err(AcquireError::Held {
                        node: n.clone(),
                        instance: i.clone(),
                    });
                }
            }
            let generation = if variant == Variant::ReuseGeneration {
                record.generation.max(1)
            } else {
                record.generation + 1
            };
            if !valid() {
                return Err(AcquireError::LeaseInvalid);
            }
            let written = bucket.replace(ACTOR, mine(generation), &version).await;
            (generation, Some(record), written)
        }
    };
    written
        .map(|version| Hold {
            key: ACTOR.to_owned(),
            generation,
            version,
            previous: None,
            died_at_ms: None,
            head: Default::default(),
        })
        .map_err(|_| AcquireError::Unresolved {
            generation,
            before: before.map(Box::new),
        })
}

/// One process slot's lives: a process (its own instance) starts through
/// the start check on the shared node ([`LeaseNode`], its lease on a task
/// of its own as in the server), takes the actor when it holds nothing,
/// gives it up now and then, stops cleanly now and then, and exits when
/// its lease is lost; a supervisor starts the next process. `slot` is the
/// madsim node (a twin shares node `i`'s id).
#[allow(clippy::too_many_arguments)]
async fn run_node(
    slot: usize,
    i: u32,
    env: SimEnv,
    skew_ms: i64,
    seed: u64,
    variant: Variant,
    scenario: bool,
    shared: Arc<Mutex<Shared>>,
) {
    let cfg = config();
    let id = format!("n{i}");
    let mut rng = Rng::new(seed);
    let mut serial = 0u64;
    let breaks = Breaks {
        unconditional_fence: variant == Variant::UnconditionalFence,
        look_without_reading: variant == Variant::LookWithoutReading,
        remembers_any_end: variant == Variant::RemembersAnyEnd,
        remembers_for_good: variant == Variant::RemembersForGood,
        // `acts_for`, which has nodes of its own.
        wall_clock_alone: false,
        resolve_while_held: variant == Variant::ResolveWhileHeld,
        epoch_ignored: variant == Variant::EpochIgnored,
        pending_uncounted: false,
        wake_reuses_parked: false,
        lapse_forgets_parked: false,
        resolver_ignores_parked_generation: false,
        unknown_wake_drops_parked: false,
        resolver_ends_unchanged: false,
        resolver_never_ends: false,
        release_before_stop: false,
        act_on_cell_only: false,
        read_fault: variant.read_fault(),
        start_over_mark: false,
        start_over_own_end: variant == Variant::StartOverOwnEnd,
        follow_whatever_the_date: false,
        word_of_any_instance: false,
        wait_from_the_question: false,
        end_only_shortens: false,
    };
    loop {
        let instance = format!("{:08x}", madsim::rand::random::<u32>());
        let process = u64::from_str_radix(&instance, 16).unwrap();
        let clock = SkewedClock {
            global: move || {
                let now = env.now();
                now - variant.stepped_back(now)
            },
            skew_ms,
        };
        let setup = NodeSetup {
            id: id.clone(),
            peers: (1..=3u32)
                .filter(|&p| p != i)
                .map(|p| format!("n{p}"))
                .collect(),
            nodes_prefix: NODES.to_owned(),
            config: cfg,
            attempt_ms: ATTEMPT_MS,
            breaks,
        };
        // Stale reads, if any, only on the record clients: their reads
        // of node leases are the ones that judge a record free (the start
        // check's and the fence watch's are left as they are).
        let served = variant.stale().then(Served::default);
        let unseen = variant == Variant::StaleUnseen;
        // One replica's pins for both record clients of the process.
        let sticky = variant.sticky().then(StickyPins::default);
        let buckets = NodeBuckets {
            lease: StaleNodes::connect(None, false).await,
            task_records: StaleNodes::connect(served.clone(), unseen)
                .await
                .with_sticky(sticky.clone())
                .judging(env, skew_ms),
            // With `stale_peers`, the peers' reads too (heartbeat
            // rounds, the fence watch, the start check). With the sticky
            // variants, only the bodies that stick: a replica that keeps
            // serving one body serves it to every read of the process, so
            // no current read confirms the newest held meanwhile.
            peers: StaleNodes::connect(served.clone().filter(|_| variant.stale_peers()), false)
                .await
                .with_sticky(sticky.clone()),
            records: StaleNodes::connect(served, unseen)
                .await
                .with_sticky(sticky)
                .judging(env, skew_ms),
        };
        let Some((node, task)) = LeaseNode::try_start(
            setup,
            &instance,
            clock,
            buckets,
            payload(u64::from(i)),
            &env,
        )
        .await
        else {
            // The start found this instance's own lease ended: the process
            // exits, and its supervisor starts the next one, under a new
            // instance.
            shared.lock().unwrap().own_ended += 1;
            sleep(Duration::from_millis(200 + rng.below(800))).await;
            continue;
        };
        {
            let mut s = shared.lock().unwrap();
            s.running.insert(slot, (i, process));
        }
        madsim::task::spawn_local(task.run(env));
        let bucket = EpBucket::connect().await;
        let end = |shared: &Mutex<Shared>| {
            stop_process(&mut shared.lock().unwrap().claims, i, process, env.now());
        };
        let mut hold: Option<Held> = None;
        // With waiters: what this process knows of the others' leases, its
        // wait if it has one, and (the crash scenario) whether it asked
        // since the holder was killed.
        let mut watch = OwnerWatch::new(id.clone(), &cfg, HORIZON_MS);
        // Each other node's lease as last read (`None`: unreadable).
        let mut last_read: HashMap<String, Option<NodeLeaseObject>> = HashMap::new();
        let mut listed_ms = 0;
        let mut wait: Option<Wait> = None;
        let mut asked_since_kill = false;
        let ask_after_kill_ms = rng.below(1_500);
        loop {
            if variant.waiters() && clock.now_ms() >= listed_ms + LISTING_MS {
                // One round of reads, one per other node, as the server's:
                // a read that fails keeps that node as last read, and the
                // watch is told it was not read just now.
                let mut kept = Vec::new();
                for p in (1..=3u32).filter(|&p| p != i) {
                    let id = format!("n{p}");
                    match bucket.get(&format!("{NODES}{id}")).await {
                        Ok(Some((body, _))) => {
                            last_read.insert(id, NodeLeaseObject::decode(&body));
                        }
                        Ok(None) => {
                            last_read.remove(&id);
                        }
                        Err(_) => kept.push(id),
                    }
                }
                let seen = last_read.iter().map(|(id, o)| Seen {
                    id,
                    state: o.as_ref().map(|o| o.state),
                    instance: o.as_ref().and_then(|o| o.instance.as_deref()),
                    written_at_ms: o.as_ref().map_or(0, |o| o.written_at_ms),
                });
                listed_ms = clock.now_ms();
                watch.observe_kept(
                    seen,
                    |id| {
                        if kept.iter().any(|k| k == id) {
                            Shown::Kept
                        } else {
                            Shown::Read
                        }
                    },
                    listed_ms,
                );
            }
            if node.lost() {
                // Exit at once: no releases. The claims end now.
                end(&shared);
                break;
            }
            // The actor stays resident on its hold and acts only while the
            // hold may act; a lapse ends the hold (to the pending releases).
            let acting = hold.as_ref().is_some_and(|h| node.may_act(h));
            if hold.is_some() && !acting {
                end(&shared);
                if hold.as_ref().is_some_and(|h| !node.still_held(h)) {
                    hold = None;
                }
            }
            // A clean stop now and then: stop acting, release the hold,
            // then the node lease (`released`), and exit.
            if !scenario && rng.below(300) == 0 {
                end(&shared);
                node.clean_stop(&env).await;
                shared.lock().unwrap().clean_stops += 1;
                break;
            }
            // A take call reaching the holder is answered "held".
            if variant.moves() && acting {
                while let Some(t) = next_take(&shared, i, env.now()) {
                    if let Some(answer) = t.answer {
                        *answer.lock().unwrap() = Some(true);
                    }
                }
            }
            match hold.take() {
                // A rebalance move (ADR 0040, section 14): the owner's side
                // of ADR 0017's move, from memory. It stops acting (sockets
                // closed, instance and database dropped), releases, and
                // only once the release landed sends the target its take.
                Some(h) if variant.moves() && acting && rng.chance(10) => {
                    end(&shared);
                    let to = other_node(&mut rng, i);
                    let released = node.release(&h).await;
                    if variant == Variant::MoveActsAfterRelease {
                        let now = env.now();
                        shared.lock().unwrap().claims.push(Claim {
                            node: i,
                            instance: process,
                            generation: h.generation,
                            from_ms: now,
                            until_ms: now + 100 + rng.below(400),
                        });
                    }
                    if released {
                        shared.lock().unwrap().moves.moved += 1;
                        send_take(&shared, &mut rng, env.now(), to, None);
                    } else {
                        shared.lock().unwrap().moves.unreleased += 1;
                    }
                }
                Some(h) if !scenario && rng.chance(8) => {
                    end(&shared);
                    node.release(&h).await;
                }
                Some(h) if !acting => hold = Some(h),
                Some(h) => {
                    let until = node
                        .valid_until_ms()
                        .unwrap_or(0)
                        .saturating_add_signed(-skew_ms)
                        .saturating_add(variant.stepped_back(env.now()));
                    shared.lock().unwrap().claims.push(Claim {
                        node: i,
                        instance: process,
                        generation: h.generation,
                        from_ms: env.now(),
                        until_ms: until,
                    });
                    hold = Some(h);
                }
                None => {
                    // Without waiters a process asks whenever it holds
                    // nothing. With them, a waiter asks when its `Waiter`
                    // says so, and a process without one now and then (a
                    // request arriving); in the crash scenario, once the
                    // holder was killed, once only.
                    let now = clock.now_ms();
                    let mut tried_as = None;
                    // A take call delivered here: acquire as asked.
                    let take = if variant.moves() {
                        next_take(&shared, i, env.now())
                    } else {
                        None
                    };
                    let ask = if take.is_some() || !variant.waiters() {
                        true
                    } else if let Some(w) = &mut wait {
                        let verdict = watch.verdict(&w.owner, now, Some(w.waiter.held_since_ms()));
                        let step = w.waiter.step(verdict, now);
                        let mut s = shared.lock().unwrap();
                        match step {
                            Step::Try => {
                                w.tries += 1;
                                if matches!(
                                    verdict,
                                    Verdict::Stale { .. }
                                        | Verdict::Forward
                                        | Verdict::Stopping {
                                            released: false,
                                            ..
                                        }
                                ) {
                                    s.waits.tried_unfree += 1;
                                }
                                tried_as = Some(verdict);
                            }
                            Step::Leave => s.waits.left += 1,
                            Step::Expire => s.waits.expired += 1,
                            Step::Wait { .. } => {}
                        }
                        if matches!(step, Step::Leave | Step::Expire) {
                            if w.tries > 1 + (now - w.began_ms) / RETRY_MS {
                                s.waits.spun += 1;
                            }
                            drop(s);
                            wait = None;
                        }
                        step == Step::Try
                    } else {
                        let killed = shared.lock().unwrap().killed_at;
                        match killed {
                            Some(_) if asked_since_kill => false,
                            Some(at) if env.now() >= at + ask_after_kill_ms => {
                                asked_since_kill = true;
                                true
                            }
                            Some(_) => false,
                            None => rng.chance(30),
                        }
                    };
                    // A cold socket (ADR 0040, section 14): ask another
                    // node to take the actor first; acquire here only if
                    // that take was refused, lost or not answered in time.
                    let mut asked_home = false;
                    if ask && take.is_none() && variant.moves() && rng.chance(25) {
                        let cell = Arc::new(Mutex::new(None));
                        let home = other_node(&mut rng, i);
                        shared.lock().unwrap().moves.cold += 1;
                        send_take(&shared, &mut rng, env.now(), home, Some(Arc::clone(&cell)));
                        let until = env.now() + COLD_WAIT_MS;
                        while env.now() < until && cell.lock().unwrap().is_none() {
                            sleep(Duration::from_millis(20)).await;
                        }
                        let held = *cell.lock().unwrap() == Some(true);
                        let mut s = shared.lock().unwrap();
                        if held {
                            s.moves.cold_held += 1;
                        } else {
                            s.moves.cold_fallback += 1;
                        }
                        asked_home = held;
                    }
                    if ask && !asked_home {
                        let reason = takeover_reason(&bucket, &id, &instance).await;
                        let broken = match variant {
                            Variant::ReuseGeneration | Variant::FreeOnFenceAtOnce => true,
                            Variant::HintAsGrant => tried_as == Some(Verdict::Free),
                            Variant::TakeAsGrant => take.is_some(),
                            _ => false,
                        };
                        let got = if broken {
                            let b = &bucket;
                            let (id, instance) = (&id, &instance);
                            node.acquire_via(ACTOR, async |valid: &dyn Fn() -> bool| {
                                acquire_broken(b, &clock, id, instance, variant, valid).await
                            })
                            .await
                        } else {
                            node.acquire(ACTOR, 1).await
                        };
                        shared
                            .lock()
                            .unwrap()
                            .behind
                            .insert((slot, process), node.behind_reads());
                        if variant.waiters() {
                            let now = clock.now_ms();
                            let mut s = shared.lock().unwrap();
                            let mut ended = false;
                            match (&got, &mut wait) {
                                (Ok(_), Some(_)) => {
                                    s.waits.took += 1;
                                    ended = true;
                                }
                                (Err(AcquireError::Held { node: owner, .. }), Some(w)) => {
                                    if &w.owner == owner {
                                        w.waiter.refused(now);
                                    } else {
                                        s.waits.saw_other += 1;
                                        ended = true;
                                    }
                                }
                                // The bucket did not answer: asked again later.
                                (Err(_), Some(w)) => w.waiter.refused(now),
                                (Err(AcquireError::Held { node: owner, .. }), None)
                                    if variant != Variant::GiveUp =>
                                {
                                    // As a connection to the holder that
                                    // failed: always once it was killed; now
                                    // and then under the random faults, where
                                    // it may be alive (in the crash scenario
                                    // nothing fails before the kill).
                                    if s.killed_at.is_some() || (!scenario && rng.chance(50)) {
                                        watch.connect_failed(owner, now);
                                    }
                                    let verdict = watch.verdict(owner, now, None);
                                    let jitter = u64::from(i) * 67;
                                    if let Some(waiter) =
                                        Waiter::admit(verdict, now, now + WAIT_MS, RETRY_MS, jitter)
                                    {
                                        match verdict {
                                            Verdict::Suspect => s.waits.suspect += 1,
                                            Verdict::Stale { .. } => s.waits.stale += 1,
                                            _ => s.waits.stopping += 1,
                                        }
                                        wait = Some(Wait {
                                            owner: owner.clone(),
                                            waiter,
                                            began_ms: now,
                                            tries: 0,
                                        });
                                    }
                                }
                                _ => {}
                            }
                            if ended
                                && let Some(w) = wait.take()
                                && w.tries > 1 + (now - w.began_ms) / RETRY_MS
                            {
                                s.waits.spun += 1;
                            }
                        }
                        if let Some(t) = take {
                            let held = got.as_ref().is_ok_and(|h| node.may_act(h));
                            if held {
                                shared.lock().unwrap().moves.taken += 1;
                            }
                            if let Some(answer) = t.answer {
                                *answer.lock().unwrap() = Some(held);
                            }
                        }
                        if let Ok(h) = got
                            && node.may_act(&h)
                        {
                            // The node acts as owner from now on.
                            let until = node
                                .valid_until_ms()
                                .unwrap_or(0)
                                .saturating_add_signed(-skew_ms)
                                .saturating_add(variant.stepped_back(env.now()));
                            serial += 1;
                            let mut s = shared.lock().unwrap();
                            s.acquired += 1;
                            if slot == TWIN {
                                s.twin_acquired += 1;
                            }
                            *s.reasons.entry(reason).or_default() += 1;
                            s.holds.push(HoldSeen {
                                node: i,
                                instance: instance.clone(),
                                generation: h.generation,
                                serial,
                            });
                            s.claims.push(Claim {
                                node: i,
                                instance: process,
                                generation: h.generation,
                                from_ms: env.now(),
                                until_ms: until,
                            });
                            drop(s);
                            hold = Some(h);
                        }
                    }
                }
            }
            sleep(Duration::from_millis(50 + rng.below(50))).await;
        }
        sleep(Duration::from_millis(200 + rng.below(800))).await;
    }
}

struct Outcome {
    /// The instances (as claims name them) whose live lease the operator deleted, and when.
    live_deleted: Vec<(u64, u64)>,
    /// Writes of `live X` the bucket applied after a `fenced X` or
    /// `released X` under the same key ([`bucket::take_revived`]).
    revived: bucket::Revived,
    /// Starts that stopped over a fence or release of their own instance.
    own_ended: u64,
    twin_acquired: u64,
    claims: Vec<Claim>,
    holds: Vec<HoldSeen>,
    fences: u64,
    acquired: u64,
    clean_stops: u64,
    lost_payloads: u64,
    deletions: u64,
    reasons: HashMap<&'static str, u64>,
    waits: Waits,
    /// The crash scenario: when the holder was killed, and which node it
    /// was.
    killed: Option<(u64, u32)>,
    /// Lease reads found behind and read again, over every process.
    behind: u64,
    moves: Moves,
    /// The unpins of every process's table of newest lease reads.
    unpins: Vec<ReadEvent>,
}

fn simulate(seed: u64, variant: Variant, duration: Duration) -> Outcome {
    simulate_with(seed, variant, duration, false)
}

/// `scenario`: no random fault, no twin, no operator, no slow bucket and
/// no hold given up; halfway, the node holding the actor is killed for
/// good, and each survivor asks for the actor once.
fn simulate_with(seed: u64, variant: Variant, duration: Duration, scenario: bool) -> Outcome {
    simulate_sparing(seed, variant, duration, scenario, false)
}

/// `spared`: the same run, but a DELETE of the operator that meets a live lease leaves it.
fn simulate_sparing(
    seed: u64,
    variant: Variant,
    duration: Duration,
    scenario: bool,
    spared: bool,
) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let shared = Arc::new(Mutex::new(Shared::default()));
    let out = Arc::clone(&shared);
    rt.block_on(async move {
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0x0DE1_EA5E);
        let bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = Store::default();
                let slow_one_in = if scenario { 0 } else { 25 };
                move || {
                    bucket_node_with(
                        Arc::clone(&store),
                        bucket::Faults {
                            slow_one_in,
                            late_reply_one_in: 0,
                        },
                    )
                }
            })
            .build();
        let max_skew = config().max_skew_ms();
        let mut nodes = Vec::new();
        take_fences();
        take_unpins();
        bucket::take_revived();
        bucket::spare_live_leases(spared);
        // Slots 0 to 2 run n1 to n3; slot 3 runs n1's twin.
        for slot in 0..=TWIN {
            // No twin with the hot operator: it deletes a lease so often
            // that a twin's whole run can fall between the two reads of the
            // other's start check, which (unlike the server's, which polls)
            // cannot see it there.
            if (scenario || variant.hot_operator()) && slot == TWIN {
                continue;
            }
            let i = if slot == TWIN {
                1
            } else {
                u32::try_from(slot).unwrap() + 1
            };
            let skew_ms = i64::try_from(rng.below(max_skew * 2 + 1)).unwrap()
                - i64::try_from(max_skew).unwrap();
            let shared = Arc::clone(&shared);
            let node_seed = seed ^ (u64::try_from(slot).unwrap() + 1) << 40;
            let node = handle
                .create_node()
                .name(format!("slot{slot}"))
                .ip(format!("10.0.1.{}", slot + 1).parse().unwrap())
                .init(move || {
                    run_node(
                        slot,
                        i,
                        env,
                        skew_ms,
                        node_seed,
                        variant,
                        scenario,
                        Arc::clone(&shared),
                    )
                })
                .build();
            nodes.push(node.id());
        }
        // An operator fences a node now and then, live or not, as
        // `wasmkeep cluster fence` does (`operator_fence`): only the time
        // bound keeps that safe. Now and then it first deletes the node's
        // object (a mistake, or a machine gone): the fence is then created at
        // the operator's clock, skewed within the bound like a node's.
        let shared_op = Arc::clone(&shared);
        // Its own stream: the nodes' fault schedule stays as without it.
        let op_skew = i64::try_from(Rng::new(seed ^ 0x05CE_E0FF).below(max_skew * 2 + 1)).unwrap()
            - i64::try_from(max_skew).unwrap();
        let op_skew = if variant.hot_operator() {
            -i64::try_from(max_skew).unwrap()
        } else {
            op_skew
        };
        let _operator = handle
            .create_node()
            .name("operator")
            .ip("10.0.2.1".parse().unwrap())
            .init(move || {
                let shared_op = Arc::clone(&shared_op);
                async move {
                    let bucket = EpBucket::connect().await;
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: op_skew,
                    };
                    let mut rng = Rng::new(seed ^ 0x0FE7_CE00);
                    // The scenario case has no operator.
                    if scenario {
                        return;
                    }
                    loop {
                        // The hot operator fences four times as often.
                        let pause = 2_000 + rng.below(6_000);
                        let pause = if variant.hot_operator() {
                            pause / 4
                        } else {
                            pause
                        };
                        sleep(Duration::from_millis(pause)).await;
                        let n = 1 + rng.below(3);
                        let key = format!("{NODES}n{n}");
                        let read = bucket.get(&key).await;
                        // With sticky reads, the operator never deletes a
                        // fence it created before that fence's date plus
                        // twice the skew: that is ADR 0020's deleted-fence
                        // limit (amendment of 2026-11-28), out of supported
                        // operation and kept open, which the plain hot
                        // operator's gate covers at its own length. Over
                        // the sticky runs (twice as long) it gave two owners
                        // on seed 14951 with no sticky body involved.
                        let fence_before_its_date = variant.sticky()
                            && read
                                .as_ref()
                                .ok()
                                .and_then(|r| r.as_ref())
                                .and_then(|(body, _)| NodeLeaseObject::decode(body))
                                .is_some_and(|o| {
                                    created_fence(&o)
                                        && clock.now_ms()
                                            < o.written_at_ms + fence_window_ms(&config())
                                });
                        if let Ok(Some((body, _))) = read
                            && let Some(o) = NodeLeaseObject::decode(&body)
                            // A fence the operator created names no
                            // instance and has no payload, by design.
                            && o.instance.is_some()
                            // The broken fence drops it by design.
                            && tail(&body) != payload(n)
                            && variant != Variant::UnconditionalFence
                        {
                            shared_op.lock().unwrap().lost_payloads += 1;
                        }
                        if (rng.below(4) == 0 || variant.hot_operator()) && !fence_before_its_date {
                            let _ = bucket.delete(&key).await;
                            shared_op.lock().unwrap().deletions += 1;
                        }
                        // Dated ahead (`Variant::fence_ahead_ms`). The
                        // client's own timeout bounds the call, so it is not
                        // given up here.
                        let ahead = variant.fence_ahead_ms();
                        let _ = operator_fence(
                            &bucket,
                            &clock,
                            &key,
                            wasmkeep_cluster::node_lease::FenceCreate::by_client(ahead),
                        )
                        .await;
                    }
                }
            })
            .build();
        let net = NetSim::current();
        let mut held: Vec<(usize, u64)> = Vec::new();
        let mut crashed: Vec<(usize, u64)> = Vec::new();
        let steps = u64::try_from(duration.as_millis()).unwrap() / 50;
        for step in 1..=steps {
            sleep(Duration::from_millis(50)).await;
            let at = step * 50;
            if scenario {
                // Halfway: the holder dies, and stays dead.
                let mut s = shared.lock().unwrap();
                let now = env.now();
                let holder = s
                    .claims
                    .iter()
                    .rev()
                    .find(|c| c.from_ms <= now && now < c.until_ms)
                    .map(|c| (c.node, c.instance));
                if step >= steps / 2
                    && s.killed_at.is_none()
                    && let Some((node, process)) = holder
                {
                    stop_process(&mut s.claims, node, process, now);
                    s.killed_at = Some(now);
                    s.killed_node = node;
                    drop(s);
                    handle.kill(nodes[usize::try_from(node).unwrap() - 1]);
                }
                continue;
            }
            let n = usize::try_from(rng.below(4)).unwrap();
            // Over four slots at the three-slot schedule's rate per process
            // (one in 40 steps a clog, one in 120 a crash, for each).
            match rng.below(30) {
                0..=2 if n < nodes.len() => {
                    net.clog_link(nodes[n], bucket.id());
                    net.clog_link(bucket.id(), nodes[n]);
                    held.push((n, at + 300 + rng.below(3_000)));
                }
                3 if n < nodes.len() && !crashed.iter().any(|(c, _)| *c == n) => {
                    // A crash drops its process's claims at once.
                    let mut s = shared.lock().unwrap();
                    if let Some(&(node, process)) = s.running.get(&n) {
                        stop_process(&mut s.claims, node, process, env.now());
                    }
                    drop(s);
                    handle.kill(nodes[n]);
                    crashed.push((n, at + 500 + rng.below(2_000)));
                }
                _ => {}
            }
            held.retain(|(h, t)| {
                if *t <= at {
                    net.unclog_link(nodes[*h], bucket.id());
                    net.unclog_link(bucket.id(), nodes[*h]);
                    false
                } else {
                    true
                }
            });
            crashed.retain(|(c, t)| {
                if *t <= at {
                    handle.restart(nodes[*c]);
                    false
                } else {
                    true
                }
            });
        }
        let deleted = bucket::live_leases_deleted().into_iter();
        let deleted = deleted.filter_map(|(instance, at)| {
            Some((u64::from_str_radix(&instance, 16).ok()?, env.at(at)))
        });
        shared.lock().unwrap().live_deleted = deleted.collect();
    });
    let fences = take_fences();
    let unpins = take_unpins();
    let revived = bucket::take_revived();
    // In every variant but the one that breaks it: no instance is written
    // `live` after its own fence or release while that end stays, through
    // other writes or not (ADR 0020, amendment of 2026-11-29). After a
    // delete of the key is the documented limit: the operator here deletes
    // leases out of band.
    assert!(
        variant == Variant::StartOverOwnEnd || revived.over_end.is_empty(),
        "seed {seed} ({variant:?}): an instance written live after its own end: {:?}",
        revived.over_end
    );
    let s = out.lock().unwrap();
    Outcome {
        live_deleted: s.live_deleted.clone(),
        own_ended: s.own_ended,
        revived,
        claims: s.claims.clone(),
        holds: s.holds.clone(),
        fences,
        twin_acquired: s.twin_acquired,
        acquired: s.acquired,
        clean_stops: s.clean_stops,
        lost_payloads: s.lost_payloads,
        deletions: s.deletions,
        reasons: s.reasons.clone(),
        waits: s.waits.clone(),
        killed: s.killed_at.map(|at| (at, s.killed_node)),
        behind: s.behind.values().sum(),
        moves: s.moves.clone(),
        unpins,
    }
}

/// Two holds (different nodes, or different serials) with one generation.
fn shared_generation(holds: &[HoldSeen]) -> Option<(HoldSeen, HoldSeen)> {
    let mut by: HashMap<u64, &HoldSeen> = HashMap::new();
    for h in holds {
        if let Some(prev) = by.insert(h.generation, h)
            && (prev.node != h.node || prev.instance != h.instance || prev.serial != h.serial)
        {
            return Some((prev.clone(), h.clone()));
        }
    }
    None
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

/// `WASMKEEP_SIM_SEED`: one seed to run alone, as other simulations take it.
fn only_seed() -> Option<u64> {
    std::env::var("WASMKEEP_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
}

#[test]
fn one_owner_and_one_generation_per_hold() {
    let (mut acquired, mut fences, mut clean_stops, mut deletions) = (0, 0, 0, 0);
    let (mut twin, mut own_ended, mut looks) = (0, 0, 0);
    let mut reasons: HashMap<&'static str, u64> = HashMap::new();
    for seed in 0..seeds() {
        let o = simulate(seed, Variant::Correct, Duration::from_secs(30));
        if let Some(d) = double_ownership(&o.claims) {
            panic!("seed {seed}: two owners: {d:?}");
        }
        if let Some(pair) = shared_generation(&o.holds) {
            panic!("seed {seed}: one generation, two holds: {pair:?}");
        }
        assert_eq!(
            o.lost_payloads, 0,
            "seed {seed}: a node object lost its payload"
        );
        acquired += o.acquired;
        twin += o.twin_acquired;
        own_ended += o.own_ended;
        fences += o.fences;
        looks += wasmkeep_sim::node::take_looks();
        clean_stops += o.clean_stops;
        deletions += o.deletions;
        for (r, n) in o.reasons {
            *reasons.entry(r).or_default() += n;
        }
    }
    // The runs exercise what they claim to: holds change hands each way the
    // free rule allows, nodes fence, and nodes stop cleanly.
    eprintln!(
        "{} seeds: {acquired} acquisitions {reasons:?} ({twin} by n1's twin), \
         {fences} fences by nodes, {looks} of them between two rounds, {clean_stops} clean stops, \
         {deletions} objects deleted then fenced, \
         {own_ended} starts stopped over their own fence or release",
        seeds()
    );
    let floor = (seeds() / 20).max(1);
    assert!(acquired > seeds() * 5, "{acquired} acquisitions");
    for r in ["nobody", "fenced", "another instance"] {
        let n = reasons.get(r).copied().unwrap_or(0);
        assert!(n >= floor, "{n} acquisitions after {r:?}, want {floor}");
    }
    assert!(fences >= floor, "{fences} fences, want {floor}");
    assert!(looks >= floor, "{looks} between two rounds, want {floor}");
    assert!(
        clean_stops >= floor,
        "{clean_stops} clean stops, want {floor}"
    );
    assert!(deletions >= floor, "{deletions} deletions, want {floor}");
    assert!(
        twin >= floor,
        "{twin} acquisitions by the twin, want {floor}"
    );
}

/// Each broken variant is caught on some seed: the checks have teeth.
#[test]
fn each_broken_variant_is_caught() {
    for variant in [
        Variant::UnconditionalFence,
        Variant::LookWithoutReading,
        Variant::ReuseGeneration,
        Variant::FreeOnFenceAtOnce,
        Variant::ResolveWhileHeld,
        Variant::HintAsGrant,
        Variant::StaleReadsTrusted,
        Variant::StaleExhaustedJudged,
    ] {
        // At least 200 seeds: the rarest variant shows within that, so a
        // quick run with fewer seeds still finds it.
        let caught = (0..seeds().max(200)).find_map(|seed| {
            let o = simulate(seed, variant, Duration::from_secs(30));
            if double_ownership(&o.claims).is_some() {
                Some((seed, "two owners"))
            } else if shared_generation(&o.holds).is_some() {
                Some((seed, "one generation, two holds"))
            } else {
                None
            }
        });
        eprintln!("{variant:?}: caught by {caught:?}");
        assert!(
            caught.is_some(),
            "{variant:?} was never caught in {} seeds",
            seeds()
        );
    }
}

/// n1 dies, is fenced, comes back and dies for good soon after, so that its peers may still
/// be served its first end; and its last write lands again after its lease was fenced and
/// removed. Whether that lease is ended each time within two minutes. `None`: it was not
/// live when it died.
fn dies_for_good(seed: u64, variant: Variant) -> Option<bool> {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0xDEAD);
        let (store, shared) = (Store::default(), Arc::new(Mutex::new(Shared::default())));
        let kept = Arc::clone(&store);
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(move || bucket_node_with(Arc::clone(&store), bucket::Faults::default()))
            .build();
        let nodes: Vec<_> = (0..3usize)
            .map(|slot| {
                let i = u32::try_from(slot).unwrap() + 1;
                let shared = Arc::clone(&shared);
                let seed = seed ^ u64::from(i) << 40;
                let node =
                    handle
                        .create_node()
                        .name(format!("slot{slot}"))
                        .ip(format!("10.0.1.{i}").parse().unwrap());
                let run =
                    move || run_node(slot, i, env, 0, seed, variant, true, Arc::clone(&shared));
                node.init(run).build().id()
            })
            .collect();
        let lease = || {
            let kept = kept.lock().unwrap();
            let body = kept.get(&format!("{NODES}n1"))?;
            NodeLeaseObject::decode(&body.0)
        };
        // Every old body read begins the watch again, and one read in three is old: a
        // quarter of the windows ends in a fence at best. Not one in two minutes is no bad
        // luck.
        let until = async |done: &dyn Fn(&NodeLeaseObject) -> bool| {
            for _ in 0..12_000 {
                if lease().is_some_and(|l| done(&l)) {
                    return true;
                }
                sleep(Duration::from_millis(10)).await;
            }
            false
        };
        sleep(Duration::from_millis(3_000 + rng.below(500))).await;
        handle.kill(nodes[0]);
        if !until(&|l| l.state == NodeState::Fenced).await {
            return Some(false);
        }
        let first = lease().unwrap().instance;
        sleep(Duration::from_millis(rng.below(400))).await;
        handle.restart(nodes[0]);
        if !until(&|l| l.state == NodeState::Live && l.instance != first).await {
            return None;
        }
        sleep(Duration::from_millis(rng.below(500))).await;
        handle.kill(nodes[0]);
        let last = lease().filter(|l| l.state == NodeState::Live)?;
        let key = format!("{NODES}n1");
        let (body, version) = kept.lock().unwrap().get(&key).cloned()?;
        let ended = |l: &NodeLeaseObject| l.instance != last.instance || l.state != NodeState::Live;
        // Then an operator has the ended lease removed, and that write lands once more, over
        // the absence: often enough that both peers fenced it themselves.
        for again in 1..=4 {
            if !until(&ended).await {
                return Some(false);
            }
            kept.lock().unwrap().remove(&key);
            sleep(Duration::from_millis(rng.below(300))).await;
            let late = (body.clone(), version + again * 1_000_000);
            kept.lock().unwrap().insert(key.clone(), late);
        }
        Some(until(&ended).await)
    })
}

/// Whatever old bodies its peers are served, a node that died is fenced in the end, and its
/// actors are free. No check of safety sees one that never is.
#[test]
fn a_node_that_died_is_fenced_whatever_its_peers_were_served() {
    let mut deaths = 0;
    for seed in 0..seeds() {
        let ended = dies_for_good(seed, Variant::StalePeersDeath);
        assert_ne!(ended, Some(false), "seed {seed}: never fenced");
        deaths += u64::from(ended.is_some());
    }
    assert!(deaths > seeds() / 2, "{deaths} deaths");
    let caught = (0..seeds().max(400))
        .find(|&seed| dies_for_good(seed, Variant::RemembersAnyEnd) == Some(false));
    eprintln!("{deaths} deaths, all fenced; remembering any end: caught by seed {caught:?}");
    assert!(caught.is_some(), "remembering any end was never caught");
    let caught = (0..seeds().max(100))
        .find(|&seed| dies_for_good(seed, Variant::RemembersForGood) == Some(false));
    eprintln!("remembering its own fence for good: caught by seed {caught:?}");
    assert!(caught.is_some(), "remembering for good was never caught");
}

/// A node's clocks: the wall one with its skew, set back by `back`; the steady one.
#[derive(Clone, Copy)]
struct SetClock {
    env: SimEnv,
    skew_ms: i64,
    back_ms: &'static std::sync::atomic::AtomicU64,
}

impl Clock for SetClock {
    fn now_ms(&self) -> u64 {
        let back = self.back_ms.load(std::sync::atomic::Ordering::SeqCst);
        (self.env.now() - back).saturating_add_signed(self.skew_ms)
    }

    fn steady_ms(&self) -> u64 {
        self.env.now() + wasmkeep_sim::driver::machine_start_ms()
    }
}

/// n1 holds the actor and loses the bucket; then somebody sets its clock back, or nobody
/// does. n2 takes the actor. When n1 could act last, and when n2 could first.
fn acts_for(seed: u64, wall_clock_alone: bool) -> (u64, u64) {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0xC10C);
        let store = Store::default();
        let bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(move || bucket_node_with(Arc::clone(&store), bucket::Faults::default()))
            .build();
        let back_ms: &'static std::sync::atomic::AtomicU64 = Box::leak(Box::default());
        // When n1 acquired, when it acted last, and when n2 acquired.
        let seen = Arc::new(Mutex::new((None, 0, None)));
        let max_skew = config().max_skew_ms();
        let mut nodes = Vec::new();
        for i in 1..=2u64 {
            let seen = Arc::clone(&seen);
            let skew_ms = i64::try_from(rng.below(max_skew * 2 + 1)).unwrap()
                - i64::try_from(max_skew).unwrap();
            let clock = SetClock {
                env,
                skew_ms,
                back_ms: if i == 1 {
                    back_ms
                } else {
                    Box::leak(Box::default())
                },
            };
            let run = move || {
                let seen = Arc::clone(&seen);
                async move {
                    let setup = NodeSetup {
                        id: format!("n{i}"),
                        peers: vec![format!("n{}", 3 - i)],
                        nodes_prefix: NODES.to_owned(),
                        config: config(),
                        attempt_ms: ATTEMPT_MS,
                        breaks: Breaks {
                            wall_clock_alone,
                            ..Breaks::default()
                        },
                    };
                    let buckets = NodeBuckets {
                        lease: EpBucket::connect().await,
                        task_records: EpBucket::connect().await,
                        peers: EpBucket::connect().await,
                        records: EpBucket::connect().await,
                    };
                    let instance = format!("{i:08x}");
                    let started =
                        LeaseNode::try_start(setup, &instance, clock, buckets, payload(i), &env);
                    let (node, task) = started.await.unwrap();
                    madsim::task::spawn_local(task.run(env));
                    if i == 2 {
                        // Once n1 has it.
                        while seen.lock().unwrap().0.is_none() {
                            sleep(Duration::from_millis(5)).await;
                        }
                    }
                    let hold = loop {
                        if let Ok(hold) = node.acquire(ACTOR, 1).await {
                            break hold;
                        }
                        sleep(Duration::from_millis(5)).await;
                    };
                    if i == 2 {
                        seen.lock().unwrap().2 = Some(env.now());
                        return;
                    }
                    seen.lock().unwrap().0 = Some(env.now());
                    loop {
                        if node.may_act(&hold) {
                            seen.lock().unwrap().1 = env.now();
                        }
                        sleep(Duration::from_millis(2)).await;
                    }
                }
            };
            let node = handle.create_node().name(format!("slot{i}"));
            let node = node.ip(format!("10.0.1.{i}").parse().unwrap());
            nodes.push(node.init(run).build());
        }
        while seen.lock().unwrap().0.is_none() {
            sleep(Duration::from_millis(5)).await;
        }
        sleep(Duration::from_millis(500 + rng.below(1_000))).await;
        let net = NetSim::current();
        net.clog_link(nodes[0].id(), bucket.id());
        net.clog_link(bucket.id(), nodes[0].id());
        sleep(Duration::from_millis(rng.below(800))).await;
        if rng.chance(80) {
            let back = 1 + rng.below(5_000);
            back_ms.store(back, std::sync::atomic::Ordering::SeqCst);
        }
        sleep(Duration::from_secs(10)).await;
        let (_, last, taken) = *seen.lock().unwrap();
        (last, taken.expect("n2 never took it"))
    })
}

/// A clock that somebody sets back while its node has lost the bucket gives that node no
/// more time: the lease ends by the clock that nobody sets.
#[test]
fn a_clock_set_back_gives_no_second_owner() {
    for seed in 0..seeds() {
        let (last, taken) = acts_for(seed, false);
        assert!(
            last < taken,
            "seed {seed}: acted at {last}, taken at {taken}"
        );
    }
    let caught = (0..seeds()).find(|&seed| {
        let (last, taken) = acts_for(seed, true);
        last >= taken
    });
    eprintln!("the wall clock alone: two owners at seed {caught:?}");
    assert!(caught.is_some(), "the wall clock alone was never caught");
}

/// What the clocks of two nodes do in [`off_clocks`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Comparing {
    /// As the server: each measures itself against the bucket, says it, and compares.
    Both,
    /// Nobody compares.
    None,
    /// They compare, but a node that is behind acts for as long as its lease says.
    NotSooner,
}

/// Two nodes and a bucket with clocks of their own, seconds off. n1 holds the actor and loses
/// the bucket; n2 takes it, if it may. When n1 could act last, when n2 could first if it did,
/// and how far the two clocks lay apart.
fn off_clocks(seed: u64, comparing: Comparing) -> Option<(u64, Option<u64>, i64)> {
    use wasmkeep_cluster::clock_check::{Compared, Measured, Word, others};
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0xC20C);
        let store = Store::default();
        let bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(move || bucket_node_with(Arc::clone(&store), bucket::Faults::default()))
            .build();
        let mut off = |most: u64| {
            i64::try_from(rng.below(2 * most + 1)).unwrap() - i64::try_from(most).unwrap()
        };
        // Any clock may be the wrong one, the bucket's too. Dates are 50 ms long here, as
        // the lease is a tenth of a real one.
        let bucket_off = off(3_000);
        let skews = [off(1_500), off(1_500)];
        // Heartbeats as they are in the bucket: by process, its word and its date.
        type Words = Arc<Mutex<std::collections::BTreeMap<String, (Option<i64>, u64)>>>;
        let words = Words::default();
        let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = Arc::new(Mutex::new((None, 0, None)));
        let back_ms: &'static std::sync::atomic::AtomicU64 = Box::leak(Box::default());
        let mut nodes = Vec::new();
        for (i, skew_ms) in (1..=2u64).zip(skews) {
            let (seen, words, cut) = (Arc::clone(&seen), Arc::clone(&words), Arc::clone(&cut));
            let run = move || {
                let (seen, words, cut) = (Arc::clone(&seen), Arc::clone(&words), Arc::clone(&cut));
                async move {
                    let clock = SetClock {
                        env,
                        skew_ms,
                        back_ms: if i == 1 {
                            back_ms
                        } else {
                            Box::leak(Box::default())
                        },
                    };
                    let setup = NodeSetup {
                        id: format!("n{i}"),
                        peers: vec![format!("n{}", 3 - i)],
                        nodes_prefix: NODES.to_owned(),
                        config: config(),
                        attempt_ms: ATTEMPT_MS,
                        breaks: Breaks::default(),
                    };
                    let buckets = NodeBuckets {
                        lease: EpBucket::connect().await,
                        task_records: EpBucket::connect().await,
                        peers: EpBucket::connect().await,
                        records: EpBucket::connect().await,
                    };
                    let instance = format!("{i:08x}");
                    let started =
                        LeaseNode::try_start(setup, &instance, clock, buckets, payload(i), &env);
                    let (node, task) = started.await.unwrap();
                    madsim::task::spawn_local(task.run(env));
                    let compared = Arc::new(Compared::new(config()));
                    if comparing == Comparing::Both {
                        node.compare_by(Arc::clone(&compared));
                    }
                    let of_heartbeats = Arc::clone(&compared);
                    madsim::task::spawn_local(async move {
                        let mut steps = Rng::new(seed ^ i);
                        let (id, mut measured) = (format!("n{i}"), Measured::default());
                        loop {
                            let connected =
                                i == 2 || !cut.load(std::sync::atomic::Ordering::SeqCst);
                            if connected {
                                let sent = clock.steady_ms();
                                sleep(Duration::from_millis(steps.below(20))).await;
                                let date = env.now().saturating_add_signed(bucket_off) / 50 * 50;
                                sleep(Duration::from_millis(steps.below(20))).await;
                                measured.answered(sent, clock.steady_ms(), date, 50);
                            }
                            let (now, mine) = (clock.now(), measured.offset_ms(clock.now()));
                            {
                                let mut words = words.lock().unwrap();
                                if connected {
                                    words.insert(id.clone(), (mine, now.wall_ms));
                                }
                                let read = words.iter().filter(|_| connected);
                                let read = read.map(|(process, (offset_ms, written_at_ms))| Word {
                                    process,
                                    offset_ms: *offset_ms,
                                    written_at_ms: *written_at_ms,
                                });
                                let said = mine.map(|m| others((&id, now.wall_ms, m), read, 3_000));
                                of_heartbeats.compare(mine, &said.unwrap_or_default(), now);
                            }
                            sleep(Duration::from_millis(100)).await;
                        }
                    });
                    if i == 2 {
                        while seen.lock().unwrap().0.is_none() {
                            sleep(Duration::from_millis(5)).await;
                        }
                    }
                    let hold = loop {
                        // Not before it could compare, as a start does.
                        if (i == 2 || compared.off_ms(clock.now()).is_some())
                            && (comparing == Comparing::None || !compared.beyond(clock.now()))
                            && let Ok(hold) = node.acquire(ACTOR, 1).await
                        {
                            break hold;
                        }
                        sleep(Duration::from_millis(5)).await;
                    };
                    if i == 2 {
                        seen.lock().unwrap().2 = Some(env.now());
                        return;
                    }
                    seen.lock().unwrap().0 = Some(env.now());
                    loop {
                        if node.may_act(&hold) {
                            seen.lock().unwrap().1 = env.now();
                        }
                        sleep(Duration::from_millis(2)).await;
                    }
                }
            };
            let node = handle.create_node().name(format!("slot{i}"));
            let node = node.ip(format!("10.0.1.{i}").parse().unwrap());
            nodes.push(node.init(run).build());
        }
        for _ in 0..1_000 {
            if seen.lock().unwrap().0.is_some() {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
        // n1's clock is the wrong one, and it takes nothing.
        seen.lock().unwrap().0?;
        // Now and then somebody sets its clock back while it is connected: its renewals go on,
        // with dates that are too early.
        let back = if rng.chance(70) { rng.below(2_000) } else { 0 };
        back_ms.store(back, std::sync::atomic::Ordering::SeqCst);
        sleep(Duration::from_millis(500 + rng.below(1_000))).await;
        let net = NetSim::current();
        cut.store(true, std::sync::atomic::Ordering::SeqCst);
        net.clog_link(nodes[0].id(), bucket.id());
        net.clog_link(bucket.id(), nodes[0].id());
        sleep(Duration::from_secs(10)).await;
        let (_, last, taken) = *seen.lock().unwrap();
        let back = i64::try_from(back).unwrap();
        Some((last, taken, skews[0] - back - skews[1]))
    })
}

/// Clocks that are off by more than safety and grace cover, whichever is wrong, give no second
/// owner: the one that is off takes nothing, and if it is behind it stops sooner.
#[test]
fn clocks_that_are_compared_give_no_second_owner() {
    let two = |seed, comparing| match off_clocks(seed, comparing) {
        Some((last, Some(taken), _)) => last >= taken,
        _ => false,
    };
    let (mut taken, mut refused) = (0, 0);
    for seed in 0..seeds() {
        let Some((last, by, apart)) = off_clocks(seed, Comparing::Both) else {
            refused += 1;
            continue;
        };
        if let Some(by) = by {
            taken += 1;
            assert!(
                last < by,
                "seed {seed}: acted at {last}, taken at {by}, {apart} ms apart"
            );
        } else {
            refused += 1;
        }
        // Within what one node may be off, nobody is kept from anything.
        assert!(
            by.is_some() || apart.abs() > 250,
            "seed {seed}: {apart} ms, never taken"
        );
    }
    eprintln!("compared: taken in {taken} seeds, refused in {refused}");
    assert!(taken > 0 && refused > 0);
    for (name, comparing) in [
        ("not compared", Comparing::None),
        ("not sooner", Comparing::NotSooner),
    ] {
        let caught = (0..seeds().max(2_000)).find(|&seed| two(seed, comparing));
        eprintln!("{name}: two owners at seed {caught:?}");
        assert!(caught.is_some(), "{name}: never caught");
    }
}

/// The server's start as before ADR 0020's amendment of 2026-11-29
/// (`StartOverOwnEnd`: unanswered first writes still tried again, but a
/// failed condition after one goes back to the check, which takes its own
/// fence for a predecessor's) writes `live` after its own end on some
/// seed, which the bucket's invariant counts; the start of every other
/// variant, where the invariant is asserted, never does.
#[test]
fn a_start_over_its_own_end_is_caught() {
    let caught = (0..seeds().max(200)).find(|&seed| {
        !simulate(seed, Variant::StartOverOwnEnd, Duration::from_secs(30))
            .revived
            .over_end
            .is_empty()
    });
    eprintln!("StartOverOwnEnd: caught by {caught:?}");
    assert!(
        caught.is_some(),
        "no instance written live over its own end in {} seeds",
        seeds().max(200)
    );
}

/// Rebalance moves and cold takes (ADR 0040, section 14) as events, under
/// the same faults: one holder at a time and one generation per hold, and
/// the runs do move the actor, have take calls acquire it, and have cold
/// takes both answered held and given up.
#[test]
fn rebalance_moves_and_cold_takes_keep_one_holder() {
    let mut moves = Moves::default();
    let mut acquired = 0;
    let only = only_seed();
    for seed in only.map_or(0..seeds(), |s| s..s + 1) {
        let o = simulate(seed, Variant::Moves, Duration::from_secs(30));
        if let Some(d) = double_ownership(&o.claims) {
            panic!("seed {seed}: two owners with moves: {d:?}");
        }
        if let Some(pair) = shared_generation(&o.holds) {
            panic!("seed {seed}: one generation, two holds with moves: {pair:?}");
        }
        acquired += o.acquired;
        moves.moved += o.moves.moved;
        moves.unreleased += o.moves.unreleased;
        moves.taken += o.moves.taken;
        moves.cold += o.moves.cold;
        moves.cold_held += o.moves.cold_held;
        moves.cold_fallback += o.moves.cold_fallback;
    }
    if only.is_some() {
        return;
    }
    eprintln!(
        "{} seeds with moves: {acquired} acquisitions, {moves:?}",
        seeds()
    );
    let floor = (seeds() / 20).max(1);
    assert!(acquired > seeds() * 5, "{acquired} acquisitions");
    assert!(moves.moved >= floor * 5, "{} moves", moves.moved);
    assert!(moves.taken >= floor, "{} takes acquired", moves.taken);
    assert!(
        moves.cold_held >= floor,
        "{} cold takes held",
        moves.cold_held
    );
    assert!(
        moves.cold_fallback >= floor,
        "{} cold takes given up",
        moves.cold_fallback
    );
}

/// A move whose owner acts after its release, and a target that takes a
/// take call for a grant, are each caught on some seed.
#[test]
fn a_broken_move_or_take_is_caught() {
    for variant in [Variant::MoveActsAfterRelease, Variant::TakeAsGrant] {
        let caught = (0..seeds().max(200)).find_map(|seed| {
            let o = simulate(seed, variant, Duration::from_secs(30));
            if double_ownership(&o.claims).is_some() {
                Some((seed, "two owners"))
            } else if shared_generation(&o.holds).is_some() {
                Some((seed, "one generation, two holds"))
            } else {
                None
            }
        });
        eprintln!("{variant:?}: caught by {caught:?}");
        assert!(
            caught.is_some(),
            "{variant:?} was never caught in {} seeds",
            seeds().max(200)
        );
    }
}

/// A bucket whose node lease reads go back behind what a process has
/// already read (ADR 0020, amendment on lease reads): with the correct
/// rules a body older than one of that lease the process read before is
/// read again, never trusted, so the checks hold; the runs do meet such
/// reads, and still hand the actor over. `each_broken_variant_is_caught`
/// shows the same reads judged as read give two owners.
#[test]
fn stale_lease_reads_never_free_a_held_record() {
    let (mut acquired, mut behind, mut out_of_band) = (0, 0, 0);
    let mut reasons: HashMap<&'static str, u64> = HashMap::new();
    // `WASMKEEP_SIM_SEED` runs that one seed's checks alone (no floors).
    let only = only_seed();
    let run: Box<dyn Iterator<Item = u64>> = match only {
        Some(s) => Box::new(s..s + 1),
        None => Box::new(KNOWN_STALE_READS.iter().copied().chain(0..seeds())),
    };
    for seed in run {
        let o = simulate(seed, Variant::StaleReads, Duration::from_secs(30));
        if let Some(d) = double_ownership(&o.claims) {
            assert!(
                by_a_live_lease_deleted(&o, &d),
                "seed {seed}: two owners under stale reads: {d:?}"
            );
            out_of_band += 1;
        }
        if let Some(pair) = shared_generation(&o.holds) {
            panic!("seed {seed}: one generation, two holds under stale reads: {pair:?}");
        }
        acquired += o.acquired;
        behind += o.behind;
        for (r, n) in o.reasons {
            *reasons.entry(r).or_default() += n;
        }
    }
    if only.is_some() {
        return;
    }
    eprintln!(
        "{} seeds with stale lease reads: {acquired} acquisitions {reasons:?}, \
         {behind} reads behind the newest read again, {out_of_band} seeds with two owners \
         after a live lease was deleted",
        seeds()
    );
    let floor = (seeds() / 20).max(1);
    assert!(acquired > seeds() * 5, "{acquired} acquisitions");
    assert!(behind >= floor, "{behind} reads behind, want {floor}");
    // Once in some 100,000: more would hide something else.
    assert!(out_of_band <= 1 + seeds() / 20_000, "{out_of_band} seeds");
    for r in ["fenced", "another instance"] {
        let n = reasons.get(r).copied().unwrap_or(0);
        assert!(n >= floor, "{n} acquisitions after {r:?}, want {floor}");
    }
}

/// Whether the two owners of `d` are the limit of leases deleted out of band (ADR 0020): the
/// first one's live lease was deleted while it ran and before the second acquired; another
/// process of its id, or its own late create, wrote over the absence; and its record was
/// free.
fn by_a_live_lease_deleted(o: &Outcome, d: &DoubleOwnership) -> bool {
    let (first, second) = if d.a.generation < d.b.generation {
        (&d.a, &d.b)
    } else {
        (&d.b, &d.a)
    };
    let of_first =
        |(instance, at): &(u64, u64)| *instance == first.instance && *at <= second.from_ms;
    o.live_deleted.iter().any(of_first)
}

/// Seeds that gave two owners under stale reads with the correct rules, by that limit; the
/// first only since nodes look between two rounds. A change of the schedule moves them:
/// they stay a check that no such seed gives two owners without the mark.
const LIVE_LEASE_DELETED: [u64; 4] = [62_766, 227_668, 277_031, 278_069];

/// They are that limit and nothing else: with the mark, or not at all, and not at all in
/// the same run whose operator's DELETEs leave a live lease alone.
#[test]
fn two_owners_under_stale_reads_need_a_live_lease_deleted() {
    let run = Duration::from_secs(30);
    let mut shown = 0;
    let more = only_seed().map_or(0..seeds(), |s| s..s + 1);
    for seed in LIVE_LEASE_DELETED.into_iter().chain(more) {
        let o = simulate(seed, Variant::StaleReads, run);
        if let Some(d) = double_ownership(&o.claims) {
            shown += 1;
            assert!(by_a_live_lease_deleted(&o, &d), "seed {seed}: {d:?}");
        }
        let o = simulate_sparing(seed, Variant::StaleReads, run, false, true);
        assert!(o.live_deleted.is_empty());
        if let Some(d) = double_ownership(&o.claims) {
            panic!("seed {seed}: two owners and no live lease deleted: {d:?}");
        }
        assert!(shared_generation(&o.holds).is_none(), "seed {seed}");
    }
    eprintln!("two owners by a live lease deleted: {shown} seeds, none without");
    assert!(
        only_seed().is_some() || shown > 0,
        "no known seed shows the limit any more: search again"
    );
}

/// The node's epoch rule (a lapse ends every hold, even when the lease is
/// renewed after it) is not what keeps one owner: holds from before a
/// lapse act again after the renewal, and no seed shows two owners or a
/// shared generation. ADR 0020 section 1 says why: a renewal after a lapse
/// is conditional on this process's own last version, so it lands only if
/// `nodes/<id>` did not change, and a record frees only on a change of that
/// object, so nobody could take the actor meanwhile. The epoch carries out
/// the ADR's other choice, that the node then acquires afresh, at new
/// generations. Should this ever be caught, the rule
/// became load-bearing: move the variant to `each_broken_variant_is_caught`.
#[test]
fn ignoring_the_epoch_is_never_caught_here() {
    let mut acts = 0;
    take_old_epoch_acts();
    for seed in 0..seeds() {
        let o = simulate(seed, Variant::EpochIgnored, Duration::from_secs(30));
        assert!(
            double_ownership(&o.claims).is_none() && shared_generation(&o.holds).is_none(),
            "seed {seed}: ignoring the epoch was caught: the rule is load-bearing now"
        );
        acts += take_old_epoch_acts();
    }
    eprintln!(
        "epoch ignored: holds from before a lapse allowed to act {acts} times over {} seeds, \
         never caught",
        seeds()
    );
    assert!(
        acts >= seeds() / 2,
        "old holds acted {acts} times: the variant missed its case"
    );
}

/// The single-owner checks hold when waiters drive acquisitions, under
/// the same faults; a waiter asks only when its rule says so; and the runs
/// reach every way a wait begins and ends.
#[test]
fn a_waiter_follows_the_owner_watch() {
    let mut waits = Waits::default();
    let (mut acquired, mut fences) = (0, 0);
    for seed in 0..seeds() {
        let o = simulate(seed, Variant::Waiters, Duration::from_secs(30));
        if let Some(d) = double_ownership(&o.claims) {
            panic!("seed {seed}: two owners: {d:?}");
        }
        if let Some(pair) = shared_generation(&o.holds) {
            panic!("seed {seed}: one generation, two holds: {pair:?}");
        }
        assert_eq!(
            o.waits.tried_unfree, 0,
            "seed {seed}: a waiter asked for an actor whose holder was only stale"
        );
        assert_eq!(
            o.waits.spun, 0,
            "seed {seed}: a waiter asked more than once per retry period"
        );
        acquired += o.acquired;
        fences += o.fences;
        waits.suspect += o.waits.suspect;
        waits.stale += o.waits.stale;
        waits.stopping += o.waits.stopping;
        waits.took += o.waits.took;
        waits.saw_other += o.waits.saw_other;
        waits.left += o.waits.left;
        waits.expired += o.waits.expired;
    }
    eprintln!(
        "{} seeds with waiters: {acquired} acquisitions, {fences} fences, {waits:?}",
        seeds()
    );
    let floor = (seeds() / 20).max(1);
    for (what, n) in [
        ("begun on a suspected holder", waits.suspect),
        ("begun on a stale holder", waits.stale),
        ("begun on a fenced or released holder", waits.stopping),
        ("ended holding the actor", waits.took),
        ("ended by another node holding it", waits.saw_other),
        ("ended by the holder shown alive", waits.left),
    ] {
        assert!(n >= floor, "{n} waits {what}, want {floor}");
    }
}

/// The holder is killed and each survivor asks once, with no retry: a
/// waiter takes the actor over within the wait, never before the dead
/// node's lease allows (the checks above), and none gives up at its
/// deadline. Without the wait (a refusal is final) nobody ever holds the
/// actor again: the check has teeth.
#[test]
fn a_waiter_takes_over_after_a_crash() {
    let taken_over = |o: &Outcome| {
        let (killed_at, dead) = o.killed.expect("the holder was never killed");
        o.claims
            .iter()
            .filter(|c| c.node != dead && c.until_ms > c.from_ms && c.from_ms >= killed_at)
            .map(|c| c.from_ms - killed_at)
            .min()
    };
    for seed in 0..seeds() {
        let o = simulate_with(seed, Variant::Waiters, Duration::from_secs(16), true);
        assert!(double_ownership(&o.claims).is_none(), "seed {seed}");
        assert!(shared_generation(&o.holds).is_none(), "seed {seed}");
        let after = taken_over(&o)
            .unwrap_or_else(|| panic!("seed {seed}: nobody took over: {:?}", o.waits));
        // Each survivor asks within 1.5 s of the kill and waits `WAIT_MS`.
        assert!(
            after <= 1_500 + WAIT_MS,
            "seed {seed}: taken over {after} ms after the kill"
        );
        assert_eq!(o.waits.expired, 0, "seed {seed}: {:?}", o.waits);
        assert_eq!(o.waits.tried_unfree + o.waits.spun, 0, "seed {seed}");
    }
    let o = simulate_with(0, Variant::GiveUp, Duration::from_secs(16), true);
    assert_eq!(
        taken_over(&o),
        None,
        "taken over though no survivor waited: the scenario shows nothing"
    );
}

/// What the rule does not close, shown: when a stale read may return a
/// body older than one the bucket held when this process last read (but
/// never gave it), a first stale read frees a held record on some seed.
/// Closing it needs the ownership record to carry its holder's lease date
/// (ADR 0020, amendment on lease reads).
#[test]
fn a_first_stale_read_is_not_closed() {
    let caught = (0..seeds().max(200)).find(|&seed| {
        let o = simulate(seed, Variant::StaleUnseen, Duration::from_secs(30));
        double_ownership(&o.claims).is_some() || shared_generation(&o.holds).is_some()
    });
    eprintln!("first stale reads: caught by seed {caught:?}");
    assert!(
        caught.is_some(),
        "a first stale read was never caught: the model shows nothing"
    );
}

/// A hot operator under stale reads (ADR 0020, amendment on lease reads):
/// every fence is created over a deleted lease, on a clock the full skew
/// behind, so its date is before the last bodies of the process it ends.
/// With the correct rules there are never two owners nor one generation
/// for two holds; the runs do take records over from created fences.
#[test]
fn stale_lease_reads_with_a_hot_operator_never_free_a_held_record() {
    let (mut acquired, mut deletions) = (0, 0);
    // `WASMKEEP_SIM_SEED` runs that one seed's checks alone (no floor).
    let only = only_seed();
    // The seeds that showed a created fence landing late first, then the
    // deleted-fence limit's witness.
    let all = KNOWN_LATE_FENCE
        .iter()
        .copied()
        .chain(std::iter::once(DELETED_FENCE_HOLDS))
        .chain(0..seeds());
    let run: Box<dyn Iterator<Item = u64>> = match only {
        Some(s) => Box::new(s..s + 1),
        None => Box::new(all),
    };
    for seed in run {
        let o = simulate(seed, Variant::StaleHotOperator, Duration::from_secs(30));
        if let Some(d) = double_ownership(&o.claims) {
            panic!("seed {seed}: two owners with a hot operator: {d:?}");
        }
        if let Some(pair) = shared_generation(&o.holds) {
            panic!("seed {seed}: one generation, two holds with a hot operator: {pair:?}");
        }
        acquired += o.reasons.get("fenced").copied().unwrap_or(0);
        deletions += o.deletions;
    }
    if only.is_some() {
        return;
    }
    eprintln!(
        "{} seeds with a hot operator: {deletions} leases deleted and fenced, \
         {acquired} acquisitions after a fence",
        seeds()
    );
    let floor = (seeds() / 20).max(1);
    assert!(acquired >= floor, "{acquired} acquisitions after a fence");
}

/// The hot operator's stale reads with the peers' reads stale too
/// (`StalePeersHotOperator`): a process's heartbeat rounds, fence watch and
/// start check may be served the body before the newest one they were
/// served, as its record clients are. With the correct rules there are
/// never two owners nor one generation for two holds.
#[test]
fn stale_peer_reads_with_a_hot_operator_never_free_a_held_record() {
    let mut acquired = 0;
    // `WASMKEEP_SIM_SEED` runs that one seed's checks alone (no floor).
    let only = only_seed();
    let all = KNOWN_STALE_PEERS.iter().copied().chain(0..seeds());
    let run: Box<dyn Iterator<Item = u64>> = match only {
        Some(s) => Box::new(s..s + 1),
        None => Box::new(all),
    };
    for seed in run {
        let o = simulate(
            seed,
            Variant::StalePeersHotOperator,
            Duration::from_secs(30),
        );
        if let Some(d) = double_ownership(&o.claims) {
            panic!("seed {seed}: two owners with stale peer reads: {d:?}");
        }
        if let Some(pair) = shared_generation(&o.holds) {
            panic!("seed {seed}: one generation, two holds with stale peer reads: {pair:?}");
        }
        acquired += o.reasons.get("fenced").copied().unwrap_or(0);
    }
    if only.is_none() {
        let floor = (seeds() / 20).max(1);
        assert!(acquired >= floor, "{acquired} acquisitions after a fence");
    }
}

/// Seeds where a start wrote `live` over a fence of its own instance (its
/// first write had landed unanswered, then a peer fenced it), and a peer
/// that held that fence as the newest body then judged a stale read of it
/// and freed the record the node held: two owners before ADR 0020's
/// amendment of 2026-11-29. 34915 of `StalePeersHotOperator`.
const KNOWN_STALE_PEERS: [u64; 1] = [34_915];

/// The same, on the stale-reads variant (`StaleReads`): 37507.
const KNOWN_STALE_READS: [u64; 1] = [37_507];

/// Seeds where the hot operator deletes a running process's live lease,
/// and a fence it created earlier, whose create had timed out, lands after
/// that delete (ADR 0020, amendment of 2026-11-28). Dated by the
/// operator's clock when sent, it freed the record that process holds
/// (two owners, #303); dated ahead, it frees nothing early. First shown by 87854 and 127417,
/// which show nothing since nodes look between two rounds.
const KNOWN_LATE_FENCE: [u64; 1] = [201_015];

/// A seed where the hot operator reaches a created fence deleted out of
/// band before its date (ADR 0020, amendment of 2026-11-28): a delete the
/// bucket applied late removes a fence dated ahead that a reader holds as
/// its newest; the node starts over the absence, its bodies dated before
/// that fence, so older to that reader; once the reader's unpin window has
/// passed on behind reads, the newest held is replaced. Onto the body read
/// at that moment (the rule before, which readers of 0.10.1 and before
/// keep), a stale older created fence replaces it and frees the record the
/// node holds: two owners. Onto the newest older body read since its last
/// confirmation, by any read (amendment of 2026-11-30 (4)), the node's own
/// live body replaces it, which frees nothing. The one seed in the first
/// 130,000 that gave two owners with fences dated ahead and the rules of
/// 0.10.0; the limit's witness, narrowed, not closed: it must hold.
const DELETED_FENCE_HOLDS: u64 = 62_397;

/// Whether `e` replaced a created fence held as the newest by an older
/// created fence: the step of the deleted-fence case that frees early.
fn fence_onto_older_fence(e: &ReadEvent) -> bool {
    matches!(
        e,
        ReadEvent::Unpinned {
            held_created: true,
            read_created: true,
            held_ms,
            read_ms,
            ..
        } if read_ms < held_ms
    )
}

/// Whether `e` replaced a created fence held as the newest by a named
/// body (a node's own).
fn fence_onto_named_body(e: &ReadEvent) -> bool {
    matches!(
        e,
        ReadEvent::Unpinned {
            held_created: true,
            read_created: false,
            ..
        }
    )
}

/// On the deleted-fence limit's witness, under the hot operator's stale
/// reads, with the unpin window counted across gaps on both sides (with the
/// continuous run of 0.10.1 no unpin happens on that seed): unpinned onto
/// the body read at that moment, an older created fence replaces the newest
/// held and the run gives two owners (the mechanism itself, not any
/// failure); unpinned onto the newest older body read since its last
/// confirmation, the same fence held is replaced by a named body instead,
/// and the run holds. Should a change to the simulation move it, the first
/// seed below `WASMKEEP_SIM_SEEDS` that shows the mechanism is used. With
/// the correct rules the run holds and that fence is never unpinned: the
/// continuous run keeps it held there.
#[test]
fn a_fence_deleted_before_its_date_unpins_onto_the_newest_older_body() {
    let found = std::iter::once(DELETED_FENCE_HOLDS)
        .chain(0..seeds())
        .find_map(|seed| {
            let broken = simulate(seed, Variant::StaleUnpinOntoRead, Duration::from_secs(30));
            let d = double_ownership(&broken.claims)?;
            if broken.deletions == 0 {
                return None;
            }
            // The fence unpinned onto an older one is of a node that owned
            // the actor in the overlap: its record is the one freed.
            let owners = [format!("n{}", d.a.node), format!("n{}", d.b.node)];
            broken.unpins.iter().find_map(|e| match e {
                ReadEvent::Unpinned { node, held_ms, .. }
                    if fence_onto_older_fence(e) && owners.contains(node) =>
                {
                    Some((seed, node.clone(), *held_ms))
                }
                _ => None,
            })
        });
    let Some((seed, node, held_ms)) = found else {
        panic!("no seed shows a created fence of an owner's node unpinned onto an older one");
    };
    eprintln!("deleted fence unpinned onto an older one: seed {seed}");
    // The same window, with the unpin rule: it holds, and the same fence of
    // the same node is unpinned onto a named body.
    let narrowed = simulate(seed, Variant::StaleRunAcrossGap, Duration::from_secs(30));
    assert!(
        double_ownership(&narrowed.claims).is_none()
            && shared_generation(&narrowed.holds).is_none(),
        "seed {seed}: the deleted-fence case still frees early with the unpin rule"
    );
    assert!(
        narrowed.unpins.iter().any(|e| fence_onto_named_body(e)
            && matches!(e, ReadEvent::Unpinned { node: n, held_ms: h, .. }
                if *n == node && *h == held_ms)),
        "seed {seed}: the fence of {node} dated {held_ms} is no longer unpinned onto a \
         named body: {:?}",
        narrowed.unpins
    );
    assert!(
        !narrowed.unpins.iter().any(fence_onto_older_fence),
        "seed {seed}: a created fence was unpinned onto an older one: {:?}",
        narrowed.unpins
    );
    let o = simulate(seed, Variant::StaleHotOperator, Duration::from_secs(30));
    assert!(
        double_ownership(&o.claims).is_none() && shared_generation(&o.holds).is_none(),
        "seed {seed}: the deleted-fence case frees early with the correct rules"
    );
    // The continuous run keeps that fence held: if it is ever unpinned with
    // the correct rules, the check of `StaleRunAcrossGap` above is the one
    // that says it goes onto a named body; make it assert that here then.
    assert!(
        !o.unpins.iter().any(|e| matches!(
            e,
            ReadEvent::Unpinned { node: n, held_ms: h, .. } if *n == node && *h == held_ms
        )),
        "seed {seed}: the fence of {node} dated {held_ms} is now unpinned with the correct \
         rules: {:?}",
        o.unpins
    );
}

/// A created fence dated when sent, not ahead, under the hot operator's
/// stale reads, is caught: on the seeds that showed it first, then on any
/// seed below `WASMKEEP_SIM_SEEDS`.
#[test]
fn a_created_fence_dated_when_sent_is_caught() {
    let caught = first_caught(Variant::StaleFenceDatedNow, &KNOWN_LATE_FENCE);
    eprintln!("created fence dated when sent: caught by seed {caught:?}");
    assert!(
        caught.is_some(),
        "a created fence dated when sent was never caught"
    );
}

/// The first seed of `variant` with two owners or one generation for two
/// holds: `known` first (seeds that showed it, so a 200-seed gate run
/// still checks it), then every seed below `WASMKEEP_SIM_SEEDS`.
fn first_caught(variant: Variant, known: &[u64]) -> Option<u64> {
    first_caught_in(variant, known, Duration::from_secs(30))
}

/// [`first_caught`], each run `duration` long.
fn first_caught_in(variant: Variant, known: &[u64], duration: Duration) -> Option<u64> {
    known
        .iter()
        .copied()
        .chain(0..seeds())
        .find(|&seed| caught_in(seed, variant, duration))
}

/// A created fence ordered against named bodies by date alone, under a hot
/// operator's stale reads, is caught: a predecessor's body dated after the
/// fence stays the newest held, and served again once the node runs as
/// another instance it frees the record that instance holds. Rare (about
/// once in 10,000 seeds or more since gone leases stay in the newest
/// reads, ADR 0020's change of 2026-11-30), so a seed that showed it is
/// checked first; should
/// a change to the simulation move it, search again with
/// `WASMKEEP_SIM_SEEDS=20000` and replace it.
#[test]
fn a_created_fence_judged_by_date_is_caught() {
    let caught = first_caught(Variant::StaleFenceByDate, &[KNOWN_FENCE_BY_DATE]);
    eprintln!("created fence by date: caught by seed {caught:?}");
    assert!(caught.is_some(), "a created fence by date was never caught");
    assert!(
        !caught_by(KNOWN_FENCE_BY_DATE, Variant::StaleHotOperator),
        "seed {KNOWN_FENCE_BY_DATE} fails with the correct rules too"
    );
}

/// A seed where [`Variant::StaleFenceByDate`] gives two owners.
const KNOWN_FENCE_BY_DATE: u64 = 16_838;

/// A read finding a lease absent that leaves the unpin window running,
/// under a hot operator's stale reads, is caught: a deleted lease's old
/// bodies, served again with no current answer counted for the window,
/// replace the newest held and free the record the node's next process
/// holds. A seed that showed it is checked first, as above. The fault also
/// counts the unpin window across gaps between behind reads (the rule
/// before the continuous run): with the continuous run kept, no seed below
/// 20,000 catches it, 73281 included, as the behind reads of those runs
/// are more than ttl apart.
#[test]
fn an_absent_read_keeping_the_window_is_caught() {
    let caught = first_caught(Variant::StaleAbsentKeepsWindow, &[KNOWN_ABSENT]);
    eprintln!("absent read keeping the window: caught by seed {caught:?}");
    assert!(
        caught.is_some(),
        "an absent read keeping the window was never caught"
    );
    assert!(
        !caught_by(KNOWN_ABSENT, Variant::StaleHotOperator),
        "seed {KNOWN_ABSENT} fails with the correct rules too"
    );
}

/// A seed where [`Variant::StaleAbsentKeepsWindow`] gives two owners.
const KNOWN_ABSENT: u64 = 73_281;

/// A lease gone for the unpin window dropped from the newest reads (the
/// rule of ADR 0020's amendment of 2026-11-27, never released) is caught,
/// under the plain stale reads. The case as first found (seed 10077, which shows nothing
/// since nodes look between two rounds; the events of the seed below were not traced):
/// n1 fenced n2's process, the operator's delete (its answer lost) landed,
/// the key stayed absent past ttl plus grace and n1 dropped its entry; n2
/// started again, created its lease and acquired; n1's next judging read
/// was served n2's predecessor's `live` body, judged as a first read, and
/// freed the record. Known seed first, as above.
#[test]
fn a_gone_lease_dropped_from_the_newest_reads_is_caught() {
    let caught = first_caught(Variant::StaleGoneDropped, &[KNOWN_GONE_DROPPED]);
    eprintln!("gone lease dropped: caught by seed {caught:?}");
    assert!(caught.is_some(), "a gone lease dropped was never caught");
    assert!(
        !caught_by(KNOWN_GONE_DROPPED, Variant::StaleReads),
        "seed {KNOWN_GONE_DROPPED} fails with the correct rules too"
    );
}

/// A seed where [`Variant::StaleGoneDropped`] gives two owners.
const KNOWN_GONE_DROPPED: u64 = 47_656;

/// The unpin window counted across a gap with no reads is caught, under
/// the plain stale reads, with no superseded instances kept. The case as first found (seed
/// 10239, which shows nothing since nodes look between two rounds; the events of the seed
/// below were not traced): n3 holds n1's `live` body of one instance and is served the `fenced`
/// body of n1's earlier instance three times; it reads n1 no more for
/// longer than ttl plus grace (its own renewals timing out); n1 restarts
/// and acquires; the next judging read is served that `fenced` body
/// again, the window counted across the gap has run, it is unpinned,
/// judged as read, and frees the record. With the continuous run alone
/// (superseded instances ignored, `ReadFault::UnpinsSuperseded`) no seed
/// below 2,000 is caught under these stale reads; the sticky ones catch it
/// (`a_superseded_instance_unpinned_is_caught`). Known seed first, as
/// above.
#[test]
fn an_unpin_across_a_gap_is_caught() {
    let caught = first_caught(Variant::StaleUnpinAcrossGap, &[KNOWN_UNPIN_ACROSS_GAP]);
    eprintln!("unpin across a gap: caught by seed {caught:?}");
    assert!(caught.is_some(), "an unpin across a gap was never caught");
    assert!(
        !caught_by(KNOWN_UNPIN_ACROSS_GAP, Variant::StaleReads),
        "seed {KNOWN_UNPIN_ACROSS_GAP} fails with the correct rules too"
    );
}

/// A seed where [`Variant::StaleUnpinAcrossGap`] gives two owners.
const KNOWN_UNPIN_ACROSS_GAP: u64 = 125_229;

/// Sticky stale reads ([`StickyPins`]), plain and with the hot operator:
/// with the correct rules, a replica that keeps serving a body of what
/// the process saw succeeded (a predecessor instance, or a created fence a
/// node's body replaced) for longer than the unpin window never frees a
/// held record: that body stays behind for good (ADR 0020, amendments of
/// 2026-11-30 (2) and (3)). The runs do read behind, and hand the actor
/// over. Each run is [`STICKY_RUN`] long.
#[test]
fn sticky_stale_reads_never_free_a_held_record() {
    let only = only_seed();
    for variant in [Variant::StaleSticky, Variant::StaleStickyHotOperator] {
        let (mut acquired, mut behind) = (0, 0);
        for seed in only.map_or(0..seeds(), |s| s..s + 1) {
            let o = simulate(seed, variant, STICKY_RUN);
            if let Some(d) = double_ownership(&o.claims) {
                panic!("seed {seed} ({variant:?}): two owners: {d:?}");
            }
            if let Some(pair) = shared_generation(&o.holds) {
                panic!("seed {seed} ({variant:?}): one generation, two holds: {pair:?}");
            }
            acquired += o.acquired;
            behind += o.behind;
        }
        if only.is_some() {
            continue;
        }
        eprintln!(
            "{} seeds of {variant:?}: {acquired} acquisitions, {behind} reads behind",
            seeds()
        );
        let floor = (seeds() / 20).max(1);
        assert!(
            acquired > seeds() * 2,
            "{variant:?}: {acquired} acquisitions"
        );
        assert!(behind >= floor, "{variant:?}: {behind} reads behind");
    }
}

/// The unpin window allowed to make a superseded instance's body the
/// newest is caught under sticky stale reads: a replica keeps serving a
/// predecessor's body past the window, it is unpinned, judged as read, and
/// frees the record its successor holds. Without sticky reads no seed
/// below 2,000 catches it (ADR 0020, amendment of 2026-11-30 (2)). Known
/// seed first, as above; each run [`STICKY_RUN`] long.
#[test]
fn a_superseded_instance_unpinned_is_caught() {
    let caught = first_caught_in(
        Variant::StaleStickyUnpinsSuperseded,
        &KNOWN_UNPINS_SUPERSEDED,
        STICKY_RUN,
    );
    eprintln!("superseded instance unpinned: caught by seed {caught:?}");
    assert!(
        caught.is_some(),
        "a superseded instance unpinned was never caught"
    );
    for seed in KNOWN_UNPINS_SUPERSEDED {
        assert!(
            !caught_in(seed, Variant::StaleSticky, STICKY_RUN),
            "seed {seed} fails with the correct rules too"
        );
    }
}

/// Seeds where [`Variant::StaleStickyUnpinsSuperseded`] gives two owners
/// in a [`STICKY_RUN`], found by a 2,000-seed search.
const KNOWN_UNPINS_SUPERSEDED: [u64; 1] = [60];

/// A created fence that a node's body replaced, not kept as superseded,
/// is caught under the hot operator's sticky stale reads: a replica keeps
/// serving the fence past the window after the node's next process
/// started over it and acquired; it is unpinned, judged as read, and frees
/// that process's record. The hot operator fences a process every second
/// or two, so such a run is rare: each run is [`FENCE_STICKY_RUN`] long.
/// Known seed first, as above.
#[test]
fn a_created_fence_not_superseded_is_caught() {
    let caught = first_caught_in(
        Variant::StaleStickyFencesNotSuperseded,
        &KNOWN_FENCES_NOT_SUPERSEDED,
        FENCE_STICKY_RUN,
    );
    eprintln!("created fence not superseded: caught by seed {caught:?}");
    assert!(
        caught.is_some(),
        "a created fence not superseded was never caught"
    );
    for seed in KNOWN_FENCES_NOT_SUPERSEDED {
        assert!(
            !caught_in(seed, Variant::StaleStickyHotOperator, FENCE_STICKY_RUN),
            "seed {seed} fails with the correct rules too"
        );
    }
}

/// Seeds where [`Variant::StaleStickyFencesNotSuperseded`] gives two owners
/// in a [`FENCE_STICKY_RUN`], found by a 2,000-seed search.
const KNOWN_FENCES_NOT_SUPERSEDED: [u64; 1] = [92];

/// How long each run of the sticky stale reads' tests is.
const STICKY_RUN: Duration = Duration::from_secs(60);

/// How long each run of the created fence's sticky test is: the hot
/// operator fences a process every second or two, and the table holds a
/// fence as succeeded only once the process that replaced it is read
/// writing again, so a run that reaches the case is rare.
const FENCE_STICKY_RUN: Duration = Duration::from_secs(120);

/// Whether `seed` under `variant` gives two owners or one generation for
/// two holds.
fn caught_by(seed: u64, variant: Variant) -> bool {
    caught_in(seed, variant, Duration::from_secs(30))
}

/// [`caught_by`], the run `duration` long.
fn caught_in(seed: u64, variant: Variant, duration: Duration) -> bool {
    let o = simulate(seed, variant, duration);
    double_ownership(&o.claims).is_some() || shared_generation(&o.holds).is_some()
}

/// The read back after a failed acquisition write judging its rival's
/// lease as read, under stale reads, is caught: rarely (its case needs a
/// failed write, a rival's record and a stale read of that rival's lease
/// together), so a seed that showed it is checked first. The fallback
/// search after it, to 1,000 seeds whatever `WASMKEEP_SIM_SEEDS` says, no
/// longer finds it since gone leases stay in the newest reads; should a
/// change to the simulation move it, search again with
/// `WASMKEEP_SIM_SEEDS=20000` (a 20,000-seed search found 6014) and
/// replace it.
#[test]
fn a_read_back_judging_as_read_is_caught() {
    // Seed 6014 showed it once gone leases stayed in the newest reads
    // (ADR 0020, amendment of 2026-11-30); checked first.
    let caught = std::iter::once(6_014)
        .chain(0..seeds().max(1_000))
        .find(|&seed| {
            let o = simulate(
                seed,
                Variant::StaleReadBackUnchecked,
                Duration::from_secs(30),
            );
            double_ownership(&o.claims).is_some() || shared_generation(&o.holds).is_some()
        });
    eprintln!("read back judging as read: caught by seed {caught:?}");
    assert!(
        caught.is_some(),
        "the read back judging as read was never caught"
    );
    assert!(
        !caught_by(6_014, Variant::StaleReads),
        "seed 6014 fails with the correct rules too"
    );
}

/// A killed holder is taken over within a bound under stale reads, after
/// every node's clock stepped back 2 s (its live bodies after the step are
/// dated before ones read before it; its fence keeps such a date): on each
/// seed, never two owners, and a survivor holds the actor within the same
/// bound as with waiters.
#[test]
fn a_killed_holder_is_taken_over_under_stale_reads_and_a_clock_step() {
    let mut behind = 0;
    for seed in 0..seeds() {
        let o = simulate_with(seed, Variant::StaleClockStep, Duration::from_secs(16), true);
        assert!(double_ownership(&o.claims).is_none(), "seed {seed}");
        assert!(shared_generation(&o.holds).is_none(), "seed {seed}");
        let (killed_at, dead) = o.killed.expect("the holder was never killed");
        assert!(
            killed_at >= CLOCK_STEP_AT_MS,
            "seed {seed}: killed before the step"
        );
        let after = o
            .claims
            .iter()
            .filter(|c| c.node != dead && c.until_ms > c.from_ms && c.from_ms >= killed_at)
            .map(|c| c.from_ms - killed_at)
            .min()
            .unwrap_or_else(|| panic!("seed {seed}: nobody took over"));
        assert!(
            after <= 1_500 + WAIT_MS,
            "seed {seed}: taken over {after} ms after the kill"
        );
        behind += o.behind;
    }
    eprintln!(
        "{} seeds, clocks stepped back: {behind} reads behind",
        seeds()
    );
}

/// How far ahead n2's clock runs before its crash in [`dated_ahead_case`]:
/// beyond the skew allowed, so its bodies are dated after its next
/// process's.
const AHEAD_MS: u64 = 4_000;

/// What one run of [`dated_ahead_case`] did (global ms).
#[derive(Debug, Default)]
struct AheadCase {
    /// n2's processes started.
    lives: u32,
    /// When n2's first process (clock ahead) held the actor.
    held_at: Option<u64>,
    /// When n2's next process (clock right) wrote its first lease body.
    successor_at: Option<u64>,
    /// When n1 took the actor over.
    taken_at: Option<u64>,
    /// n1's lease reads found behind its newest and read again.
    behind: u64,
}

/// The `NodeSetup` of node `id` watching `peer`, in [`dated_ahead_case`].
fn ahead_setup(id: &str, peer: &str) -> NodeSetup {
    NodeSetup {
        id: id.to_owned(),
        peers: vec![peer.to_owned()],
        nodes_prefix: NODES.to_owned(),
        config: config(),
        attempt_ms: ATTEMPT_MS,
        breaks: Breaks::default(),
    }
}

/// A process's bucket clients in [`dated_ahead_case`]: no stale reads.
async fn ahead_buckets() -> NodeBuckets<EpBucket> {
    NodeBuckets {
        lease: EpBucket::connect().await,
        task_records: EpBucket::connect().await,
        peers: EpBucket::connect().await,
        records: EpBucket::connect().await,
    }
}

/// The unpin path's liveness: n2 runs as k on a clock [`AHEAD_MS`] ahead
/// and holds the actor; it crashes and starts again at once as m on a
/// clock that is right, over k's `live` body, and holds nothing. m's
/// bodies are dated before k's last one, so n1, which asks for the actor
/// every 100 to 300 ms, finds each read of n2's lease behind the body it
/// holds and reads it again, until those reads ran continuously for the
/// unpin window: m's current body then replaces k's, and frees k's record.
/// No faults, no operator.
fn dated_ahead_case(seed: u64) -> AheadCase {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let shared = Arc::new(Mutex::new(AheadCase::default()));
    let out = Arc::clone(&shared);
    rt.block_on(async move {
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0x0A4E_AD00);
        let store = Store::default();
        handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(move || {
                bucket_node_with(
                    Arc::clone(&store),
                    bucket::Faults {
                        slow_one_in: 0,
                        late_reply_one_in: 0,
                    },
                )
            })
            .build();
        let n2 = handle
            .create_node()
            .name("n2")
            .ip("10.0.1.2".parse().unwrap())
            .init({
                let shared = Arc::clone(&shared);
                move || {
                    let shared = Arc::clone(&shared);
                    async move {
                        let first = {
                            let mut s = shared.lock().unwrap();
                            s.lives += 1;
                            s.lives == 1
                        };
                        let clock = SkewedClock {
                            global: move || env.now(),
                            skew_ms: if first {
                                i64::try_from(AHEAD_MS).unwrap()
                            } else {
                                0
                            },
                        };
                        let instance = format!("{:08x}", madsim::rand::random::<u32>());
                        let (node, task) = LeaseNode::start(
                            ahead_setup("n2", "n1"),
                            &instance,
                            clock,
                            ahead_buckets().await,
                            payload(2),
                            &env,
                        )
                        .await;
                        madsim::task::spawn_local(task.run(env));
                        if first {
                            while node.acquire(ACTOR, 1).await.is_err() {
                                sleep(Duration::from_millis(100)).await;
                            }
                            shared.lock().unwrap().held_at = Some(env.now());
                        } else {
                            shared.lock().unwrap().successor_at = Some(env.now());
                        }
                        std::future::pending::<()>().await;
                    }
                }
            })
            .build();
        handle
            .create_node()
            .name("n1")
            .ip("10.0.1.1".parse().unwrap())
            .init({
                let shared = Arc::clone(&shared);
                move || {
                    let shared = Arc::clone(&shared);
                    async move {
                        let clock = SkewedClock {
                            global: move || env.now(),
                            skew_ms: 0,
                        };
                        let instance = format!("{:08x}", madsim::rand::random::<u32>());
                        let (node, task) = LeaseNode::start(
                            ahead_setup("n1", "n2"),
                            &instance,
                            clock,
                            ahead_buckets().await,
                            payload(1),
                            &env,
                        )
                        .await;
                        madsim::task::spawn_local(task.run(env));
                        while shared.lock().unwrap().held_at.is_none() {
                            sleep(Duration::from_millis(50)).await;
                        }
                        let mut rng = Rng::new(seed ^ 0x0A4E_AD01);
                        loop {
                            if node.acquire(ACTOR, 1).await.is_ok() {
                                let mut s = shared.lock().unwrap();
                                s.taken_at = Some(env.now());
                                s.behind = node.behind_reads();
                                break;
                            }
                            sleep(Duration::from_millis(100 + rng.below(201))).await;
                        }
                        std::future::pending::<()>().await;
                    }
                }
            })
            .build();
        while shared.lock().unwrap().held_at.is_none() {
            sleep(Duration::from_millis(50)).await;
        }
        sleep(Duration::from_millis(rng.below(1_000))).await;
        handle.kill(n2.id());
        sleep(Duration::from_millis(rng.below(200))).await;
        handle.restart(n2.id());
        let until = env.now() + 20_000;
        while shared.lock().unwrap().taken_at.is_none() && env.now() < until {
            sleep(Duration::from_millis(50)).await;
        }
    });
    std::mem::take(&mut *out.lock().unwrap())
}

/// The unpin path takes over within a bound ([`dated_ahead_case`]): n1
/// holds the actor at most the unpin window (1.5 s) after n2's next
/// process wrote its first body, plus two waits between asks (the first
/// read behind, and the one that finds the window run: 600 ms) and the
/// requests of one ask (400 ms), never before it, and only after reading
/// n2's lease behind.
#[test]
fn a_body_dated_ahead_is_unpinned_and_taken_over_within_a_bound() {
    let mut worst = 0;
    let only = only_seed();
    for seed in only.map_or(0..seeds(), |s| s..s + 1) {
        let c = dated_ahead_case(seed);
        assert_eq!(c.lives, 2, "seed {seed}: {c:?}");
        let (Some(successor), Some(taken)) = (c.successor_at, c.taken_at) else {
            panic!("seed {seed}: never taken over: {c:?}");
        };
        assert!(
            taken >= successor,
            "seed {seed}: taken before the successor wrote: {c:?}"
        );
        assert!(
            c.behind > 0,
            "seed {seed}: taken with no read behind: {c:?}"
        );
        let after = taken - successor;
        assert!(
            after <= 1_500 + 600 + 400,
            "seed {seed}: taken {after} ms after: {c:?}"
        );
        worst = worst.max(after);
    }
    eprintln!("a body dated ahead: taken over at most {worst} ms after the successor's first body");
}

#[path = "support/generation_floor.rs"]
mod generation_floor_model;

/// An app finalized at 0.10 after a restore before 0.10: actor 0's
/// history carried 5, the restore copied a plan at 3 and left a marker at
/// 6, its only carrier; actor 1 is new. A node of 0.10 serves on, a node of
/// 0.11 starts once the floor says `markers none`, and two runs of the
/// cleanup race their first acquisitions, each free to stop at any step
/// (between two deletes included) and the next to start over.
fn leftover_marker() -> generation_floor_model::Start {
    use generation_floor_model::{Start, Task, Version};
    Start {
        upgrade10: true,
        floor: (0, false),
        actors: vec![(Some(6), None, 3, 5, 3), (Some(0), None, 0, 0, 0)],
        nodes: vec![
            (
                Version::V10,
                vec![Task::Acquire(0), Task::Delete(0), Task::Acquire(0)],
            ),
            (Version::V11, vec![Task::Acquire(0), Task::Acquire(1)]),
        ],
        cleans: 2,
        restores: 0,
        crashes: 0,
    }
}

/// ADR 0045 as built in 0.11: across every interleaving of the cleanup
/// (stopped and run again) and first acquisitions on nodes of 0.10 and
/// 0.11, no ownership record reuses a generation; the runs reach records
/// written by 0.11 seeded from the floor alone, a folded marker, a
/// recreated actor, a run stopped between its deletes, a second run, and
/// a first acquisition 0.11 refused before `markers none`.
#[test]
fn a_cleanup_racing_first_acquisitions_on_0_10_and_0_11_reuses_no_generation() {
    use generation_floor_model::{Mutation, explore};
    let reached =
        explore(&leftover_marker(), Mutation::None).unwrap_or_else(|reused| panic!("{reused:?}"));
    assert!(reached.by_v11 > 0 && reached.from_floor > 0, "{reached:?}");
    assert!(reached.folded > 0 && reached.recreated > 0, "{reached:?}");
    assert!(reached.interrupted_deletes > 0, "{reached:?}");
    assert!(reached.cleans_done > 1, "{reached:?}");
    eprintln!("generation floor: {reached:?}");
}

/// Each rule the 0.11 path rests on, broken, reuses a generation on some
/// interleaving: the cleanup deleting before it raises, or writing
/// `markers none` before it raises, and a node of 0.11 that starts and
/// seeds whatever the floor says.
#[test]
fn each_broken_generation_floor_rule_is_caught() {
    use generation_floor_model::{Mutation, explore};
    for mutation in [
        Mutation::DeleteBeforeRaise,
        Mutation::NoneBeforeRaise,
        Mutation::IgnoreKept,
    ] {
        assert!(
            explore(&leftover_marker(), mutation).is_err(),
            "{mutation:?} was never caught"
        );
    }
}
