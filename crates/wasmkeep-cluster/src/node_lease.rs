//! One lease per node, not one per actor ([ADR 0020]): the protocol, generic
//! over [`Bucket`] and [`Clock`] like [`crate::lease`], so the simulation in
//! `sim/` drives exactly this code. The server's ownership mechanism since
//! ADR 0020's slices 4 and 5.
//!
//! A node's **node lease** is one object, `nodes/<id>`, written
//! conditionally: `live` while the node holds it, `released` after a clean
//! stop, `fenced` when another node (or an operator) took it. A node acts as
//! owner of anything only while its last *acknowledged* write is fresh:
//! `written_at + ttl - safety` on its own clock, the same bound as the
//! retired per-actor grant.
//!
//! An actor's **ownership record** names a node and an instance, or nobody,
//! with a generation. It is written only when the actor changes hands, and
//! every acquisition writes generation + 1 (never reusing or lowering one),
//! so every hold has a generation of its own.
//!
//! A record naming node A and instance *i* is **free** on the evidence of a
//! read of A's node lease made after the read of the record: `live` naming
//! another instance (free at once), or `fenced` or `released` naming any
//! instance, free once that object's `written_at + ttl + grace` has passed
//! on the reader's clock. The fenced process's validity ended at
//! `written_at + ttl - safety` on its own clock, and `grace + safety >=
//! 2 * max_skew` puts the reader's moment after it, whoever wrote the fence.
//! That read is never judged when it is older than a body of the same
//! lease the process has already read ([`NewestReads`]): it is read again,
//! and counts as unanswered if it stays older (ADR 0020, amendment on
//! lease reads).
//!
//! [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md

use crate::hold_cell::HoldHead;
use crate::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use crate::local_heads::Requirement;
use crate::recorded_head::{OWNER_HEADER_V2, OWNER_HEADER_V3, RecordedHead, Tail};

/// The node lease's format header.
const NODE_HEADER: &str = "wasmkeep-node 3";
/// The ownership record's version 1 format header (version 2:
/// [`crate::recorded_head::OWNER_HEADER_V2`]).
const OWNER_HEADER: &str = "wasmkeep-owner 1";

/// A node lease's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    /// The node holds it.
    Live,
    /// The node stopped cleanly.
    Released,
    /// Another node or an operator took it.
    Fenced,
}

impl NodeState {
    /// As written on the object's second line.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Released => "released",
            Self::Fenced => "fenced",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "live" => Some(Self::Live),
            "released" => Some(Self::Released),
            "fenced" => Some(Self::Fenced),
            _ => None,
        }
    }
}

/// A node lease object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeLeaseObject {
    /// Its state.
    pub state: NodeState,
    /// The process it names; `None` only for a fence an operator created
    /// over an absent object.
    pub instance: Option<String>,
    /// The send time of the last `live` write, on that node's clock (a
    /// fence or a release keeps it).
    pub written_at_ms: u64,
}

impl NodeLeaseObject {
    /// The stored form.
    pub fn encode(&self) -> Vec<u8> {
        format!(
            "{NODE_HEADER}\n{} {}\n{}\n",
            self.state.as_str(),
            self.instance.as_deref().unwrap_or("-"),
            self.written_at_ms
        )
        .into_bytes()
    }

    /// The stored form followed by `payload` (the heartbeat's other lines,
    /// opaque here: see [`tail`]).
    pub fn encode_with(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = self.encode();
        out.extend_from_slice(payload);
        out
    }

    /// Parses a stored node lease (its first three lines; the rest is the
    /// heartbeat's payload); `None` for anything else, including the older
    /// heartbeat formats (which free nothing).
    pub fn decode(body: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(body).ok()?;
        let mut lines = text.lines();
        if lines.next()? != NODE_HEADER {
            return None;
        }
        let (state, instance) = lines.next()?.split_once(' ')?;
        let written_at_ms = lines.next()?.parse().ok()?;
        Some(Self {
            state: NodeState::parse(state)?,
            instance: (instance != "-").then(|| instance.to_owned()),
            written_at_ms,
        })
    }
}

/// What follows a node lease's three lines in a stored body: the
/// heartbeat's own fields (address, pins, drain state, ...), which the
/// protocol carries unchanged through every write, fences included. Empty
/// if the body has no more than three lines.
pub fn tail(body: &[u8]) -> &[u8] {
    let mut rest = body;
    for _ in 0..3 {
        match rest.iter().position(|&b| b == b'\n') {
            Some(i) => rest = &rest[i + 1..],
            None => return &[],
        }
    }
    rest
}

/// The header of the mark `wasmkeep cluster forget` leaves at a node's
/// key (`nodes/<id>`) while it removes a released lease (ADR 0043, "Built:
/// the removals, and the mark of `cluster forget`").
pub const FORGOTTEN_HEADER: &str = "wasmkeep-node-forgotten 1";

/// The mark's stored form: its header, then when it was written (the
/// operator's clock, ms since the epoch).
pub fn encode_forgotten(at_ms: u64) -> Vec<u8> {
    format!("{FORGOTTEN_HEADER}\n{at_ms}\n").into_bytes()
}

/// When the mark `body` was written, if `body` is one: exactly the bytes
/// [`encode_forgotten`] writes, and nothing else.
///
/// A mark is not a node. A reader of `nodes/<id>` skips it: it is no
/// heartbeat, no lease, and not an object "this version cannot read". It
/// is there only between the two requests of a `cluster forget`, or after
/// one that did not finish. Only that command writes over it or deletes
/// it: the delete that follows takes no condition, so a node that wrote
/// its lease over a mark would lose it. A node starting under that id
/// waits until the key is absent ([`forget_finish`] ends a removal that
/// did not).
pub fn forgotten(body: &[u8]) -> Option<u64> {
    let at = std::str::from_utf8(body)
        .ok()?
        .strip_prefix(FORGOTTEN_HEADER)?
        .strip_prefix('\n')?
        .strip_suffix('\n')?;
    let at_ms: u64 = at.parse().ok()?;
    (encode_forgotten(at_ms) == body).then_some(at_ms)
}

/// What [`forget_released`] and [`forget_finish`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Forgot {
    /// The object is gone.
    Removed,
    /// The object is not the one that was checked (a node started under
    /// that id meanwhile, or another command changed it): nothing was
    /// deleted.
    Changed,
    /// The mark is written (or was found) and its delete got no answer
    /// in time: it was given up, and may or may not have landed. The
    /// command is run again, which reads the key first.
    Unfinished,
}

/// How long a start that met a removal watches the absent key before it
/// creates its lease, in ms: the bucket client's whole request budget
/// (`request_timeout_ms`) plus a lease's ttl and grace (45 s at the
/// defaults, with `object_store`'s 30 s). A start met a removal when it
/// read the mark of one under its id, or saw the released lease it was
/// watching go. A delete of that removal, sent and held by the network,
/// lands by then if it lands at all, so it cannot fall on the lease this
/// start then creates; a start over a key that was simply absent keeps
/// the ttl plus grace.
pub fn after_removal_wait_ms(config: &LeaseConfig, request_timeout_ms: u64) -> u64 {
    request_timeout_ms
        .saturating_add(config.ttl_ms())
        .saturating_add(config.grace_ms())
}

/// How long the delete of a mark may take before it is given up, in ms:
/// two thirds of a lease's ttl plus grace (10 s at the defaults).
///
/// A bucket client sends a DELETE again when it gets no answer, for a
/// long time by default. One that was applied with its answer lost, and
/// sent again much later, would delete the lease a node created
/// meanwhile. A node creates its lease no sooner than a lease's ttl plus
/// grace after it first read the key absent (its start check), so a
/// delete no longer sent after less than that cannot land on it.
pub fn forget_delete_bound_ms(config: &LeaseConfig) -> u64 {
    config.ttl_ms().saturating_add(config.grace_ms()) / 3 * 2
}

/// `work`'s output, or `None` once `give_up` ends first; `work` is then
/// dropped, which ends its retries. `give_up` is polled first, every
/// time: a deadline already passed (the timer is made before the
/// request that comes first, the mark's write or the read of the key)
/// sends nothing at all, however long the steps before took or the
/// process was held.
async fn before<T>(
    work: impl std::future::Future<Output = T>,
    give_up: impl std::future::Future<Output = ()>,
) -> Option<T> {
    use std::task::Poll;
    let mut work = std::pin::pin!(work);
    let mut give_up = std::pin::pin!(give_up);
    std::future::poll_fn(|cx| {
        if give_up.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        work.as_mut().poll(cx).map(Some)
    })
    .await
}

/// Removes the released node lease at `key`, read at `version` and
/// checked by the caller: replaces it with the mark, `If-Match` on that
/// version, then deletes the mark.
///
/// A store's DELETE takes no condition. The conditional write is what
/// makes the removal safe: a process that started under that id and
/// wrote its lease first makes it fail ([`Forgot::Changed`]), and one
/// that reads the mark waits for the key to be absent, then creates its
/// lease. Only for a cluster whose every node knows the mark
/// ([`crate::upgrade::forget_gate`]): an older node would write over it.
///
/// The delete is given up when `give_up` ends, a timer of
/// [`forget_delete_bound_ms`] made before the call, so before the mark's
/// write ([`Forgot::Unfinished`]): no delete is sent past it, and the
/// mark stays until the command is run again. A store's DELETE takes no
/// condition (`object_store` 0.14.2 has no conditional delete), so a
/// delete already sent and held by the network is not recalled.
///
/// # Errors
/// No answer. The mark may have been written: run the command again,
/// which ends the removal ([`forget_finish`]).
pub async fn forget_released<B: Bucket + crate::control::Keys>(
    bucket: &B,
    key: &str,
    version: &Version,
    at_ms: u64,
    give_up: impl std::future::Future<Output = ()>,
) -> Result<Forgot, BucketError> {
    match bucket.replace(key, encode_forgotten(at_ms), version).await {
        Ok(_) => {}
        Err(BucketError::Conflict) => return Ok(Forgot::Changed),
        Err(e) => return Err(e),
    }
    match before(bucket.delete(key), give_up).await {
        Some(deleted) => deleted.map(|()| Forgot::Removed),
        None => Ok(Forgot::Unfinished),
    }
}

/// Ends a removal that did not finish: deletes `key` if it holds the
/// mark, read right before the delete. The delete is given up when
/// `give_up` ends, as in [`forget_released`].
///
/// Two of these at once, with a node starting under that id between
/// them, can still delete that node's new lease: the second delete lands
/// after the first one and the node's create. The node then stops at its
/// next write and is started again. The deadline (`give_up`, made before
/// the read) keeps a remover that was held between its read and its
/// delete from sending the delete late; a delete already sent and held
/// by the network is not covered.
///
/// # Errors
/// No answer.
pub async fn forget_finish<B: Bucket + crate::control::Keys>(
    bucket: &B,
    key: &str,
    give_up: impl std::future::Future<Output = ()>,
) -> Result<Forgot, BucketError> {
    forget_finish_mark(bucket, key, None, give_up).await
}

/// [`forget_finish`] of the very mark a caller selected: the key read
/// right before the delete must still hold a mark at `selected` (its
/// version), or nothing is deleted ([`Forgot::Changed`]). `None`: any
/// mark.
///
/// # Errors
/// No answer.
pub async fn forget_finish_mark<B: Bucket + crate::control::Keys>(
    bucket: &B,
    key: &str,
    selected: Option<&Version>,
    give_up: impl std::future::Future<Output = ()>,
) -> Result<Forgot, BucketError> {
    let mut give_up = std::pin::pin!(give_up);
    let read = match before(bucket.get(key), give_up.as_mut()).await {
        Some(read) => read?,
        None => return Ok(Forgot::Unfinished),
    };
    match read {
        Some((body, version))
            if forgotten(&body).is_some() && selected.is_none_or(|v| *v == version) =>
        {
            match before(bucket.delete(key), give_up).await {
                Some(deleted) => deleted.map(|()| Forgot::Removed),
                None => Ok(Forgot::Unfinished),
            }
        }
        _ => Ok(Forgot::Changed),
    }
}

/// Whether a record naming `instance` of a node is free, given that node's
/// lease object as read after the record (see the module documentation).
/// An absent object, or one in an older format, frees nothing.
pub fn frees(
    instance: &str,
    node: Option<&NodeLeaseObject>,
    now_ms: u64,
    config: &LeaseConfig,
) -> bool {
    match node {
        None => false,
        Some(o) => match o.state {
            NodeState::Live => o.instance.as_deref() != Some(instance),
            NodeState::Released | NodeState::Fenced => {
                now_ms
                    > o.written_at_ms
                        .saturating_add(config.ttl_ms())
                        .saturating_add(config.grace_ms())
            }
        },
    }
}

/// Whether `body` is provably older than `seen`, two bodies of one node's
/// lease ([ADR 0020], amendment on lease reads).
///
/// - The same instance: a `fenced` or `released` body is newer than a
///   `live` one dated the same or earlier, older than one dated later;
///   otherwise the earlier date is older. An end keeps the date of the
///   last `live` body it replaced, and that instance never writes `live`
///   after it (the start guarantees it while that end stays under the key,
///   [ADR 0020] amendment of 2026-11-29), so a true end is never older
///   than a `live` body of its instance read before. A `live` body dated
///   after the end was written after it, by an instance that broke that
///   rule (a node of 0.10.0 or before, or an unanswered create landing
///   after a fenced lease was deleted out of band): that end is a stale
///   read once the later body was read, and judging it would free the
///   records of a running process (amendment of 2026-11-30 (3)). The cost:
///   an instance whose clock stepped back writes `live` bodies dated before
///   ones it wrote earlier, and its end keeps such a date, so a reader
///   holding an earlier body dated later holds the end as behind until
///   its judging reads ran continuously for the unpin window
///   ([`NewestReads::behind`]), and for good if they come more than ttl
///   apart; a step back longer than ttl plus grace can let a stale body of
///   it free its successor's records, as before.
/// - A fence an operator created over a deleted object (`fenced`, no
///   instance) and a body of a named instance: the body is older if dated
///   less than `window_ms` after the fence, newer otherwise; `window_ms`
///   is twice the skew allowed ([`fence_window_ms`]). The fence is dated
///   by the operator's clock, so a predecessor's bodies may be dated after
///   it, but by less than twice the skew; a successor's start check dates
///   its first body at least that much after the fence on its own clock.
/// - Other different instances: the earlier date is older (a successor's
///   start check dates its bodies after its predecessor's); dated the
///   same, they are not ordered.
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub fn older_than(body: &NodeLeaseObject, seen: &NodeLeaseObject, window_ms: u64) -> bool {
    match (created_fence(body), created_fence(seen)) {
        (false, true) if body.instance.is_some() => {
            return body.written_at_ms < seen.written_at_ms.saturating_add(window_ms);
        }
        (true, false) if seen.instance.is_some() => {
            return body.written_at_ms.saturating_add(window_ms) <= seen.written_at_ms;
        }
        _ => {}
    }
    if body.instance == seen.instance && body.written_at_ms == seen.written_at_ms {
        let ended = |o: &NodeLeaseObject| o.state != NodeState::Live;
        return !ended(body) && ended(seen);
    }
    body.written_at_ms < seen.written_at_ms
}

/// How long after a fence an operator created over a deleted object its
/// node's bodies still count as older than it ([`older_than`]): twice the
/// skew allowed. Every body written before the fence is dated less than
/// that after it, and a start check over the fence writes no body dated
/// earlier than that ([ADR 0020], amendment on lease reads).
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub fn fence_window_ms(config: &LeaseConfig) -> u64 {
    config.max_skew_ms().saturating_mul(2)
}

/// Whether `o` is a fence an operator created over an absent object
/// ([`operator_fence`]): `fenced`, naming no instance.
pub fn created_fence(o: &NodeLeaseObject) -> bool {
    o.state == NodeState::Fenced && o.instance.is_none()
}

/// How many times a node lease read after a record is made before its
/// caller gives up, when each read returns a body older than one this
/// process has already read ([`NewestReads`]).
pub const BEHIND_READS: usize = 3;

/// What [`NewestReads`] reports, for the server's counters and logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadEvent {
    /// A read made to judge a record returned a body older than the newest
    /// held: it is read again.
    Behind {
        /// The node.
        node: String,
        /// The newest body's date.
        held_ms: u64,
        /// The date of the body read.
        read_ms: u64,
    },
    /// Every read of one judgement was behind: nothing judged.
    Exhausted {
        /// The node.
        node: String,
    },
    /// The newest held was not confirmed by any read for the unpin window
    /// while reads kept returning an older body: the newest older body read
    /// since its last confirmation replaced it.
    Unpinned {
        /// The node.
        node: String,
        /// The date of the body replaced.
        held_ms: u64,
        /// The date of the body that replaced it.
        read_ms: u64,
        /// Whether the body replaced is a fence an operator created
        /// ([`created_fence`]).
        held_created: bool,
        /// Whether the body that replaced it is one.
        read_created: bool,
    },
}

/// Deliberate faults in [`NewestReads`], for a simulation's broken
/// variants only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadFault {
    /// None: the rule.
    #[default]
    None,
    /// Remembers nothing: every body is judged as read (the rule before
    /// the amendment).
    Off,
    /// The read back after a failed acquisition write judges its body as
    /// read, bypassing the table.
    ReadBackUnchecked,
    /// When every read is behind, the last one is judged anyway.
    ExhaustedJudged,
    /// A created fence is ordered against named bodies by date alone (the
    /// rule before it had a window of its own).
    FenceByDate,
    /// A read that finds the object absent leaves the unpin window running
    /// (the rule before), so stale bodies read around it unpin the newest.
    /// The window also counts across gaps between behind reads, as before
    /// the continuous run (ADR 0020, amendment of 2026-11-30 (2)): with the
    /// run alone, no seed of the simulation shows the absent rule.
    AbsentKeepsWindow,
    /// Only a body not older than the newest ends a run of absent answers
    /// (the first form of the pruning): stale bodies between them let the
    /// entry be dropped, and the next stale body is judged as a first read.
    GoneIgnoresOlder,
    /// An entry gone for the unpin window is dropped (the rule of ADR
    /// 0020's amendment of 2026-11-27, never released):
    /// the node is then one this process never read, and a stale body of
    /// its lease from before the delete, served after a new process of the
    /// id holds a record, is judged as a first read and frees it.
    GoneDropped,
    /// The unpin window may make a body of an instance this entry already
    /// saw succeeded the newest (the rule before): a predecessor's stale
    /// `fenced` body, read behind for the whole window, is judged as read
    /// and frees its successor's record.
    UnpinsSuperseded,
    /// The unpin window counts from the first behind read however long no
    /// read came since (the rule before), and a superseded instance's body
    /// may be unpinned too, so the gap is what is tested: stale reads before
    /// and after an outage with no reads open the window at once, and a
    /// predecessor's old body is judged as read.
    UnpinAcrossGap,
    /// A fence an operator created over a deleted object (`fenced`, no
    /// instance), held and then replaced by a body of a named instance, is
    /// not kept as superseded (the rule before): once older bodies were
    /// read continuously for the window, it can be unpinned, judged as
    /// read, and free the records the instance that replaced it holds.
    FencesNotSuperseded,
    /// Once the unpin window has passed, the newest held is replaced by the
    /// body read at that moment, not by the newest older body read since
    /// its last confirmation, and reads are never judged by the strict
    /// order ([`refused_against`]) (the rule of 0.10.1 and before); the
    /// window also counts across gaps between behind reads, as before the
    /// continuous run (ADR 0020, amendment of 2026-11-30 (2)): with the run,
    /// no unpin happens on the known seed of the deleted-fence limit, so
    /// the unpin is what this tests ([`ReadFault::RunAcrossGap`] is its
    /// pair with the rule).
    UnpinOntoRead,
    /// The unpin goes onto the body read at that moment, with no strict
    /// order, and the continuous run kept: the rule of 0.10.1 exactly, for
    /// a directed test of what the unpin rule adds over it.
    UnpinOntoReadInRun,
    /// The window counts across gaps between behind reads, as before the
    /// continuous run, with every other rule kept (the unpin onto the
    /// newest older body read, the strict order, the superseded bodies):
    /// the pair of [`ReadFault::UnpinOntoRead`], which shows that the unpin
    /// rule, not the continuous run, holds where that one breaks.
    RunAcrossGap,
}

/// What [`NewestReads::with_report`] calls.
type ReportFn = Box<dyn Fn(&ReadEvent) + Send + Sync>;

/// What [`NewestReads::with_monotonic`] takes.
type MonotonicFn = Box<dyn Fn() -> u64 + Send + Sync>;

#[derive(Debug, Clone)]
struct Newest {
    body: NodeLeaseObject,
    /// The run of reads made to judge a record that returned an older
    /// body, with no read returning this one (or one not older) since:
    /// `None` while it is confirmed.
    behind_run: Option<BehindRun>,
    /// The newest ([`older_than`], or the strict order once `unpinned`) of
    /// the bodies older than `body` read since `body` was last confirmed, by
    /// any read (a judging read that refused it, a heartbeat round, a
    /// listing), none of them superseded: what `body` is replaced by once
    /// the unpin window has passed. `None` once it is confirmed. A run
    /// started again (a gap, an absent answer) keeps it: it was read, and a
    /// newer body read since would have replaced it or confirmed `body`.
    older: Option<NodeLeaseObject>,
    /// Whether an unpin chose the body held, or one of the named bodies it
    /// was replaced by since: reads are then judged by the strict order
    /// ([`refused_against`]), until a newer created fence is held. The
    /// node's live process keeps writing newer bodies, so this outlives the
    /// body the unpin chose.
    unpinned: bool,
    /// Since when (the reader's clock, ms) every answer about this lease
    /// said it is gone (absent, or left out of a listing), with no body
    /// read since: `None` while bodies are read. The entry is kept however
    /// long that lasts ([`NewestReads::gone_at`]): only a test fault drops
    /// it.
    gone_since_ms: Option<u64>,
    /// Every instance this entry saw succeeded, for the life of the process
    /// (one short string each; no bound: a crash-looping node passes any
    /// bound within minutes). An instance is succeeded once a body of
    /// another instance replaced its newest held and that instance was then
    /// read writing again ([`Newest::replace`]). A process of the node that
    /// was succeeded never writes again, so a body naming one of them is a
    /// stale read: behind whatever its date, and never the newest again
    /// ([`NewestReads::behind`]).
    superseded: Vec<String>,
    /// The date of the latest fence an operator created over a deleted
    /// object (`fenced`, no instance) that this entry saw succeeded, as
    /// above. Such a fence names no instance, so its date stands for it:
    /// any created fence dated at or before it is a stale read (an earlier
    /// fence, raised or created again since, is dated before it).
    superseded_fence_ms: Option<u64>,
    /// What a newer body replaced and is not yet succeeded: each instance
    /// (`None`: a created fence) with the date of its newest body held.
    /// Ordered by date as any body until then, so a stale body that replaced
    /// the running process by its date (one never held, dated ahead) is
    /// replaced in turn once the running process's dates pass it, as in
    /// 0.10.0.
    replaced: Vec<(Option<String>, u64)>,
    /// The instances among `replaced` that an unpin displaced (the newest
    /// held replaced by an older body once the window ran). A body of one
    /// dated beyond the reader's clock plus the skew allowed is behind, so
    /// a body dated ahead that was unpinned never comes back at once by its
    /// date; one dated within it is ordered by date, so the running process
    /// takes the entry back at its first current read after an unpin to a
    /// stale body.
    displaced: Vec<String>,
}

/// A run of behind reads of one node's lease, on the table's monotonic
/// clock (ms, [`NewestReads::monotonic_ms`]).
#[derive(Debug, Clone, Copy)]
struct BehindRun {
    /// The first behind read of the run.
    since_ms: u64,
    /// The last behind read of the run.
    last_ms: u64,
}

impl Newest {
    fn new(body: &NodeLeaseObject) -> Self {
        Self {
            body: body.clone(),
            behind_run: None,
            older: None,
            unpinned: false,
            gone_since_ms: None,
            superseded: Vec::new(),
            superseded_fence_ms: None,
            replaced: Vec::new(),
            displaced: Vec::new(),
        }
    }

    /// `body` becomes the newest held: newer by the order of bodies, or
    /// through the unpin window (`unpinned`). What it replaces, if another
    /// instance or a created fence, is remembered as replaced (and, through
    /// the window, as displaced). A `live` body of the instance held, dated
    /// after the body held and `current` on the reader's clock, shows that
    /// instance writing again after it replaced the others: what it
    /// replaced, dated before it, is succeeded from then on.
    fn replace(&mut self, body: &NodeLeaseObject, unpinned: bool, current: bool) {
        let same = body.instance.is_some() && body.instance == self.body.instance;
        if same {
            // Only the holder writing `live` again, dated after the body
            // held, confirms it: a fence or a release of it keeps the date
            // of its last `live` body, and a lagging replica replaying a
            // fenced predecessor serves exactly such a pair.
            if !unpinned
                && current
                && body.state == NodeState::Live
                && body.written_at_ms > self.body.written_at_ms
            {
                let at = body.written_at_ms;
                let mut kept = Vec::new();
                for (id, d) in std::mem::take(&mut self.replaced) {
                    if d >= at {
                        kept.push((id, d));
                        continue;
                    }
                    match id {
                        Some(i) => {
                            self.displaced.retain(|x| *x != i);
                            if !self.superseded.contains(&i) {
                                self.superseded.push(i);
                            }
                        }
                        None => {
                            self.superseded_fence_ms =
                                Some(self.superseded_fence_ms.map_or(d, |m| m.max(d)));
                        }
                    }
                }
                self.replaced = kept;
            }
        } else if self.body.instance.is_some() || created_fence(&self.body) {
            let (id, d) = (self.body.instance.clone(), self.body.written_at_ms);
            match self.replaced.iter_mut().find(|(i, _)| *i == id) {
                Some(entry) => entry.1 = entry.1.max(d),
                None => self.replaced.push((id.clone(), d)),
            }
            if unpinned
                && let Some(i) = id
                && !self.displaced.contains(&i)
            {
                self.displaced.push(i);
            }
        }
        if let Some(i) = &body.instance {
            self.replaced.retain(|(x, _)| x.as_ref() != Some(i));
            self.displaced.retain(|x| x != i);
        }
        // A newer created fence held, by the order of bodies, ends the
        // strict order an unpin started.
        if !unpinned && created_fence(body) {
            self.unpinned = false;
        }
        self.body = body.clone();
    }

    /// `body`, refused at an unpin against the body unpinned onto, is
    /// recorded as replaced (pending), as [`Self::replace`] records the body
    /// it replaces: its instance (`None`: a created fence) with its date,
    /// unless it is of the instance held.
    fn note_replaced(&mut self, body: &NodeLeaseObject) {
        if !(body.instance.is_some() || created_fence(body)) {
            return;
        }
        let id = body.instance.clone();
        if id.is_some() && id == self.body.instance {
            return;
        }
        if id.is_none() && created_fence(&self.body) {
            return;
        }
        let d = body.written_at_ms;
        match self.replaced.iter_mut().find(|(i, _)| *i == id) {
            Some(entry) => entry.1 = entry.1.max(d),
            None => self.replaced.push((id, d)),
        }
    }

    /// A body not refused against the one held was read: confirmed. The
    /// run of behind reads ends, and the older body kept is forgotten.
    fn confirm(&mut self) {
        self.behind_run = None;
        self.older = None;
    }

    /// `body`, not superseded, was read and refused against the one held:
    /// kept to unpin onto if it is the newest such body since the last
    /// confirmation (`strict`: by the strict order, [`refused_against`]).
    fn read_older(&mut self, body: &NodeLeaseObject, window_ms: u64, strict: bool) {
        let replaces = |o: &NodeLeaseObject| {
            if !strict {
                return older_than(o, body, window_ms);
            }
            // In a pair where each is refused against the other (a named
            // body and a created fence dated before it, within the
            // fence's window), the named body is kept.
            refused_against(o, body, window_ms, strict)
                && (!refused_against(body, o, window_ms, strict) || body.instance.is_some())
        };
        if self.older.as_ref().is_none_or(replaces) {
            self.older = Some(body.clone());
        }
    }

    /// Whether `body` names an instance this entry saw succeeded or is a
    /// created fence dated at or before one it saw succeeded (`fences`:
    /// those are counted).
    fn names_superseded(&self, body: &NodeLeaseObject, fences: bool) -> bool {
        match &body.instance {
            Some(i) => self.superseded.contains(i),
            None => {
                fences
                    && created_fence(body)
                    && self
                        .superseded_fence_ms
                        .is_some_and(|m| body.written_at_ms <= m)
            }
        }
    }
}

/// Whether `body` is dated as a current body would be on a reader's clock
/// reading `wall_ms` (unknown: yes): no later than twice the skew allowed
/// after it (the writer's clock and the reader's may each be off by the
/// skew, [`fence_window_ms`]), no earlier than the unpin window before it.
fn current(body: &NodeLeaseObject, wall_ms: Option<u64>, config: &LeaseConfig) -> bool {
    wall_ms.is_none_or(|w| {
        body.written_at_ms <= w.saturating_add(fence_window_ms(config))
            && body
                .written_at_ms
                .saturating_add(config.ttl_ms())
                .saturating_add(config.grace_ms())
                >= w
    })
}

/// Whether `read`, a body of a node's lease, is refused against `held`, the
/// newest body of it this process holds ([`NewestReads`]): if it is older
/// ([`older_than`]), and with `strict`, also if it is a fence an operator
/// created dated before a named body held.
///
/// `older_than` ranks a named body below a created fence unless it is dated
/// twice the skew after it, so that a predecessor's bodies stay older than
/// the fence that ended them. A created fence deleted before its date
/// breaks that premise: the node's next process starts over the absence,
/// and its live bodies may be dated within that window after the fence. A
/// stale read of that fence, ranked above such a live body, would be judged
/// and free the record that process holds. [`NewestReads`] uses the strict
/// order to choose the body to unpin onto, and to judge reads against a
/// body an unpin chose, until a newer created fence replaces it: that is
/// where a reader is known to have been served stale bodies. Refusing there
/// a created fence dated before the named body held narrows that case
/// ([ADR 0020], amendment of 2026-11-30 (4), the reader narrowed). It refuses
/// more, never less: where the fence is in fact the newer (one an older
/// command dated when sent, landing after bodies dated after it), the cost
/// is an unpin window. A body held from a current read keeps `older_than`
/// alone, so such a fence read after it is judged at once, as before.
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
fn refused_against(
    read: &NodeLeaseObject,
    held: &NodeLeaseObject,
    window_ms: u64,
    strict: bool,
) -> bool {
    older_than(read, held, window_ms)
        || (strict
            && created_fence(read)
            && held.instance.is_some()
            && read.written_at_ms < held.written_at_ms)
}

/// The newest body of each node's lease that a process has read, from any
/// of its reads (heartbeat rounds and listings, the reads that judge a
/// record free), shared by every [`Owners`] of the process ([ADR 0020],
/// amendment on lease reads). It moves forward by [`older_than`]. A read
/// made to judge a record free that returns a body older than the one held
/// here is a stale read (the bucket or a cache in front of it serving an
/// earlier version): it is read again, never trusted.
///
/// The newest held is never kept for ever on its date alone: once older
/// bodies have been read continuously for the unpin window (ttl plus grace,
/// given by the caller) with no read returning it (or a body not older)
/// meanwhile, the newest of the older bodies read since it was last
/// confirmed (by a judging read that refused it, a heartbeat round or a
/// listing) replaces it, and the body just read is judged against that one
/// ([ADR 0020], amendment of 2026-11-30 (4), the reader narrowed). The
/// window counts from the first such read, and starts again at a behind
/// read that comes more than ttl after the one before
/// ([`NewestReads::behind`]), so neither an outage with no reads nor stale
/// reads around one open it. A clock that ran ahead or stepped back cannot
/// hold a node's records unfreeable much longer than that while records
/// are judged; at worst, after continuous behind reads for the window, the
/// newest body the window read is judged, never a stale one older than it,
/// and never one of an instance this entry saw succeeded, nor a created
/// fence it saw succeeded (replaced by a body of an instance that was then
/// read writing again): they stay behind for good, whatever their dates.
///
/// This closes a read that goes back behind what the process has seen
/// recently, not a first read that is stale: that needs the ownership
/// record to carry its holder's lease date, which is a format change.
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub struct NewestReads {
    newest: std::sync::Mutex<std::collections::HashMap<String, Newest>>,
    /// Reads found older than the newest held, since the start.
    behind: std::sync::atomic::AtomicU64,
    fault: ReadFault,
    report: Option<ReportFn>,
    /// The origin of [`Self::monotonic_ms`], when no source is given.
    origin: std::time::Instant,
    /// The source of [`Self::monotonic_ms`], if not `origin`.
    monotonic: Option<MonotonicFn>,
}

impl Default for NewestReads {
    fn default() -> Self {
        Self {
            newest: std::sync::Mutex::default(),
            behind: std::sync::atomic::AtomicU64::new(0),
            fault: ReadFault::default(),
            report: None,
            origin: std::time::Instant::now(),
            monotonic: None,
        }
    }
}

impl std::fmt::Debug for NewestReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewestReads")
            .field("newest", &self.newest)
            .field("behind", &self.behind)
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

impl NewestReads {
    /// An empty table.
    pub fn new() -> Self {
        Self::default()
    }

    /// A table with a deliberate fault: for a simulation's broken variant
    /// only.
    pub fn with_fault(fault: ReadFault) -> Self {
        Self {
            fault,
            ..Self::default()
        }
    }

    /// A table that remembers nothing, so every read is trusted (the rule
    /// before the amendment): for a simulation's broken variant only.
    pub fn off() -> Self {
        Self::with_fault(ReadFault::Off)
    }

    /// Calls `report` on every [`ReadEvent`] (counters, logs).
    #[must_use]
    pub fn with_report(mut self, report: impl Fn(&ReadEvent) + Send + Sync + 'static) -> Self {
        self.report = Some(Box::new(report));
        self
    }

    /// Takes [`Self::monotonic_ms`] from `source` (ms, never going back):
    /// for tests and simulations.
    #[must_use]
    pub fn with_monotonic(mut self, source: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        self.monotonic = Some(Box::new(source));
        self
    }

    /// Milliseconds on a clock that never steps (since the table was
    /// made, by default), which times the runs of behind reads
    /// ([`Self::behind`]'s `now_ms`, as [`Owners`] passes it): a reader's
    /// wall clock stepping back or ahead neither delays nor opens the
    /// unpin window.
    pub fn monotonic_ms(&self) -> u64 {
        match &self.monotonic {
            Some(source) => source(),
            None => u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX),
        }
    }

    /// Its fault.
    pub fn fault(&self) -> ReadFault {
        self.fault
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, Newest>> {
        self.newest.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn report(&self, event: ReadEvent) {
        if let Some(report) = &self.report {
            report(&event);
        }
    }

    /// Whether reads are judged by [`refused_against`]'s strict order and
    /// unpinned onto the newest older body read: not with the fault that
    /// keeps the rule of 0.10.1 and before.
    fn strict(&self) -> bool {
        !matches!(
            self.fault,
            ReadFault::UnpinOntoRead | ReadFault::UnpinOntoReadInRun
        )
    }

    /// The window that orders a created fence, as this table applies it.
    fn window_ms(&self, config: &LeaseConfig) -> u64 {
        if self.fault == ReadFault::FenceByDate {
            0
        } else {
            fence_window_ms(config)
        }
    }

    /// Whether `body` names what `held` saw succeeded, as this table
    /// applies it (the broken variants ignore it).
    fn superseded(&self, held: &Newest, body: &NodeLeaseObject) -> bool {
        !matches!(
            self.fault,
            ReadFault::UnpinsSuperseded | ReadFault::UnpinAcrossGap
        ) && held.names_superseded(body, self.fault != ReadFault::FencesNotSuperseded)
    }

    /// Whether `body` may be kept to unpin onto ([`Newest::read_older`]) on a
    /// reader's wall clock reading `wall_ms` (unknown: yes): not a body of a
    /// named instance dated beyond that clock plus twice the skew allowed. A
    /// clock that ran ahead wrote it, and unpinning onto it would hold the
    /// entry on a date no current read reaches, with nothing displaced, as
    /// the body held was; a created fence is dated ahead on purpose, so it
    /// may. The body read at the unpin is unpinned onto instead, as in
    /// 0.10.1 (ADR 0020, amendment of 2026-11-30 (4)).
    fn keepable(&self, body: &NodeLeaseObject, wall_ms: Option<u64>, config: &LeaseConfig) -> bool {
        body.instance.is_none()
            || wall_ms
                .is_none_or(|w| body.written_at_ms <= w.saturating_add(fence_window_ms(config)))
    }

    /// Whether `body` names what an unpin of `held` displaced and is dated
    /// beyond the reader's clock `wall_ms` plus twice the skew allowed, as this
    /// table applies it (the broken variants that ignore the superseded
    /// ignore it too).
    fn displaced_ahead(
        &self,
        held: &Newest,
        body: &NodeLeaseObject,
        wall_ms: Option<u64>,
        config: &LeaseConfig,
    ) -> bool {
        !matches!(
            self.fault,
            ReadFault::UnpinsSuperseded | ReadFault::UnpinAcrossGap
        ) && wall_ms.is_some_and(|w| body.written_at_ms > w.saturating_add(fence_window_ms(config)))
            && body
                .instance
                .as_ref()
                .is_some_and(|i| held.displaced.contains(i))
    }

    /// [`Self::observe_at`], the reader's clock unknown.
    pub fn observe(&self, node: &str, body: &NodeLeaseObject, config: &LeaseConfig) {
        self.observe_at(node, body, None, config);
    }

    /// Notes `body`, just read for node `node` when the reader's wall clock
    /// read `wall_ms`: it becomes the newest held if the one held is older
    /// than it, and confirms the one held unless it is older ([`older_than`],
    /// under the node's lease `config`). An older body is kept as one to
    /// unpin onto ([`Self::behind`]) if it is the newest such body since the
    /// last confirmation; it starts no window. A body naming an instance
    /// this entry saw succeeded does none of these, nor does one of an
    /// instance an unpin displaced dated beyond the reader's clock plus the
    /// skew.
    pub fn observe_at(
        &self,
        node: &str,
        body: &NodeLeaseObject,
        wall_ms: Option<u64>,
        config: &LeaseConfig,
    ) {
        if self.fault == ReadFault::Off {
            return;
        }
        let window_ms = self.window_ms(config);
        let mut newest = self.lock();
        match newest.get_mut(node) {
            Some(held) => {
                // Any body read, older ones too, shows the key is there:
                // the run of absent answers starts again.
                if self.fault != ReadFault::GoneIgnoresOlder {
                    held.gone_since_ms = None;
                }
                if self.superseded(held, body) || self.displaced_ahead(held, body, wall_ms, config)
                {
                    return;
                }
                let strict = self.strict();
                if refused_against(body, &held.body, window_ms, strict && held.unpinned) {
                    if self.keepable(body, wall_ms, config) {
                        held.read_older(body, window_ms, strict);
                    }
                } else {
                    if older_than(&held.body, body, window_ms) {
                        held.replace(body, false, current(body, wall_ms, config));
                    }
                    held.confirm();
                    held.gone_since_ms = None;
                }
            }
            None => {
                newest.insert(node.to_owned(), Newest::new(body));
            }
        }
    }

    /// Whether `body`, just read for node `node` at `now_ms`, is older
    /// than the newest held, and so must not be judged (counted and
    /// reported when it is). If not, it is noted ([`Self::observe`]). Once
    /// older bodies have been read continuously for the unpin window
    /// (`config`'s ttl plus grace), each within ttl of the one before, with
    /// no read confirming the newest held, the newest of the bodies older
    /// than it read since its last confirmation, by any read, replaces it
    /// (reported), and `body` is judged against that one: behind if refused
    /// against it, which starts a run of its own. The reader's wall clock is
    /// unknown here ([`Self::behind_at`]).
    pub fn behind(
        &self,
        node: &str,
        body: &NodeLeaseObject,
        now_ms: u64,
        config: &LeaseConfig,
    ) -> bool {
        self.behind_at(node, body, now_ms, None, config)
    }

    /// [`Self::behind`], with the reader's wall clock `wall_ms`. A body
    /// naming an instance this entry saw succeeded is behind whatever its
    /// date, never replaces the newest, and neither starts nor extends the
    /// run of behind reads; so is one of an instance an unpin displaced
    /// dated beyond the reader's clock plus the skew (ADR 0020, amendment
    /// of 2026-11-30 (3)).
    pub fn behind_at(
        &self,
        node: &str,
        body: &NodeLeaseObject,
        now_ms: u64,
        wall_ms: Option<u64>,
        config: &LeaseConfig,
    ) -> bool {
        if self.fault == ReadFault::Off {
            return false;
        }
        let unpin_ms = config.ttl_ms().saturating_add(config.grace_ms());
        let window_ms = self.window_ms(config);
        let mut newest = self.lock();
        let Some(held) = newest.get_mut(node) else {
            newest.insert(node.to_owned(), Newest::new(body));
            return false;
        };
        // Any body read, older ones too, ends a run of absent answers.
        if self.fault != ReadFault::GoneIgnoresOlder {
            held.gone_since_ms = None;
        }
        // A body of an instance already succeeded is stale however it is
        // dated or however long older bodies were read: checked before the
        // order, so a predecessor's body dated after its successor's (a
        // clock that ran ahead, then was corrected) never becomes the newest
        // again, and before the window, since unpinning it would judge a
        // predecessor's `fenced` or `released` body (or its `live` one)
        // against the records its successor holds.
        // Neither does it start or extend the run of behind reads: a
        // superseded body read through the window, then a body that is only
        // older, would unpin that one at its first read. A body of what an
        // unpin displaced, dated beyond this clock plus the skew, is held
        // back the same way.
        if self.superseded(held, body) || self.displaced_ahead(held, body, wall_ms, config) {
            let (held_ms, read_ms) = (held.body.written_at_ms, body.written_at_ms);
            drop(newest);
            self.behind
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.report(ReadEvent::Behind {
                node: node.to_owned(),
                held_ms,
                read_ms,
            });
            return true;
        }
        let strict = self.strict();
        if !refused_against(body, &held.body, window_ms, strict && held.unpinned) {
            held.gone_since_ms = None;
            if older_than(&held.body, body, window_ms) {
                held.replace(body, false, current(body, wall_ms, config));
            }
            held.confirm();
            return false;
        }
        if self.keepable(body, wall_ms, config) {
            held.read_older(body, window_ms, strict);
        }
        // The first behind read starts the window. `now_ms` is monotonic
        // as `Owners` passes it ([`Self::monotonic_ms`]), so neither a
        // reader's wall clock stepping back nor one jumping ahead moves the
        // run; a time that went back anyway starts it again now. So does a
        // behind read
        // more than ttl after the one before: the run must be continuous.
        // The window so opens only on at least three behind read times
        // (two, exactly ttl apart, with a grace of 0), none more than ttl
        // after the one before, spanning ttl plus grace: stale reads on
        // either side of an outage longer than ttl (seed 10239 of the
        // stale-reads simulation) never open it. ttl is a heuristic on how
        // dense the reads must be, not a bound a succession cannot fit in:
        // a start check over an ended body already ttl plus grace old
        // returns after one more read, so a restart and its acquire fit in
        // a second or two, and behind reads at 0, 10 and 15 s (at the
        // defaults) can straddle one (ADR 0020, amendment of 2026-11-30
        // (2), what it does not close). A reader that wants the record
        // judges it again far more often than every ttl (a waiter asks
        // again within a second), so a body dated ahead still unpins after
        // the window.
        let gap_ms = config.ttl_ms();
        let run = match held.behind_run {
            Some(run)
                if run.since_ms <= now_ms
                    && (matches!(
                        self.fault,
                        ReadFault::UnpinAcrossGap
                            | ReadFault::AbsentKeepsWindow
                            | ReadFault::UnpinOntoRead
                            | ReadFault::RunAcrossGap
                    ) || (run.last_ms <= now_ms && now_ms - run.last_ms <= gap_ms)) =>
            {
                BehindRun {
                    since_ms: run.since_ms,
                    last_ms: now_ms,
                }
            }
            _ => BehindRun {
                since_ms: now_ms,
                last_ms: now_ms,
            },
        };
        held.behind_run = Some(run);
        let mut unpinned = None;
        let mut refused_at_unpin = false;
        if now_ms - run.since_ms >= unpin_ms {
            // Unpinned onto the newest older body read since the last
            // confirmation, not onto whichever body this read returned: a
            // stale body older than one read meanwhile stays behind (ADR
            // 0020, amendment of 2026-11-30 (4), the reader narrowed). The
            // body kept was not superseded when read, and an instance is
            // superseded only at a read that confirms the newest held,
            // which forgets it; checked again all the same, as a body
            // displaced and dated ahead is judged on the clock of now. Such
            // a body is never unpinned onto: this read's is, as before.
            // So is a named body dated beyond the reader's clock plus the
            // skew (one kept while the clock was further ahead).
            let onto = match held.older.take() {
                Some(older)
                    if strict
                        && !self.superseded(held, &older)
                        && !self.displaced_ahead(held, &older, wall_ms, config)
                        && self.keepable(&older, wall_ms, config) =>
                {
                    older
                }
                _ => body.clone(),
            };
            unpinned = Some(ReadEvent::Unpinned {
                node: node.to_owned(),
                held_ms: held.body.written_at_ms,
                read_ms: onto.written_at_ms,
                held_created: created_fence(&held.body),
                read_created: created_fence(&onto),
            });
            held.replace(&onto, true, false);
            held.unpinned = strict;
            held.behind_run = None;
            // The body read is recorded as what the unpin replaced, as if it
            // had been held and then replaced, as 0.10.1 would have held it:
            // once the instance unpinned onto is read writing again, after
            // it, it is superseded.
            held.note_replaced(body);
            refused_at_unpin = refused_against(body, &held.body, window_ms, strict);
            if refused_at_unpin {
                // Refused again, against the body unpinned onto: a run of
                // its own starts, unless it is now of what this unpin
                // displaced and dated ahead (behind, and it touches no run,
                // as in 0.10.1). Only that read is kept to unpin onto next,
                // if it may be: a reader that reads nothing newer for that
                // whole window judges it then (the limit the rule keeps).
                if !self.displaced_ahead(held, body, wall_ms, config) {
                    held.behind_run = Some(BehindRun {
                        since_ms: now_ms,
                        last_ms: now_ms,
                    });
                    if self.keepable(body, wall_ms, config) {
                        held.older = Some(body.clone());
                    }
                }
            }
        }
        let still_behind = held.behind_run.is_some() || refused_at_unpin;
        let (held_ms, read_ms) = (held.body.written_at_ms, body.written_at_ms);
        drop(newest);
        if let Some(event) = unpinned {
            self.report(event);
        }
        if !still_behind {
            return false;
        }
        self.behind
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.report(ReadEvent::Behind {
            node: node.to_owned(),
            held_ms,
            read_ms,
        });
        true
    }

    /// Notes that a read made to judge a record found node `node`'s lease
    /// absent: a current answer, so the newest held is not merely pinned by
    /// its date, and the unpin window starts again. Stale bodies of a
    /// deleted lease, read between such answers, never replace it.
    pub fn absent(&self, node: &str) {
        if matches!(self.fault, ReadFault::Off | ReadFault::AbsentKeepsWindow) {
            return;
        }
        if let Some(held) = self.lock().get_mut(node) {
            held.behind_run = None;
        }
    }

    /// [`Self::absent`] at `now_ms` (this process's clock), from any read
    /// that found node `node`'s lease gone: a judging read, or a heartbeat
    /// round's read by key. An entry every answer said gone for the unpin
    /// window (`config`'s ttl plus grace), with no body read in between
    /// (any body, an older one too, and any listing that shows the key,
    /// starts the run again), is kept, not dropped: stale bodies of the
    /// deleted lease older than the one held stay behind, as for any entry
    /// held, also once a new process of the id writes it again and holds
    /// records (the same body as the one held is not behind: ADR 0020,
    /// amendment of 2026-11-30, what it does not close). Dropping
    /// it would make such a body a first read, judged as read: a lease
    /// deleted out of band (by an operator, or a delete that landed late)
    /// and absent for the window, then a restart that acquires, then the
    /// predecessor's `live` body served stale, freed the new holder's
    /// record (two owners). No entry is ever dropped, the rule of 0.9.2:
    /// the table keeps one entry per node id this process ever read (a
    /// bound on gone entries would reopen this for an id that restarts
    /// once more ids than the bound were removed).
    pub fn gone_at(&self, node: &str, now_ms: u64, config: &LeaseConfig) {
        if self.fault == ReadFault::Off {
            return;
        }
        let window = config.ttl_ms().saturating_add(config.grace_ms());
        let mut newest = self.lock();
        let Some(held) = newest.get_mut(node) else {
            return;
        };
        if self.fault != ReadFault::AbsentKeepsWindow {
            held.behind_run = None;
        }
        // A clock that stepped back starts it again now.
        let since = match held.gone_since_ms {
            Some(since) if since <= now_ms => since,
            _ => now_ms,
        };
        held.gone_since_ms = Some(since);
        if now_ms - since >= window
            && matches!(
                self.fault,
                ReadFault::GoneIgnoresOlder | ReadFault::GoneDropped
            )
        {
            newest.remove(node);
        }
    }

    /// A listing of every node lease made at `now_ms`: each node held here
    /// that `listed` leaves out is gone ([`Self::gone_at`]); one it shows
    /// is there, whatever body the listing read.
    pub fn listed(&self, listed: impl Fn(&str) -> bool, now_ms: u64, config: &LeaseConfig) {
        let missing: Vec<String> = {
            let mut newest = self.lock();
            let mut missing = Vec::new();
            for (node, held) in newest.iter_mut() {
                if listed(node) {
                    held.gone_since_ms = None;
                } else {
                    missing.push(node.clone());
                }
            }
            missing
        };
        for node in missing {
            self.gone_at(&node, now_ms, config);
        }
    }

    /// How many nodes it holds a body for.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether it holds no body.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// Reports that every read of one judgement of node `node` was behind.
    fn exhausted(&self, node: &str) {
        self.report(ReadEvent::Exhausted {
            node: node.to_owned(),
        });
    }

    /// The newest body held for node `node`.
    pub fn newest(&self, node: &str) -> Option<NodeLeaseObject> {
        self.lock().get(node).map(|n| n.body.clone())
    }

    /// How many reads were found older than the newest held, since the
    /// start.
    pub fn behind_count(&self) -> u64 {
        self.behind.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// A read of a node's lease made to judge a record, as
/// [`Owners`] makes it.
enum LeaseRead {
    /// The lease as read (`None`: absent, or in a format that frees
    /// nothing), never older than the newest this process read.
    Read(Option<NodeLeaseObject>),
    /// No answer.
    Unknown,
    /// Every read older than one the process read before.
    Stale,
}

/// Why a node lease write did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeLeaseError {
    /// Another writer replaced the object (fenced, released, another
    /// instance, or deleted), as the re-read found it: drop every hold and
    /// exit.
    Lost(LostCause),
    /// No answer: the lease stays valid until it runs out; keep writing.
    Unavailable(String),
}

/// What a node found over its lease when a write's condition failed and
/// the object did not show this process live: why its lease was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostCause {
    /// Fenced, by a peer or an operator (`wasmkeep cluster fence`).
    Fenced,
    /// Written `released`, not by this process's own clean stop.
    Released,
    /// Live under another process with this node id: a twin.
    OtherProcess,
    /// The object is gone.
    Deleted,
    /// Something this version cannot read.
    Unreadable,
    /// The mark of a `wasmkeep cluster forget` ([`forgotten`]): the
    /// object is being removed.
    Forgotten,
    /// This process holds no lease to write: never started, or released.
    NotHeld,
}

impl LostCause {
    /// From an object read over a node's lease that does not show its
    /// process live (`None`: absent). A `released` object is taken as
    /// another process's: a process's own release ends its writes.
    pub fn of(body: Option<&[u8]>) -> Self {
        let Some(body) = body else {
            return Self::Deleted;
        };
        if forgotten(body).is_some() {
            return Self::Forgotten;
        }
        match NodeLeaseObject::decode(body) {
            Some(o) => match o.state {
                NodeState::Fenced => Self::Fenced,
                NodeState::Released => Self::Released,
                NodeState::Live => Self::OtherProcess,
            },
            None => Self::Unreadable,
        }
    }
}

/// This node's lease.
#[derive(Debug)]
pub struct NodeLease<B, C> {
    bucket: B,
    clock: C,
    key: String,
    instance: String,
    config: LeaseConfig,
    /// The version and `written_at` of the last acknowledged (or adopted)
    /// `live` write.
    last: Option<(Version, u64)>,
    /// Written after the three lease lines (see [`tail`]).
    payload: Vec<u8>,
}

impl<B: Bucket, C: Clock> NodeLease<B, C> {
    /// The lease at `key` (`nodes/<id>`), for the process `instance`.
    pub fn new(
        bucket: B,
        clock: C,
        key: impl Into<String>,
        instance: impl Into<String>,
        config: LeaseConfig,
    ) -> Self {
        Self {
            bucket,
            clock,
            key: key.into(),
            instance: instance.into(),
            config,
            last: None,
            payload: Vec::new(),
        }
    }

    /// What the next writes carry after the three lease lines: the
    /// heartbeat's fields, as `membership` encodes them.
    pub fn set_payload(&mut self, payload: Vec<u8>) {
        self.payload = payload;
    }

    /// This process's instance token.
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// The node's clock.
    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Until when (this node's clock) it may act as owner; `None` before
    /// its first acknowledged write.
    pub fn valid_until_ms(&self) -> Option<u64> {
        self.last.as_ref().map(|(_, at)| {
            at.saturating_add(self.config.ttl_ms())
                .saturating_sub(self.config.safety_ms())
        })
    }

    /// The `written_at` of the last acknowledged (or adopted) `live` write,
    /// which its validity counts from; `None` before the first.
    pub fn written_at_ms(&self) -> Option<u64> {
        self.last.as_ref().map(|(_, at)| *at)
    }

    /// Whether it may act as owner now.
    pub fn is_valid(&self) -> bool {
        self.valid_until_ms()
            .is_some_and(|until| self.clock.now_ms() < until)
    }

    fn live(&self, sent: u64) -> Vec<u8> {
        NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(self.instance.clone()),
            written_at_ms: sent,
        }
        .encode_with(&self.payload)
    }

    /// The first write after the start check: create the object, or
    /// replace the one the check read last (`expected`). A lost reply is
    /// resolved by the re-read rule of [`NodeLease::renew`].
    pub async fn start(&mut self, expected: Option<&Version>) -> Result<(), NodeLeaseError> {
        let sent = self.clock.now_ms();
        let written = match expected {
            None => self.bucket.create(&self.key, self.live(sent)).await,
            Some(v) => self.bucket.replace(&self.key, self.live(sent), v).await,
        };
        self.settle(sent, written).await
    }

    /// The periodic write, `If-Match` on the last acknowledged version.
    pub async fn renew(&mut self) -> Result<(), NodeLeaseError> {
        let Some((version, _)) = self.last.clone() else {
            return Err(NodeLeaseError::Lost(LostCause::NotHeld));
        };
        let sent = self.clock.now_ms();
        let written = self
            .bucket
            .replace(&self.key, self.live(sent), &version)
            .await;
        self.settle(sent, written).await
    }

    /// Records a write's outcome. A conflict is not proof of a fence: a
    /// write whose reply was lost may have landed. Re-read once; the
    /// object `live` and naming this instance is this node's own write:
    /// adopt its version and stored `written_at`.
    async fn settle(
        &mut self,
        sent: u64,
        written: Result<Version, BucketError>,
    ) -> Result<(), NodeLeaseError> {
        match written {
            Ok(version) => {
                self.last = Some((version, sent));
                Ok(())
            }
            Err(BucketError::Unavailable(e)) => Err(NodeLeaseError::Unavailable(e)),
            Err(BucketError::Conflict) => match self.bucket.get(&self.key).await {
                Ok(Some((body, version))) => match NodeLeaseObject::decode(&body) {
                    Some(o)
                        if o.state == NodeState::Live
                            && o.instance.as_deref() == Some(self.instance.as_str()) =>
                    {
                        // Only a write newer than the one held is progress.
                        // Otherwise the next write is conditioned on what
                        // is stored, the validity stays the held one's, and
                        // this counts as a failed write (tried again soon,
                        // not at once).
                        if let Some((held, at)) = &self.last
                            && (version == *held || o.written_at_ms <= *at)
                        {
                            let at = *at;
                            self.last = Some((version, at));
                            return Err(NodeLeaseError::Unavailable(
                                "the write found was not newer than the one held".into(),
                            ));
                        }
                        self.last = Some((version, o.written_at_ms));
                        Ok(())
                    }
                    _ => {
                        self.last = None;
                        Err(NodeLeaseError::Lost(LostCause::of(Some(&body))))
                    }
                },
                Ok(None) => {
                    self.last = None;
                    Err(NodeLeaseError::Lost(LostCause::of(None)))
                }
                Err(BucketError::Unavailable(e)) => Err(NodeLeaseError::Unavailable(e)),
                Err(BucketError::Conflict) => Err(NodeLeaseError::Unavailable("conflict".into())),
            },
        }
    }

    /// A clean stop's last write, after the node made itself locally
    /// invalid: `released`, keeping the last `written_at`. `Ok` once the
    /// object no longer holds this instance live (released here, or fenced).
    pub async fn release(&mut self) -> Result<(), NodeLeaseError> {
        for _ in 0..2 {
            let Some((version, at)) = self.last.clone() else {
                return Ok(());
            };
            let body = NodeLeaseObject {
                state: NodeState::Released,
                instance: Some(self.instance.clone()),
                written_at_ms: at,
            }
            .encode_with(&self.payload);
            match self.bucket.replace(&self.key, body, &version).await {
                Ok(_) => {
                    self.last = None;
                    return Ok(());
                }
                Err(BucketError::Unavailable(e)) => return Err(NodeLeaseError::Unavailable(e)),
                Err(BucketError::Conflict) => {
                    // Our own live write landed after all: adopt and retry.
                    // Fenced, released or replaced already frees the
                    // records; no answer to the re-read proves nothing.
                    let at = self.clock.now_ms();
                    match self.settle(at, Err(BucketError::Conflict)).await {
                        Ok(()) => {}
                        Err(NodeLeaseError::Lost(_)) => {
                            self.last = None;
                            return Ok(());
                        }
                        // This process's own write, no newer than the one
                        // held: its version was taken, so the release is
                        // tried again over it (no progress matters only to
                        // a renewal's validity).
                        Err(NodeLeaseError::Unavailable(_))
                            if self.last.as_ref().is_some_and(|(v, _)| *v != version) => {}
                        Err(e @ NodeLeaseError::Unavailable(_)) => return Err(e),
                    }
                }
            }
        }
        Err(NodeLeaseError::Unavailable(
            "released twice in conflict".into(),
        ))
    }
}

/// When a node lease is renewed ([ADR 0020], section 5, amendment of
/// 2026-11-27): a spacing and an attempt of a quarter of `ttl - safety`
/// each (2 s at the defaults), so that after one renewal that times out
/// another fits whole before the lease runs out, with a quarter to spare:
/// `spacing + 2 * attempt < ttl - safety`.
///
/// The next renewal is due a spacing after the `written_at` of the last
/// acknowledged write, the date its validity counts from: after a write
/// acknowledged at `t`, at `t + spacing`, and not a spacing after the last
/// send, which after a timeout left the retry less than one attempt
/// before the end. A conflict that adopted this process's own write that
/// landed late keeps that write's (older) date, so the next one is due at
/// once. A failed renewal is followed at once once its attempt ended (a
/// timeout), and a quarter of a spacing after its send otherwise (a quick
/// error), never in a tighter loop.
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Renewals {
    /// Between an acknowledged write's date and the next send (ms).
    pub spacing_ms: u64,
    /// How long one write may take (ms).
    pub attempt_ms: u64,
}

impl Renewals {
    /// For `config`, with heartbeats every `heartbeat_ms`: the spacing is
    /// at most a heartbeat period.
    pub fn new(config: &LeaseConfig, heartbeat_ms: u64) -> Self {
        let quarter = config.ttl_ms().saturating_sub(config.safety_ms()) / 4;
        Self {
            spacing_ms: quarter.min(heartbeat_ms).max(1),
            attempt_ms: quarter.max(1),
        }
    }

    /// How long the renewal sent at `now_ms` may take, the lease valid
    /// until `valid_until_ms` (`None`: before the first write): the
    /// attempt, or, for the last one that fits before the lease runs out
    /// (no whole attempt left after it), the rest of the validity. That
    /// last write may then take longer than a quarter without being cut,
    /// since no other write could land in time anyway.
    pub fn attempt_for(&self, valid_until_ms: Option<u64>, now_ms: u64) -> u64 {
        let Some(until) = valid_until_ms else {
            return self.attempt_ms;
        };
        let left = until.saturating_sub(now_ms);
        if left.saturating_sub(self.attempt_ms) < self.attempt_ms {
            left.max(self.attempt_ms)
        } else {
            self.attempt_ms
        }
    }

    /// When (the lease's clock, ms) the next renewal is sent, after one
    /// sent at `sent_ms` ended at `now_ms`, `failed` or not, leaving the
    /// last acknowledged write dated `written_at_ms`. Never more than a
    /// spacing from `now_ms`: a clock stepped back since those dates
    /// does not hold the next renewal back.
    pub fn next_ms(
        &self,
        written_at_ms: Option<u64>,
        sent_ms: u64,
        now_ms: u64,
        failed: bool,
    ) -> u64 {
        let due = match written_at_ms {
            Some(at) if !failed => at.saturating_add(self.spacing_ms),
            _ => sent_ms.saturating_add((self.spacing_ms / 4).max(1)),
        };
        due.max(now_ms).min(now_ms.saturating_add(self.spacing_ms))
    }
}

/// What a fence attempt found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fence {
    /// The fence landed.
    Fenced,
    /// The node wrote since it was watched, or is not stale yet: alive.
    Alive,
    /// The object is already not live (fenced or released), or absent.
    NotLive,
    /// No answer.
    Unavailable,
}

/// Fences the node at `key` if its object, read once here, still shows the
/// watched `instance` and `written_at` and is stale on this node's clock.
/// The caller holds a valid node lease and has watched that object
/// unchanged for a lease period plus one attempt timeout. The decision and
/// the condition come from the same read.
pub async fn fence<B: Bucket, C: Clock>(
    bucket: &B,
    clock: &C,
    config: &LeaseConfig,
    key: &str,
    watched_instance: &str,
    watched_written_at_ms: u64,
) -> Fence {
    let (body, version) = match bucket.get(key).await {
        Ok(Some(found)) => found,
        Ok(None) => return Fence::NotLive,
        Err(_) => return Fence::Unavailable,
    };
    let Some(o) = NodeLeaseObject::decode(&body) else {
        return Fence::NotLive;
    };
    if o.state != NodeState::Live {
        return Fence::NotLive;
    }
    if o.instance.as_deref() != Some(watched_instance) || o.written_at_ms != watched_written_at_ms {
        return Fence::Alive;
    }
    let stale_at = o
        .written_at_ms
        .saturating_add(config.ttl_ms())
        .saturating_add(config.grace_ms());
    if clock.now_ms() <= stale_at {
        return Fence::Alive;
    }
    // Only the state changes: the node's payload stays as it wrote it.
    let fenced = NodeLeaseObject {
        state: NodeState::Fenced,
        ..o
    }
    .encode_with(tail(&body));
    match bucket.replace(key, fenced, &version).await {
        Ok(_) => Fence::Fenced,
        Err(BucketError::Conflict) => Fence::Alive,
        Err(BucketError::Unavailable(_)) => Fence::Unavailable,
    }
}

/// What `wasmkeep cluster fence` did (ADR 0020, section 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorFence {
    /// Fenced: the node's process stops at its next write, and records
    /// naming it are free once `written_at + ttl + grace` has passed on the
    /// reader's clock. `created` if there was no object (none written by
    /// any process: `written_at` is the operator's clock, dated ahead).
    Fenced {
        /// The kept (or, if created, the operator's, dated ahead)
        /// `written_at`.
        written_at_ms: u64,
        /// The process the fence names, if any.
        instance: Option<String>,
        /// Whether the object was absent and the fence created.
        created: bool,
    },
    /// Already not live: fenced or released before; nothing written.
    NotLive {
        /// Its state.
        state: NodeState,
        /// Its kept `written_at`.
        written_at_ms: u64,
    },
    /// An unreadable object: refused; stop its writer before using
    /// `cluster forget` to remove it by key.
    Unreadable,
    /// The mark of a `cluster forget` that did not finish ([`forgotten`]):
    /// refused, since only that command writes over its mark. The lease
    /// it replaced was released, so nothing is held under that id.
    Forgotten,
}

/// How long the create of [`operator_fence`] may take before it is given
/// up, by default (ms): its caller's timer ([ADR 0020], amendment of
/// 2026-11-28).
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub const OPERATOR_FENCE_BOUND_MS: u64 = 10_000;

/// How far ahead of the operator's clock [`operator_fence`] dates a fence it
/// creates, by default (ms): its bound ([`OPERATOR_FENCE_BOUND_MS`]) plus
/// as long as a write the bucket client gave up on may still take to land
/// ([`UNRESOLVED_WAIT_MS`]), 40 s. A create can land over a later absence
/// than the one it was sent for (`If-None-Match: *` cannot tell them
/// apart); dated this far ahead, it is dated after every body written
/// before it lands ([ADR 0020], amendment of 2026-11-28).
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub const CREATED_FENCE_AHEAD_MS: u64 = OPERATOR_FENCE_BOUND_MS + UNRESOLVED_WAIT_MS;

/// How [`operator_fence`] bounds and dates a fence it creates: the date
/// ahead and the timer that gives the create up come together, so that a
/// create lands, if at all, before its date.
pub struct FenceCreate<F> {
    bound_ms: Option<u64>,
    ahead_ms: u64,
    timer: F,
}

impl<F, T> FenceCreate<F>
where
    F: FnMut(u64) -> T,
    T: std::future::Future<Output = ()>,
{
    /// The create given up `bound_ms` after it is sent, by `timer(bound_ms)`
    /// (a sleep of that long), and dated that bound plus
    /// [`UNRESOLVED_WAIT_MS`] ahead: [`CREATED_FENCE_AHEAD_MS`] with
    /// [`OPERATOR_FENCE_BOUND_MS`].
    pub fn bounded(bound_ms: u64, timer: F) -> Self {
        Self {
            bound_ms: Some(bound_ms),
            ahead_ms: bound_ms.saturating_add(UNRESOLVED_WAIT_MS),
            timer,
        }
    }
}

/// The longest single sleep of [`give_up_after`] (ms): how late past its
/// bound, on the wall clock, it ends after the machine resumes from a
/// suspend.
pub const GIVE_UP_STEP_MS: u64 = 100;

/// A timer for [`FenceCreate::bounded`] that ends once `bound_ms` has
/// passed by either clock: `sleep` (a monotonic sleep, such as
/// `tokio::time::sleep`), or `clock` (the wall clock), read when this is
/// called, so before the clock that dates the fence. A monotonic sleep
/// does not advance while the machine is suspended, so alone it would let
/// a process resumed past the fence's date keep a create in flight, and a
/// retry of it sent then could land after that date. It sleeps in steps of
/// at most [`GIVE_UP_STEP_MS`] and reads the wall clock after each, so it
/// ends within a step of the resume ([ADR 0020], amendment of 2026-11-30
/// (4), a suspend). A wall clock stepped back leaves the monotonic bound, the
/// sum of its steps.
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub fn give_up_after<C, S, T>(
    bound_ms: u64,
    clock: C,
    mut sleep: S,
) -> impl std::future::Future<Output = ()>
where
    C: Clock,
    S: FnMut(u64) -> T,
    T: std::future::Future<Output = ()>,
{
    let end_ms = clock.now_ms().saturating_add(bound_ms);
    async move {
        let mut slept = 0;
        while slept < bound_ms {
            let left = end_ms.saturating_sub(clock.now_ms());
            if left == 0 {
                return;
            }
            let step = (bound_ms - slept).min(left).min(GIVE_UP_STEP_MS);
            sleep(step).await;
            slept += step;
        }
    }
}

impl FenceCreate<fn(u64) -> std::future::Pending<()>> {
    /// Not given up here: the bucket client bounds each create itself, and
    /// `ahead_ms` covers that bound plus the time a create given up on may
    /// still take to land (a simulated bucket's), or a fence is meant to be
    /// dated when sent (a broken variant, or a fence over an object that is
    /// there).
    pub fn by_client(ahead_ms: u64) -> Self {
        Self {
            bound_ms: None,
            ahead_ms,
            timer: |_| std::future::pending(),
        }
    }
}

impl<F> std::fmt::Debug for FenceCreate<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FenceCreate")
            .field("bound_ms", &self.bound_ms)
            .field("ahead_ms", &self.ahead_ms)
            .finish_non_exhaustive()
    }
}

impl<F> FenceCreate<F> {
    /// How far ahead of the operator's clock a created fence is dated (ms).
    pub fn ahead_ms(&self) -> u64 {
        self.ahead_ms
    }
}

/// An operator's fence of the node lease at `key`, without the watch a peer
/// needs (the time bound alone keeps it safe): over the current object,
/// `If-Match` on the version read, keeping its `written_at` and fields; if
/// the object is absent, created (`If-None-Match: *`) with no instance and
/// `written_at` set to this clock plus `create`'s date ahead. A failed
/// condition reads again, a few times.
///
/// Only the create is bounded: its timer starts before the clock that
/// dates it is read, and the date is ahead by at least that bound plus the
/// time a write given up on may still take to land ([`FenceCreate`]). A
/// create then lands, if at all, before its date, whatever absence it
/// lands over ([ADR 0020], amendment of 2026-11-28). A fence over an object
/// that is there waits for the bucket client as before. The date is never
/// moved back: a reader that read it may be served it again later.
///
/// # Errors
/// A bucket error, or `Unavailable` once the create was given up: a fence
/// may have been created, and running the call again finds it (`NotLive`).
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub async fn operator_fence<B, C, F, T>(
    bucket: &B,
    clock: &C,
    key: &str,
    mut create: FenceCreate<F>,
) -> Result<OperatorFence, BucketError>
where
    B: Bucket,
    C: Clock,
    F: FnMut(u64) -> T,
    T: std::future::Future<Output = ()>,
{
    let mut last = BucketError::Conflict;
    for _ in 0..3 {
        let (written, outcome) = match bucket.get(key).await? {
            None => {
                let give_up = (create.timer)(create.bound_ms.unwrap_or(0));
                let at = clock.now_ms().saturating_add(create.ahead_ms);
                let fence = NodeLeaseObject {
                    state: NodeState::Fenced,
                    instance: None,
                    written_at_ms: at,
                };
                let created = before(bucket.create(key, fence.encode()), give_up)
                    .await
                    .unwrap_or_else(|| {
                        Err(BucketError::Unavailable(
                            "the fence's create was given up; it may have landed".into(),
                        ))
                    });
                (
                    created,
                    OperatorFence::Fenced {
                        written_at_ms: at,
                        instance: None,
                        created: true,
                    },
                )
            }
            Some((body, version)) => {
                if forgotten(&body).is_some() {
                    return Ok(OperatorFence::Forgotten);
                }
                let Some(o) = NodeLeaseObject::decode(&body) else {
                    return Ok(OperatorFence::Unreadable);
                };
                if o.state != NodeState::Live {
                    return Ok(OperatorFence::NotLive {
                        state: o.state,
                        written_at_ms: o.written_at_ms,
                    });
                }
                let outcome = OperatorFence::Fenced {
                    written_at_ms: o.written_at_ms,
                    instance: o.instance.clone(),
                    created: false,
                };
                let fenced = NodeLeaseObject {
                    state: NodeState::Fenced,
                    ..o
                }
                .encode_with(tail(&body));
                (bucket.replace(key, fenced, &version).await, outcome)
            }
        };
        match written {
            Ok(_) => return Ok(outcome),
            Err(e @ BucketError::Conflict) => last = e,
            Err(e) => return Err(e),
        }
    }
    Err(last)
}

/// Moves the `written_at` of a fence the operator created (no instance) up
/// to `at_ms` if it is earlier: a later `written_at` only frees the node's
/// records later, so this is always safe, and it guards against an
/// operator's clock running behind (`cluster fence` passes the bucket's own
/// time for the write). `Ok(true)` if it was moved.
pub async fn raise_created_fence<B: Bucket>(
    bucket: &B,
    key: &str,
    at_ms: u64,
) -> Result<bool, BucketError> {
    let Some((body, version)) = bucket.get(key).await? else {
        return Ok(false);
    };
    match NodeLeaseObject::decode(&body) {
        Some(o)
            if o.state == NodeState::Fenced && o.instance.is_none() && o.written_at_ms < at_ms =>
        {
            let raised = NodeLeaseObject {
                written_at_ms: at_ms,
                ..o
            }
            .encode_with(tail(&body));
            bucket.replace(key, raised, &version).await.map(|_| true)
        }
        _ => Ok(false),
    }
}

/// The bucket's time when it last wrote an object, by its last-modified
/// time `modified_ms`: that time plus a second (its resolution) and the
/// skew allowed. What a created fence is raised to ([`raise_created_fence`]).
pub fn bucket_time_ms(modified_ms: u64, config: &LeaseConfig) -> u64 {
    modified_ms
        .saturating_add(1_000)
        .saturating_add(config.max_skew_ms())
}

/// At most how far behind the bucket's clock the operator's clock was when
/// it dated a fence it created, if that is more than the skew allowed:
/// `written_at_ms` less the date ahead `ahead_ms` is the operator's clock
/// then, and `modified_ms` the fence's last-modified time (whole seconds,
/// so the landing is less than a second after it). Detected when the
/// last-modified time alone is more than the skew after the clock read;
/// the figure, that time plus the second less the clock read, is an upper
/// bound, which also counts the time the create took to land. A clock
/// behind by X shortens the fence's protection (its date past its landing)
/// by X until a confirmed create raises it to the bucket's time, which
/// happens only once X passes the date ahead less a second and the skew
/// ([ADR 0020], amendment of 2026-11-30 (4), an operator's clock behind).
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub fn operator_clock_behind_ms(
    written_at_ms: u64,
    ahead_ms: u64,
    modified_ms: u64,
    config: &LeaseConfig,
) -> Option<u64> {
    let read = written_at_ms.saturating_sub(ahead_ms);
    (modified_ms.saturating_sub(read) > config.max_skew_ms())
        .then(|| modified_ms.saturating_add(1_000).saturating_sub(read))
}

/// When a node may try to fence another (ADR 0020, section 2): only while
/// its own lease is valid, and only after it has seen the other's object
/// unchanged (the same instance and `written_at`, read from the heartbeat
/// listing's bodies) for a lease period plus one attempt timeout, counted
/// also from its own first valid moment after any lapse, so that after a
/// bucket outage every node renews before it judges the others. The fence
/// itself is decided on one fresh read ([`fence`]); this only says when to
/// make that read. Times are this node's, in ms; only differences matter.
#[derive(Debug, Clone)]
pub struct FenceWatch {
    window_ms: u64,
    /// A lease's ttl plus grace: `fence` refuses an object younger than
    /// that, so the watch never reports one ready before.
    stale_ms: u64,
    /// Since when this node's lease has been valid without a lapse.
    valid_since_ms: Option<u64>,
    /// The lease's validity as last told.
    valid_until_ms: Option<u64>,
    /// Per watched node: (instance, `written_at`, first seen at).
    watching: std::collections::HashMap<String, (String, u64, u64)>,
}

impl FenceWatch {
    /// A watch of `ttl / 3` (the lease period) plus `attempt_timeout_ms`.
    pub fn new(config: &LeaseConfig, attempt_timeout_ms: u64) -> Self {
        Self {
            window_ms: (config.ttl_ms() / 3).saturating_add(attempt_timeout_ms),
            stale_ms: config.ttl_ms().saturating_add(config.grace_ms()),
            valid_since_ms: None,
            valid_until_ms: None,
            watching: std::collections::HashMap::new(),
        }
    }

    /// This node's own lease at `now_ms`: its [`NodeLease::valid_until_ms`],
    /// on the same clock; call it on every tick. A lapse restarts the wait,
    /// including one that began and ended between two calls: a validity
    /// seen only once the previous one had run out counts as regained now
    /// (the acknowledgement may have come a little earlier; counting from
    /// now only waits longer).
    pub fn own_lease(&mut self, valid_until_ms: Option<u64>, now_ms: u64) {
        let valid = valid_until_ms.is_some_and(|until| now_ms < until);
        let lapsed = self.valid_until_ms.is_none_or(|before| now_ms >= before);
        if !valid {
            self.valid_since_ms = None;
        } else if lapsed || self.valid_since_ms.is_none() {
            self.valid_since_ms = Some(now_ms);
        }
        self.valid_until_ms = valid_until_ms;
    }

    /// `node`'s object was seen `live`, naming `instance`, written at
    /// `written_at_ms`. `true` once it may be fenced now (watched for the
    /// window, and older than ttl plus grace on this clock): the caller then
    /// calls [`fence`] with these values, and the watch of that node starts
    /// over whatever the outcome.
    pub fn observe(&mut self, node: &str, instance: &str, written_at_ms: u64, now_ms: u64) -> bool {
        let Some(valid_since) = self.valid_since_ms else {
            return false;
        };
        match self.watching.get(node) {
            Some((i, at, since)) if i == instance && *at == written_at_ms => {
                // Also past its written_at plus ttl and grace, as `fence`
                // checks: before that an attempt only starts the watch over.
                let ready = now_ms >= since.saturating_add(self.window_ms)
                    && now_ms >= valid_since.saturating_add(self.window_ms)
                    && now_ms > written_at_ms.saturating_add(self.stale_ms);
                if ready {
                    self.watching.remove(node);
                }
                ready
            }
            _ => {
                self.watching.insert(
                    node.to_owned(),
                    (instance.to_owned(), written_at_ms, now_ms),
                );
                false
            }
        }
    }

    /// Stops watching `node` (its object is no longer live, or gone).
    pub fn forget(&mut self, node: &str) {
        self.watching.remove(node);
    }

    /// Stops watching every node `listed` says no longer appears.
    pub fn retain(&mut self, listed: impl Fn(&str) -> bool) {
        self.watching.retain(|node, _| listed(node));
    }
}

/// The header of the marker that replaced an actor's per-actor lease
/// (`leases/<tenant>/<class>/<name>`) at its first acquisition under node
/// leases (ADR 0020, section 6), until 0.10. No node reads or writes it
/// from 0.11 on: `wasmkeep cluster markers clean` (0.14 the last) folds and deletes those
/// left (ADR 0045). Restore and verify still read its generation.
pub const MARKER_HEADER: &str = "wasmkeep-lease 2";

/// The generation a marker carries; `None` if `body` is not one.
pub fn decode_marker(body: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(body).ok()?;
    let mut lines = text.lines();
    if lines.next()? != MARKER_HEADER {
        return None;
    }
    lines.next()?.parse().ok()
}

/// Where routing sends a request for an actor ([`Owners::route`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// Another node, live in the view, holds it: forward there.
    Owner(String),
    /// No record, or a released one: nobody holds it.
    Nobody,
    /// The record names a node, but not one to forward to: try here.
    Named,
}

/// An ownership record, in version 1, 2 ([ADR 0035]) or 3 ([ADR 0046]).
///
/// [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md
/// [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerRecord {
    /// The node id and instance holding it, or nobody.
    pub holder: Option<(String, String)>,
    /// The generation of the last acquisition.
    pub generation: u64,
    /// The recorded head of a version 2 or 3 record (with version 3's
    /// witness and tail); `None`: version 1, which carries no head
    /// evidence.
    pub recorded: Option<RecordedHead>,
}

impl OwnerRecord {
    /// The stored form: version 1 without a recorded head (byte for byte
    /// what earlier releases wrote), version 2 with one, version 3 only
    /// with a witness or a tail.
    pub fn encode(&self) -> Vec<u8> {
        let (id, instance) = self
            .holder
            .as_ref()
            .map_or(("-", "-"), |(n, i)| (n.as_str(), i.as_str()));
        match &self.recorded {
            None => format!("{OWNER_HEADER}\n{id} {instance}\n{}\n", self.generation).into_bytes(),
            Some(recorded) => {
                let header = if recorded.carries() {
                    OWNER_HEADER_V3
                } else {
                    OWNER_HEADER_V2
                };
                let mut out = format!("{header}\n{id} {instance}\n{}\n", self.generation);
                recorded.encode_lines(&mut out);
                out.into_bytes()
            }
        }
    }

    /// The witness this record names, if any (version 3).
    pub fn witness(&self) -> Option<&crate::recorded_head::Witness> {
        self.recorded.as_ref().and_then(|r| r.witness.as_ref())
    }

    /// The tail this record carries, if any (version 3).
    pub fn tail(&self) -> Option<&Tail> {
        self.recorded.as_ref().and_then(|r| r.tail.as_ref())
    }

    /// Whether this record carries a witness or a tail (version 3): a
    /// pointer to acknowledged writes the bucket may lack.
    pub fn carries(&self) -> bool {
        self.recorded.as_ref().is_some_and(RecordedHead::carries)
    }

    /// Parses a stored record of any version; `None` for anything else,
    /// a migration tombstone ([`OwnerObject`]) and unknown versions
    /// included. Version 1 is read as it always was (its trailing lines
    /// ignored); versions 2 and 3 must be exactly their canonical form,
    /// with a valid combination of fields (a version 3 record carries a
    /// witness or a tail, and its witness is not its holder's node).
    pub fn decode(body: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(body).ok()?;
        let mut lines = text.lines();
        let header = lines.next()?;
        let (v2, v3) = match header {
            OWNER_HEADER => (false, false),
            OWNER_HEADER_V2 => (true, false),
            OWNER_HEADER_V3 => (true, true),
            _ => return None,
        };
        let (id, instance) = lines.next()?.split_once(' ')?;
        let holder = (id != "-").then(|| (id.to_owned(), instance.to_owned()));
        if !v2 {
            let generation = lines.next()?.parse().ok()?;
            return Some(Self {
                holder,
                generation,
                recorded: None,
            });
        }
        if (id == "-") != (instance == "-") || !holder_token(id) || !holder_token(instance) {
            return None;
        }
        let generation = crate::recorded_head::number(lines.next()?)?;
        let recorded = RecordedHead::decode_lines(lines, v3)?;
        if !recorded.valid_for(generation, holder.is_some()) {
            return None;
        }
        // The witness is chosen leaving the owner's node out.
        if let (Some(w), Some((node, _))) = (&recorded.witness, &holder)
            && w.node.as_str() == node
        {
            return None;
        }
        let record = Self {
            holder,
            generation,
            recorded: Some(recorded),
        };
        // Strict: no extra, missing or non-canonical bytes.
        (record.encode() == body).then_some(record)
    }
}

/// A version 2 holder token (node id or instance, or `-`): nonempty, with
/// no whitespace or control character. Version 1 keeps its historical,
/// lenient parsing.
fn holder_token(t: &str) -> bool {
    !t.is_empty() && !t.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// The bytes of a record about to be written, only if they decode back
/// to it: a version 2 record whose fields are not a valid combination
/// would refuse the actor everywhere. Refused before anything is sent.
fn checked(record: &OwnerRecord) -> Result<Vec<u8>, AcquireError> {
    let body = record.encode();
    if OwnerRecord::decode(&body).as_ref() == Some(record) {
        Ok(body)
    } else {
        Err(AcquireError::Corrupt)
    }
}

/// What an ownership key holds: a record of any version, or a removal's
/// mark. A migration tombstone (`wasmkeep-owner moved`, which a 0.8.x
/// `cluster migrate` left at bare keys no reader lists) is no longer
/// decoded (0.15): it reads as `None`, never as a record.
// A record is decoded once per read and never kept in bulk: its inline
// node names (version 3) are not worth a box on every reader's match.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerObject {
    /// An ownership record.
    Record(OwnerRecord),
    /// A removal's mark (ADR 0054, section 4): the actor is being removed,
    /// and names nobody. Acquired only once it is finished
    /// ([`crate::removal::finish`]).
    Removed(crate::removal::Mark),
}

impl OwnerObject {
    /// Parses what an ownership key holds; `None` if unreadable.
    pub fn decode(body: &[u8]) -> Option<Self> {
        if let Some(mark) = crate::removal::Mark::decode(body) {
            return Some(Self::Removed(mark));
        }
        OwnerRecord::decode(body).map(Self::Record)
    }
}

/// A hold this node acquired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    /// The record's key.
    pub key: String,
    /// The hold's own generation.
    pub generation: u64,
    /// The record's version as this hold wrote it; holds are not renewed,
    /// so it stays the record's version while the hold lasts.
    pub version: Version,
    /// The node the record named when this acquisition found it free (a
    /// failover: that node's process was fenced, released, or replaced),
    /// if another node.
    pub previous: Option<String>,
    /// Its acknowledged head (ADR 0035, section 2), kept in the hold cell
    /// and frozen when the hold ends: what its release, park or pending
    /// release carries. Unverified at acquisition.
    pub head: crate::hold_cell::HoldHead,
}

/// Why an acquisition did not give a hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcquireError {
    /// This node's lease is not valid: no acquisition.
    LeaseInvalid,
    /// Another live process holds it.
    Held {
        /// That node's id.
        node: String,
        /// Its instance.
        instance: String,
    },
    /// The write did not succeed and may have landed (a conflict too, as
    /// a client retries internally), and reading the record back did not
    /// settle it: an unresolved acquire at `generation`.
    Unresolved {
        /// The generation tried.
        generation: u64,
        /// The record the write was conditioned on (`None`: there was
        /// none). While the record is still that one, the write may land.
        before: Option<Box<OwnerRecord>>,
    },
    /// The record or a node lease is unreadable.
    Corrupt,
    /// This process still has a live hold of the actor, ending or not
    /// (ADR 0035, section 2): an acquisition waits for its frozen head.
    /// Nothing written.
    LocalHold,
    /// The record is in version 2 (ADR 0035) and this node does not write
    /// that format for the app: refused, nothing written. Never written
    /// over with version 1.
    FormatMismatch,
    /// No answer before writing: nothing written.
    Unavailable,
    /// Every read of the holder's node lease returned a body older than
    /// one this process had read before (a stale replica or cache, ADR
    /// 0020's amendment on lease reads): nothing judged, nothing written.
    StaleRead {
        /// The holder's node.
        node: String,
    },
    /// An idle expiry's acquisition ([`Owners::acquire_unchanged`]): the
    /// record is not the one the listing showed, names a holder, or
    /// carries a witness or a tail (acknowledged writes the bucket may
    /// lack: the actor is not expired before a hold resolves them).
    /// Nothing written.
    Changed,
    /// The record carries a witness or a tail (`wasmkeep-owner 3`, ADR
    /// 0046), and this node may not write that version for the app: its
    /// gate is closed (the floor, or a live node without the word).
    /// Refused, nothing written: the record is never rewritten in an
    /// older version that would drop the pointer (rule 7).
    WitnessFormat,
    /// The key holds a removal's mark (ADR 0054, section 4), read at
    /// `version`: nothing written. Young, the removal is under way and the
    /// acquisition is retried; stale, the caller finishes it
    /// ([`crate::removal::finish`]) and acquires again.
    Removing {
        /// The mark read.
        mark: crate::removal::Mark,
        /// Its version.
        version: Version,
    },
}

/// What a release or a resolution did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Released {
    /// Written: the record names nobody.
    Released,
    /// The record no longer names this instance at that generation:
    /// nothing to do, the entry ends.
    Superseded,
    /// Not known: keep it pending and retry.
    Pending,
    /// A resolution only, asked to wait: the record is still the one the
    /// unresolved acquire's write was conditioned on, so that write may
    /// still land. Read it again later.
    Unchanged,
}

/// What the read after a release's conflict found, when it judged the
/// release [`Released::Superseded`] (#724): the caller judges on it, with
/// no second read of the record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadBack {
    /// The record names nobody at the hold's generation, as
    /// [`Owners::released_at`] gives it: its version. Within one
    /// incarnation of the app, a release of this instance landed there.
    ReleasedAt(Version),
    /// Any other record, a removal's mark, or none.
    Other,
    /// A record this version cannot decode.
    Unreadable,
}

/// A release's outcome ([`Owners::release_answer`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseAnswer {
    /// What the release did.
    pub released: Released,
    /// The version the release wrote when this write's own answer says it
    /// landed; `None` for every other outcome.
    pub written: Option<Version>,
    /// For [`Released::Superseded`]: what the read after the conflict
    /// found.
    pub read_back: Option<ReadBack>,
}

impl ReleaseAnswer {
    /// An answer that is not known: keep the release pending.
    pub const PENDING: Self = Self {
        released: Released::Pending,
        written: None,
        read_back: None,
    };

    fn sent(released: Released, written: Option<Version>) -> Self {
        Self {
            released,
            written,
            read_back: None,
        }
    }

    fn read(released: Released, read_back: Option<ReadBack>) -> Self {
        Self {
            released,
            written: None,
            read_back,
        }
    }
}

/// How long the resolver of an unresolved acquire waits for a record that
/// has not changed, by default (ms): `object_store`'s own request timeout
/// (30 s), so a write the client gave up on has as long again to land
/// before the resolver stops reading for it ([ADR 0020], section 3).
///
/// [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md
pub const UNRESOLVED_WAIT_MS: u64 = 30_000;

/// The tail an acquisition over `before` writes (ADR 0046, rule 1): the
/// tail `before` carries, held or released, unchanged; else, over a held
/// record that names a witness, that witness at `before`'s generation;
/// else none. A record never drops a tail by being acquired.
pub fn acquired_tail(before: Option<&OwnerRecord>) -> Option<Tail> {
    let before = before?;
    if let Some(tail) = before.tail() {
        return Some(*tail);
    }
    match (&before.holder, before.witness()) {
        (Some(_), Some(w)) => Some(Tail {
            node: w.node,
            store: w.store,
            generation: before.generation,
        }),
        _ => None,
    }
}

/// What an acquisition may name besides the tail it must carry (ADR 0046,
/// section 3.2 and rule 4), given by its caller: the witness chosen for
/// the new tenure, and the generation of a parked hold of this process
/// that ended drained.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Naming {
    /// The witness the new tenure would acknowledge on: written only when
    /// the new record carries no tail, the gate of `wasmkeep-owner 3` is
    /// open and it is not this node.
    pub witness: Option<crate::recorded_head::Witness>,
    /// The generation of a hold of this process that ended with an empty
    /// backlog and was parked unwritten (ADR 0024): a record that still
    /// names this very process at exactly that generation, with its
    /// witness and no tail, gives no tail. Nothing was acknowledged on
    /// that witness that the bucket lacks.
    pub drained_own: Option<u64>,
}

/// What an [`Owners`] reports through [`Owners::with_report`], for the
/// server's counters and logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnersEvent {
    /// An acquisition wrote a recorded head that is not set below its
    /// generation (#684). No acquisition should: it writes an inherited
    /// requirement's `set-at`, or 0, and every requirement was set by an
    /// earlier tenure. Debug builds assert it; a release build counts the
    /// tenure's acquired record as its "no witness", as before #681, so the
    /// tenure cannot write "no witness" after naming a store (it stays
    /// spent, naming that store, if the store leaves). Not a refusal: the
    /// record was written and is sound; only the tenure's options narrow.
    AcquiredNotSetBelow {
        /// The record's key.
        key: String,
        /// The tenure's generation.
        generation: u64,
        /// The `set-at` the acquisition wrote.
        set_at: u64,
    },
}

/// What [`Owners::with_report`] takes.
struct OwnersReport(Box<dyn Fn(&OwnersEvent) + Send + Sync>);

impl std::fmt::Debug for OwnersReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OwnersReport")
    }
}

/// Deliberate faults in [`Owners`], for a simulation's broken variants
/// only (simulation builds).
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OwnersFault {
    /// The real code.
    #[default]
    None,
    /// An acquisition writes no tail: it neither copies one nor turns a
    /// held record's witness into one.
    AcquireDropsTail,
    /// A hold acquired naming a witness starts undrained: one that ends
    /// before anything is acknowledged on it (its restore failed) releases
    /// its witness as a tail.
    NamedUndrained,
    /// The gate as last read is trusted however long ago it was read.
    FormatNeverStale,
    /// An acquisition whose conditional write met a conflict reads the
    /// version again and writes the same body on it: not conditional on
    /// the record it decided on.
    AcquireUnconditional,
    /// A tenure writes a pointer it wrote before.
    NamesAgain,
    /// A tenure writes "no witness" a second time.
    NoneAgain,
    /// A rewritten record keeps the head its hold inherited.
    RewriteKeepsHead,
    /// A rewritten record keeps the `set-at` its hold acquired with (the
    /// inherited requirement's, or 0), not its generation.
    RewriteKeepsSetAt,
    /// A record is written again while acknowledged writes may be on its
    /// witness only.
    RewriteWithBacklog,
    /// A release that meets a conflict does not look for its hold's own
    /// rewrite.
    ReleaseIgnoresAttempt,
}

/// What a hold's second write of its record did ([`Owners::rewrite`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rewritten {
    /// Known to have landed: the record is the attempt, and the hold took
    /// it (or ended meanwhile, and its release finds it).
    Written,
    /// The record is another holder's, released, or gone: the hold is
    /// over.
    Superseded,
    /// Not known: the record may be the old one or the new one. The same
    /// write is sent again; until then nothing is acknowledged on any
    /// witness.
    Unresolved,
    /// Nothing was sent: the hold ended or is not valid, carries no
    /// attempt, or its record may not be written now.
    NotSent,
}

/// How long the gate of `wasmkeep-owner 3`, as last read, may stand for
/// it ([`Owners::set_witness_format`]): past this, a record that must carry
/// a pointer is not written until the gate is read again.
pub const WITNESS_FORMAT_TTL_MS: u64 = 10_000;

/// Ownership records for one node.
#[derive(Debug)]
pub struct Owners<B, C> {
    bucket: B,
    clock: C,
    node: String,
    instance: String,
    nodes_prefix: String,
    config: LeaseConfig,
    unresolved_wait_ms: u64,
    /// The app has enabled the recorded-head format (ADR 0035, section 5):
    /// acquisitions and releases write version 2.
    recorded_head: std::sync::atomic::AtomicBool,
    /// The gate of `wasmkeep-owner 3` is open for the app (ADR 0046):
    /// a record that carries a witness or a tail may be written.
    witness_format: std::sync::atomic::AtomicBool,
    /// When (this process's clock, ms) the gate was last read open.
    witness_format_at: std::sync::atomic::AtomicU64,
    /// The app's upgrade floor was read at or above the release in which
    /// a holder writes its record a second time
    /// ([`crate::takeover::REWRITE_SINCE`]). A floor never goes down, so
    /// once read there it stays.
    rewrite_floor: std::sync::atomic::AtomicBool,
    /// A simulation's deliberate fault.
    #[cfg(madsim)]
    fault: OwnersFault,
    /// The newest node lease bodies the process has read.
    reads: std::sync::Arc<NewestReads>,
    /// Called on every [`OwnersEvent`] (counters, logs).
    report: Option<OwnersReport>,
}

impl<B: Bucket, C: Clock> Owners<B, C> {
    /// Records acquired as `node`'s process `instance`; node leases live at
    /// `nodes_prefix` + node id.
    pub fn new(
        bucket: B,
        clock: C,
        node: impl Into<String>,
        instance: impl Into<String>,
        nodes_prefix: impl Into<String>,
        config: LeaseConfig,
    ) -> Self {
        Self {
            bucket,
            clock,
            node: node.into(),
            instance: instance.into(),
            nodes_prefix: nodes_prefix.into(),
            config,
            unresolved_wait_ms: UNRESOLVED_WAIT_MS,
            recorded_head: std::sync::atomic::AtomicBool::new(false),
            witness_format: std::sync::atomic::AtomicBool::new(false),
            witness_format_at: std::sync::atomic::AtomicU64::new(0),
            rewrite_floor: std::sync::atomic::AtomicBool::new(false),
            reads: std::sync::Arc::default(),
            report: None,
            #[cfg(madsim)]
            fault: OwnersFault::None,
        }
    }

    /// Calls `report` on every [`OwnersEvent`] (counters, logs). It is
    /// called synchronously, under no lock of this value, and changes
    /// nothing it reports on.
    #[must_use]
    pub fn with_report(mut self, report: impl Fn(&OwnersEvent) + Send + Sync + 'static) -> Self {
        self.report = Some(OwnersReport(Box::new(report)));
        self
    }

    /// A simulation's broken variant (simulation builds only).
    #[cfg(madsim)]
    #[must_use]
    pub fn with_fault(mut self, fault: OwnersFault) -> Self {
        self.fault = fault;
        self
    }

    /// Judges node leases against `reads`, the process's newest bodies
    /// read ([`NewestReads`]; by default a table of this value's own).
    /// Every `Owners` of a process, and its heartbeat reads, should share
    /// one.
    #[must_use]
    pub fn with_reads(mut self, reads: std::sync::Arc<NewestReads>) -> Self {
        self.reads = reads;
        self
    }

    /// The table this value judges node leases against.
    pub fn reads(&self) -> &std::sync::Arc<NewestReads> {
        &self.reads
    }

    /// Node `node`'s lease, read after a record to judge it: a body older
    /// than the newest this process has read of that lease is read again,
    /// up to [`BEHIND_READS`] reads in all, and never trusted
    /// ([`LeaseRead::Stale`] if every one is). A failed read is
    /// [`LeaseRead::Unknown`] at once, as every reader before.
    async fn read_lease(&self, node: &str) -> LeaseRead {
        let key = format!("{}{node}", self.nodes_prefix);
        let mut last = None;
        for _ in 0..BEHIND_READS {
            let Ok(read) = self.bucket.get(&key).await else {
                return LeaseRead::Unknown;
            };
            let Some((body, _)) = read else {
                self.reads.gone_at(node, self.clock.now_ms(), &self.config);
                return LeaseRead::Read(None);
            };
            let obj = NodeLeaseObject::decode(&body);
            match &obj {
                Some(o)
                    if self.reads.behind_at(
                        node,
                        o,
                        self.reads.monotonic_ms(),
                        Some(self.clock.now_ms()),
                        &self.config,
                    ) =>
                {
                    last = obj;
                }
                _ => return LeaseRead::Read(obj),
            }
        }
        self.reads.exhausted(node);
        if self.reads.fault() == ReadFault::ExhaustedJudged {
            return LeaseRead::Read(last);
        }
        LeaseRead::Stale
    }

    /// [`Self::read_lease`], or for the read back with the
    /// [`ReadFault::ReadBackUnchecked`] fault, one read judged as read.
    async fn read_lease_back(&self, node: &str) -> LeaseRead {
        if self.reads.fault() != ReadFault::ReadBackUnchecked {
            return self.read_lease(node).await;
        }
        match self
            .bucket
            .get(&format!("{}{node}", self.nodes_prefix))
            .await
        {
            Ok(read) => LeaseRead::Read(read.and_then(|(b, _)| NodeLeaseObject::decode(&b))),
            Err(_) => LeaseRead::Unknown,
        }
    }

    /// How long an unresolved acquire waits for a record that has not
    /// changed ([`UNRESOLVED_WAIT_MS`] by default): at least as long as a
    /// write the bucket client gave up on may still take to land.
    #[must_use]
    pub fn with_unresolved_wait_ms(mut self, ms: u64) -> Self {
        self.unresolved_wait_ms = ms;
        self
    }

    /// Until when (this node's clock, ms) an unresolved acquire made now
    /// waits for a record that has not changed.
    pub fn unresolved_until_ms(&self) -> u64 {
        self.clock.now_ms().saturating_add(self.unresolved_wait_ms)
    }

    /// This node's id.
    pub fn node(&self) -> &str {
        &self.node
    }

    /// This process's instance token.
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// This node's clock (ms).
    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Whether this app writes the recorded-head format, as its setting
    /// was last read (ADR 0035, section 5). Only ever set by a reader of
    /// the setting; never inferred from a record seen.
    pub fn set_recorded_head(&self, enabled: bool) {
        self.recorded_head
            .store(enabled, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether acquisitions and releases write version 2.
    pub fn recorded_head(&self) -> bool {
        self.recorded_head.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether this app may write `wasmkeep-owner 3` now, as the gate of
    /// its row ([`crate::upgrade::gate`]: the app's floor and its live
    /// nodes' words) was last read. Only ever set by a reader of the
    /// gate; never inferred from a record seen. Closed, an acquisition of
    /// a record that carries a witness or a tail is refused
    /// ([`AcquireError::WitnessFormat`]) and a release that must keep one
    /// stays pending: neither is written in an older version. A read open
    /// stands for [`WITNESS_FORMAT_TTL_MS`]; then the gate reads closed
    /// until it is read again, so an "open" never goes stale unbounded.
    pub fn set_witness_format(&self, open: bool) {
        self.witness_format_at
            .store(self.clock.now_ms(), std::sync::atomic::Ordering::SeqCst);
        self.witness_format
            .store(open, std::sync::atomic::Ordering::SeqCst);
    }

    /// The app's upgrade floor as just read (`None`: none recorded). Only
    /// ever called by a reader of the floor. Once it was read at or above
    /// [`crate::takeover::REWRITE_SINCE`], this process's holds may write
    /// their records a second time and take their levels back
    /// ([`Self::may_rewrite`]): a floor is never lowered. The floor does
    /// not tell 0.13.0 from 0.13.1, and a node may go back to 0.13.0: what
    /// a store of 0.13.0 refuses is decided at each action instead
    /// ([`crate::takeover::opens`]), never kept here.
    pub fn set_floor(&self, floor: Option<crate::app_format::floor::Minor>) {
        if crate::takeover::may_rewrite(floor, true) {
            self.rewrite_floor
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Whether a hold of this process may write its record a second time
    /// now ([`crate::takeover::may_rewrite`]), to name a witness
    /// (`names_witness`) or none, or take its level back on the store its
    /// record names (as naming one): the app's floor was read at 0.13 or
    /// above and, to name a witness or resume on one, the gate of
    /// `wasmkeep-owner 3` reads open now. A record that names none is a
    /// version 2 record, which needs no gate beyond the floor.
    pub fn may_rewrite(&self, names_witness: bool) -> bool {
        self.rewrite_floor.load(std::sync::atomic::Ordering::SeqCst)
            && (!names_witness || self.witness_format())
    }

    /// Whether a record carrying a witness or a tail may be written: the
    /// gate was read open within [`WITNESS_FORMAT_TTL_MS`].
    pub fn witness_format(&self) -> bool {
        let open = self
            .witness_format
            .load(std::sync::atomic::Ordering::SeqCst);
        let at = self
            .witness_format_at
            .load(std::sync::atomic::Ordering::SeqCst);
        let fresh = self.clock.now_ms().saturating_sub(at) < WITNESS_FORMAT_TTL_MS;
        #[cfg(madsim)]
        let fresh = fresh || self.fault == OwnersFault::FormatNeverStale;
        open && fresh
    }

    /// The tail an acquisition over `before` writes ([`acquired_tail`]),
    /// or in a simulation's broken variant, none.
    fn carried_tail(&self, before: Option<&OwnerRecord>, naming: &Naming) -> Option<Tail> {
        #[cfg(madsim)]
        if self.fault == OwnersFault::AcquireDropsTail {
            return None;
        }
        // A parked hold of this process that ended drained, its record
        // unwritten since: its witness holds nothing the bucket lacks.
        if let (Some(g), Some(b)) = (naming.drained_own, before)
            && b.generation == g
            && b.tail().is_none()
            && b.holder
                .as_ref()
                .is_some_and(|(n, i)| n == &self.node && i == &self.instance)
        {
            return None;
        }
        acquired_tail(before)
    }

    /// The record an acquisition at `generation` writes: version 1, or
    /// version 2 with the requirement it carries.
    fn mine(&self, generation: u64, recorded: Option<RecordedHead>) -> OwnerRecord {
        OwnerRecord {
            holder: Some((self.node.clone(), self.instance.clone())),
            generation,
            recorded,
        }
    }

    /// What a record already there lets an acquisition do in this app's
    /// format: a version 2 or 3 record is refused unless the app enabled
    /// the recorded head, and one that carries a witness or a tail unless
    /// the gate of version 3 is open (ADR 0046, rule 7); any record is
    /// read under the enabled format.
    fn format_allows(&self, record: &OwnerRecord) -> Result<(), AcquireError> {
        if record.recorded.is_some() && !self.recorded_head() {
            return Err(AcquireError::FormatMismatch);
        }
        if record.carries() && !self.witness_format() {
            return Err(AcquireError::WitnessFormat);
        }
        Ok(())
    }

    /// The requirement an acquisition carries: this process's local
    /// evidence (with the generation of the hold that froze it), combined
    /// by lineage with the record's own when the format is enabled
    /// ([`crate::local_heads::combine`]).
    fn carried(
        &self,
        local: Option<(Requirement, u64)>,
        record: Option<&OwnerRecord>,
    ) -> Option<Requirement> {
        if !self.recorded_head() {
            return local.map(|(r, _)| r);
        }
        let recorded = record.and_then(|r| Requirement::of_record(r).map(|q| (q, r.generation)));
        crate::local_heads::combine(local, recorded)
    }

    /// The version 2 fields of an acquisition carrying `inherited`, over
    /// `before` (its idle origin carried), if the format is enabled, with
    /// the tail it must carry (ADR 0046, rule 1). A tail that cannot be
    /// written (no recorded head, or the gate of version 3 closed)
    /// refuses the acquisition: it is never dropped (rule 7).
    fn acquiring(
        &self,
        inherited: Option<Requirement>,
        before: Option<&OwnerRecord>,
        idle_origin_ms: Option<u64>,
        naming: &Naming,
    ) -> Result<Option<RecordedHead>, AcquireError> {
        let tail = self.carried_tail(before, naming);
        if tail.is_some() && !(self.recorded_head() && self.witness_format()) {
            return Err(AcquireError::WitnessFormat);
        }
        // Rule 4: a tenure that carries a tail names no witness; any other
        // names the one chosen for it, if its version may be written and
        // it is not this node (section 3.2).
        let witness = naming.witness.filter(|w| {
            tail.is_none()
                && self.recorded_head()
                && self.witness_format()
                && w.node.as_str() != self.node
        });
        Ok(self.recorded_head().then(|| {
            // A carried origin, else the one the caller judged (an expiry's
            // listed last-modified time): never a fresh one from a rewrite.
            // Carried only from a released record: a held one may belong to
            // a holder that activated the actor and crashed before its
            // release could clear the origin.
            let idle = before
                .filter(|b| b.holder.is_none())
                .and_then(|b| b.recorded.as_ref())
                .and_then(|r| r.idle_since_ms)
                .or(idle_origin_ms);
            RecordedHead {
                tail,
                witness,
                ..Requirement::stored(inherited, true, idle)
            }
        }))
    }

    /// The hold an acquisition that wrote `attempted` at `generation` gives.
    /// One that names a witness starts drained: nothing is on it yet, so a
    /// hold that ends before it acknowledges anything there (its restore
    /// failed) releases neither field (rule 5).
    fn hold_of(
        &self,
        key: &str,
        version: Version,
        previous: Option<String>,
        inherited: Option<Requirement>,
        attempted: &OwnerRecord,
    ) -> Hold {
        Hold {
            key: key.to_owned(),
            generation: attempted.generation,
            version,
            previous,
            head: HoldHead {
                acknowledged: None,
                inherited,
                recorded: attempted.recorded.is_some(),
                idle_since_ms: attempted.recorded.as_ref().and_then(|r| r.idle_since_ms),
                peers: crate::hold_cell::Peers {
                    witness: attempted.witness().copied(),
                    tail: attempted.tail().copied(),
                    drained: attempted.witness().is_some() && self.named_drained(),
                    named: crate::hold_cell::Named::acquired(
                        attempted.witness().copied(),
                        attempted.tail().copied(),
                        self.set_below(key, attempted),
                    ),
                    ..Default::default()
                },
            },
        }
    }

    /// Whether the recorded head `attempted` (an acquisition's record)
    /// carries is set below its generation (#681): an acquisition writes
    /// an inherited requirement's `set-at`, or 0, while a rewrite sets it
    /// at the generation. Then a rewritten "no witness" never has the
    /// acquired record's bytes, and the tenure may write one.
    ///
    /// One that carries a recorded head not set below its generation is
    /// reported ([`OwnersEvent::AcquiredNotSetBelow`]) before debug builds
    /// assert: in a release build the tenure then counts its acquired
    /// record as its "no witness" (#681's symptom, made visible).
    fn set_below(&self, key: &str, attempted: &OwnerRecord) -> bool {
        let Some(recorded) = attempted.recorded.as_ref() else {
            return false;
        };
        let below = recorded.set_at < attempted.generation;
        if !below && let Some(report) = &self.report {
            (report.0)(&OwnersEvent::AcquiredNotSetBelow {
                key: key.to_owned(),
                generation: attempted.generation,
                set_at: recorded.set_at,
            });
        }
        debug_assert!(
            below,
            "an acquisition's recorded head is set below its generation: {attempted:?}"
        );
        below
    }

    /// Whether a hold acquired naming a witness starts drained (the real
    /// code), or not (a simulation's broken variant).
    fn named_drained(&self) -> bool {
        #[cfg(madsim)]
        if self.fault == OwnersFault::NamedUndrained {
            return false;
        }
        true
    }

    /// Acquires the record at `key` at generation + 1 if it names nobody,
    /// names this process, or is free; for an absent record, at what
    /// `first_generation` gives (called only then: seeding it may cost a
    /// listing, ADR 0020 section 6). `lease_valid` (this node's lease) is
    /// asked right before the write, after the reads.
    pub async fn acquire(
        &self,
        key: &str,
        lease_valid: impl Fn() -> bool,
        first_generation: impl AsyncFnOnce() -> Result<u64, AcquireError>,
    ) -> Result<Hold, AcquireError> {
        self.acquire_prepared(key, lease_valid, first_generation, |_, _| Ok(None))
            .await
    }

    /// [`Self::acquire`] with a preparation hook (ADR 0035, section 2):
    /// `prepare(record, generation)` runs after the authoritative read and
    /// the eligibility checks (`record`: what the read decoded, `None` for
    /// an absent record) and before the conditional write at
    /// `generation`. It gives this process's local evidence
    /// ([`crate::local_heads`]) with the generation of the hold that froze
    /// it; combined with the record's (version 2), it is the new hold's
    /// [`crate::hold_cell::HoldHead::inherited`]. An error refuses the
    /// acquisition with nothing written.
    pub async fn acquire_prepared(
        &self,
        key: &str,
        lease_valid: impl Fn() -> bool,
        first_generation: impl AsyncFnOnce() -> Result<u64, AcquireError>,
        prepare: impl FnOnce(
            Option<&OwnerRecord>,
            u64,
        ) -> Result<Option<(Requirement, u64)>, AcquireError>,
    ) -> Result<Hold, AcquireError> {
        self.acquire_naming(
            key,
            lease_valid,
            first_generation,
            prepare,
            Naming::default(),
        )
        .await
    }

    /// [`Self::acquire_prepared`], naming what `naming` gives (ADR 0046):
    /// the new tenure's witness, written only beside no tail and while
    /// the gate of `wasmkeep-owner 3` is open; and a drained parked hold
    /// of this process, whose record then gives no tail.
    pub async fn acquire_naming(
        &self,
        key: &str,
        lease_valid: impl Fn() -> bool,
        first_generation: impl AsyncFnOnce() -> Result<u64, AcquireError>,
        prepare: impl FnOnce(
            Option<&OwnerRecord>,
            u64,
        ) -> Result<Option<(Requirement, u64)>, AcquireError>,
        naming: Naming,
    ) -> Result<Hold, AcquireError> {
        let read = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?;
        let mut previous = None;
        let inherited;
        let attempted;
        let (generation, before, written) = match read {
            None => {
                let first = first_generation().await?;
                inherited = self.carried(prepare(None, first)?, None);
                if !lease_valid() {
                    return Err(AcquireError::LeaseInvalid);
                }
                attempted = self.mine(first, self.acquiring(inherited, None, None, &naming)?);
                let written = self.bucket.create(key, checked(&attempted)?).await;
                (first, None, written)
            }
            Some((body, version)) => {
                if let Some(mark) = crate::removal::Mark::decode(&body) {
                    return Err(AcquireError::Removing { mark, version });
                }
                let record = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
                self.format_allows(&record)?;
                if let Some((node, instance)) = &record.holder
                    && !(node == &self.node && instance == &self.instance)
                {
                    // Read after the record, never from a view, and never
                    // behind a body of it this process read before.
                    let obj = match self.read_lease(node).await {
                        LeaseRead::Read(obj) => obj,
                        LeaseRead::Unknown => return Err(AcquireError::Unavailable),
                        LeaseRead::Stale => {
                            return Err(AcquireError::StaleRead { node: node.clone() });
                        }
                    };
                    if !frees(instance, obj.as_ref(), self.clock.now_ms(), &self.config) {
                        return Err(AcquireError::Held {
                            node: node.clone(),
                            instance: instance.clone(),
                        });
                    }
                    if node != &self.node {
                        previous = Some(node.clone());
                    }
                }
                let generation = record
                    .generation
                    .checked_add(1)
                    .ok_or(AcquireError::Corrupt)?;
                inherited = self.carried(prepare(Some(&record), generation)?, Some(&record));
                if !lease_valid() {
                    return Err(AcquireError::LeaseInvalid);
                }
                attempted = self.mine(
                    generation,
                    self.acquiring(inherited, Some(&record), None, &naming)?,
                );
                let written = self
                    .bucket
                    .replace(key, checked(&attempted)?, &version)
                    .await;
                #[cfg(madsim)]
                let written = match written {
                    Err(BucketError::Conflict)
                        if self.fault == OwnersFault::AcquireUnconditional =>
                    {
                        match self.bucket.get(key).await {
                            Ok(Some((_, now))) => {
                                self.bucket.replace(key, attempted.encode(), &now).await
                            }
                            _ => Err(BucketError::Conflict),
                        }
                    }
                    written => written,
                };
                (generation, Some((version, record)), written)
            }
        };
        let version = match written {
            Ok(version) => version,
            Err(_) => self.read_back(key, &attempted, before).await?,
        };
        debug_assert_eq!(attempted.generation, generation);
        Ok(self.hold_of(key, version, previous, inherited, &attempted))
    }

    /// Acquires the record at `key` for an idle expiry ([ADR 0028],
    /// section 4): only if it names nobody and `unchanged(version)` says
    /// the version read is the one the listing of `owners/` showed. The
    /// check and the conditional write use the one read, so a wake that
    /// rewrote the record since the listing (its acquire, or its acquire
    /// and its release) makes this fail with [`AcquireError::Changed`],
    /// and a wake landing after the read makes the write fail its
    /// condition. Never takes a record that names a holder, this process
    /// included, nor one that is absent.
    ///
    /// [ADR 0028]: ../../../docs/adr/0028-actors-that-end.md
    pub async fn acquire_unchanged(
        &self,
        key: &str,
        unchanged: impl Fn(&Version) -> bool,
        lease_valid: impl Fn() -> bool,
    ) -> Result<Hold, AcquireError> {
        self.acquire_unchanged_prepared(key, unchanged, None, lease_valid, |_, _| Ok(None))
            .await
    }

    /// [`Self::acquire_unchanged`] with the preparation hook of
    /// [`Self::acquire_prepared`]. `idle_origin_ms` is the record's idle
    /// origin as the expiry judged it (its listed last-modified time, or a
    /// carried `idle-since`): a version 2 record that carries none is
    /// rewritten with it, so a refused cycle does not restart the actor's
    /// idle clock (ADR 0035, section 3).
    pub async fn acquire_unchanged_prepared(
        &self,
        key: &str,
        unchanged: impl Fn(&Version) -> bool,
        idle_origin_ms: Option<u64>,
        lease_valid: impl Fn() -> bool,
        prepare: impl FnOnce(
            Option<&OwnerRecord>,
            u64,
        ) -> Result<Option<(Requirement, u64)>, AcquireError>,
    ) -> Result<Hold, AcquireError> {
        let Some((body, version)) = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?
        else {
            return Err(AcquireError::Changed);
        };
        // A removal's mark: no expiry's or removal's candidate.
        if crate::removal::Mark::decode(&body).is_some() {
            return Err(AcquireError::Changed);
        }
        let record = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
        self.format_allows(&record)?;
        // A witness or a tail points at acknowledged writes the bucket may
        // lack: an expiry never takes such an actor; its next hold
        // resolves them first (ADR 0046, rule 2).
        if record.holder.is_some() || record.carries() || !unchanged(&version) {
            return Err(AcquireError::Changed);
        }
        let generation = record
            .generation
            .checked_add(1)
            .ok_or(AcquireError::Corrupt)?;
        let inherited = self.carried(prepare(Some(&record), generation)?, Some(&record));
        if !lease_valid() {
            return Err(AcquireError::LeaseInvalid);
        }
        let attempted = self.mine(
            generation,
            self.acquiring(inherited, Some(&record), idle_origin_ms, &Naming::default())?,
        );
        let written = self
            .bucket
            .replace(key, checked(&attempted)?, &version)
            .await;
        let version = match written {
            Ok(version) => version,
            Err(_) => {
                self.read_back(key, &attempted, Some((version, record)))
                    .await?
            }
        };
        Ok(self.hold_of(key, version, None, inherited, &attempted))
    }

    /// After an acquisition's write failed, which may have landed (a reply
    /// lost; a client's retry meeting the landed write, S3's 409 then
    /// 412): the record, read back. Naming this process at `generation`,
    /// it is this write (only this process writes its instance, one
    /// acquisition of a key at a time, and the generation is this
    /// attempt's): its version. Replaced since the read before the write
    /// (`before`: its version, `None` for an absent record) by another
    /// live holder, the race is lost: `Held`. Anything else stays
    /// unresolved, the record unchanged above all: the write may still be
    /// in flight, and land. The unresolved acquire carries the record the
    /// write was conditioned on, for the resolver.
    async fn read_back(
        &self,
        key: &str,
        attempted: &OwnerRecord,
        before: Option<(Version, OwnerRecord)>,
    ) -> Result<Version, AcquireError> {
        let generation = attempted.generation;
        let (before_version, before) = before.unzip();
        let unresolved = AcquireError::Unresolved {
            generation,
            before: before.map(Box::new),
        };
        let Ok(Some((body, version))) = self.bucket.get(key).await else {
            return Err(unresolved);
        };
        if before_version.as_ref() == Some(&version) {
            return Err(unresolved);
        }
        let decoded = OwnerRecord::decode(&body);
        // This attempt's write only if exactly its bytes (holder,
        // generation and, in version 2, the requirement it carried).
        let exact = decoded.as_ref() == Some(attempted);
        match decoded.and_then(|r| r.holder.map(|h| (h, r.generation))) {
            Some(((node, instance), g)) if node == self.node && instance == self.instance => {
                if g == generation && exact {
                    Ok(version)
                } else {
                    Err(unresolved)
                }
            }
            Some(((node, instance), _)) => {
                let LeaseRead::Read(obj) = self.read_lease_back(&node).await else {
                    return Err(unresolved);
                };
                if frees(&instance, obj.as_ref(), self.clock.now_ms(), &self.config) {
                    Err(unresolved)
                } else {
                    Err(AcquireError::Held { node, instance })
                }
            }
            None => Err(unresolved),
        }
    }

    /// Where to send a request for the actor at `key` (routing, ADR 0020
    /// section 3): one read of the record, never of a node lease. The node
    /// it names if that is another node and `live(node, instance)` (the
    /// caller's membership view) says that process is live; `None` to try
    /// here: no record, nobody, this node (any instance), or a holder the
    /// view does not show live, which an acquisition then checks with a
    /// fresh read. A hint only: it grants nothing.
    pub async fn other_owner(
        &self,
        key: &str,
        live: impl Fn(&str, &str) -> bool,
    ) -> Result<Option<String>, AcquireError> {
        Ok(match self.route(key, live).await? {
            Route::Owner(node) => Some(node),
            Route::Nobody | Route::Named => None,
        })
    }

    /// [`Self::other_owner`]'s single read, in three answers (ADR 0041,
    /// section 1): another live node holds it, nobody does (no record, or
    /// a released one), or the record names a node this read does not
    /// send to (this node, any instance, or a holder not live in the
    /// view). Only [`Route::Nobody`] may lead to a placement.
    pub async fn route(
        &self,
        key: &str,
        live: impl Fn(&str, &str) -> bool,
    ) -> Result<Route, AcquireError> {
        let Some((body, _)) = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?
        else {
            return Ok(Route::Nobody);
        };
        // A removal under way: tried here, where the acquisition waits for
        // it or finishes it.
        if crate::removal::Mark::decode(&body).is_some() {
            return Ok(Route::Named);
        }
        let record = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
        Ok(match record.holder {
            None => Route::Nobody,
            Some((node, instance)) if node != self.node && live(&node, &instance) => {
                Route::Owner(node)
            }
            Some(_) => Route::Named,
        })
    }

    /// Releases a hold: the record names nobody, generation kept, `If-Match`
    /// on the hold's version only (never a version read later). It keeps
    /// what ADR 0046's rules 3 and 5 say ([`crate::hold_cell::Peers`]): an
    /// unresolved tail, or a witness with a backlog as a tail at the
    /// hold's generation. A release that must keep one and cannot be
    /// written in version 3 stays [`Released::Pending`] (rule 7).
    pub async fn release(&self, hold: &Hold) -> Released {
        self.release_written(hold).await.0
    }

    /// [`Self::release`], with the version the release wrote when this
    /// write's own answer says it landed (`None` for every other outcome):
    /// what an idle pass (ADR 0042, section 3) remembers, to take the
    /// record later only if it is still that one.
    pub async fn release_written(&self, hold: &Hold) -> (Released, Option<Version>) {
        let answer = self.release_answer(hold).await;
        (answer.released, answer.written)
    }

    /// [`Self::release_written`], with what the read after a conflict
    /// found when it judged the release superseded
    /// ([`ReleaseAnswer::read_back`]): a caller that tells a release
    /// landed with its answer lost from a superseded one judges on that
    /// read, and sends none of its own (#724).
    pub async fn release_answer(&self, hold: &Hold) -> ReleaseAnswer {
        // ADR 0035, section 1: a hold acquired in version 2 releases with
        // what it froze (complete if verified, else what it inherited,
        // stamp unchanged) and its carried idle origin.
        let mut recorded = hold.head.recorded.then(|| {
            Requirement::stored(Requirement::frozen(hold), false, hold.head.idle_since_ms)
        });
        // ADR 0046, rules 3, 5 and 7: the tail it keeps, in version 3 or
        // not written at all.
        let Ok(tail) = hold.head.peers.released_tail(hold.generation) else {
            return ReleaseAnswer::PENDING;
        };
        if let Some(tail) = tail {
            match recorded.as_mut() {
                Some(r) if self.witness_format() => r.tail = Some(tail),
                _ => return ReleaseAnswer::PENDING,
            }
        }
        // Never a record no reader could decode (a permanent refusal of
        // the actor), nor one that decodes to less: kept pending, nothing
        // written.
        let Ok(body) = checked(&OwnerRecord {
            holder: None,
            generation: hold.generation,
            recorded,
        }) else {
            return ReleaseAnswer::PENDING;
        };
        match self
            .bucket
            .replace(&hold.key, body.clone(), &hold.version)
            .await
        {
            Ok(version) => ReleaseAnswer::sent(Released::Released, Some(version)),
            Err(BucketError::Unavailable(_)) => ReleaseAnswer::PENDING,
            Err(BucketError::Conflict) => {
                // The hold was writing its own record again, and that write
                // landed with the hold not knowing: the record is exactly
                // the attempt, under a version the hold never took. The
                // release is sent again on that version. It writes what it
                // would have: nothing was acknowledged on a witness since
                // the attempt started.
                if let Some(version) = self.attempt_landed(hold).await {
                    return match self.bucket.replace(&hold.key, body, &version).await {
                        Ok(version) => ReleaseAnswer::sent(Released::Released, Some(version)),
                        Err(BucketError::Unavailable(_)) => ReleaseAnswer::PENDING,
                        Err(BucketError::Conflict) => {
                            self.still_this_hold(&hold.key, hold.generation).await
                        }
                    };
                }
                self.still_this_hold(&hold.key, hold.generation).await
            }
        }
    }

    /// The record a hold at `generation` writes over its own for
    /// `attempt`: this holder, the same generation, the attempt's pointer
    /// and head. The head is a lower bound set at the hold's generation: a
    /// takeover inherits it, and does not restore below it.
    fn rewritten(
        &self,
        generation: u64,
        inherited: Option<&Requirement>,
        attempt: &crate::hold_cell::Attempt,
    ) -> OwnerRecord {
        let set_at = generation;
        #[cfg(madsim)]
        let set_at = if self.fault == OwnersFault::RewriteKeepsSetAt {
            inherited.map_or(0, |r| r.set_at)
        } else {
            set_at
        };
        #[cfg(not(madsim))]
        let _ = inherited;
        self.mine(
            generation,
            Some(RecordedHead {
                head: attempt.head,
                set_at,
                completeness: crate::recorded_head::Completeness::LowerBound,
                idle_since_ms: attempt.idle_since_ms,
                witness: attempt.witness,
                tail: None,
            }),
        )
    }

    /// The version of the record at `hold`'s key if it is exactly the
    /// record `hold` was writing over its own (one read): only that write
    /// gives those bytes, since a tenure never writes a record twice.
    async fn attempt_landed(&self, hold: &Hold) -> Option<Version> {
        #[cfg(madsim)]
        if self.fault == OwnersFault::ReleaseIgnoresAttempt {
            return None;
        }
        let attempt = hold.head.peers.rewrite.filter(|a| a.sent)?;
        let body =
            checked(&self.rewritten(hold.generation, hold.head.inherited.as_ref(), &attempt))
                .ok()?;
        match self.bucket.get(&hold.key).await {
            Ok(Some((found, version))) if found == body => Some(version),
            _ => None,
        }
    }

    /// The first step of a hold's second write of its record (ADR 0046,
    /// the holder's second write): the hold in `cell` records that it is
    /// about to name `witness`, or none, at its own generation
    /// ([`crate::hold_cell::rewriting`]), with its acknowledged head as
    /// the record's. Nothing is sent. The caller holds the backlog's lock,
    /// if the tenure has one, and saw it allow this
    /// ([`crate::backlog::Queue::rewritable`]).
    ///
    /// # Errors
    /// Why not: see [`crate::hold_cell::NoRewrite`]. Any rewrite needs the
    /// recorded-head format and the app's floor read at 0.13 or above
    /// ([`Self::may_rewrite`]); one that names a witness also needs the
    /// gate of `wasmkeep-owner 3` read open, and never names this node.
    pub fn rewriting(
        &self,
        cell: &std::sync::Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        witness: Option<crate::recorded_head::Witness>,
    ) -> Result<crate::hold_cell::Attempt, crate::hold_cell::NoRewrite> {
        use crate::hold_cell::NoRewrite;
        if !self.recorded_head()
            || !self.may_rewrite(witness.is_some())
            || witness.is_some_and(|w| w.node.as_str() == self.node)
        {
            return Err(NoRewrite::Gate);
        }
        #[cfg(madsim)]
        {
            crate::hold_cell::rewriting_with(
                cell,
                valid,
                witness,
                crate::hold_cell::RewriteFault {
                    names_again: self.fault == OwnersFault::NamesAgain,
                    none_again: self.fault == OwnersFault::NoneAgain,
                    keeps_head: self.fault == OwnersFault::RewriteKeepsHead,
                    with_backlog: self.fault == OwnersFault::RewriteWithBacklog,
                },
            )
        }
        #[cfg(not(madsim))]
        crate::hold_cell::rewriting(cell, valid, witness)
    }

    /// Sends the attempt the hold in `cell` recorded ([`Self::rewriting`]):
    /// one conditional write on the hold's own version, as its release is,
    /// `lease_valid` asked right before it. A takeover that read the
    /// record before this write fails its condition once this landed; this
    /// write fails its own once a takeover landed.
    ///
    /// The answer, or one read back, decides: the write's own answer or
    /// exactly the attempted bytes confirm it, and the hold takes the new
    /// version and pointer ([`crate::hold_cell::renamed`]); a record of
    /// another holder, a released one or none ends the hold; anything else
    /// is unresolved, and the caller sends this again: the same bytes on
    /// the same condition, since the attempt and the hold's version are
    /// unchanged. Whichever copy lands first makes every other fail, as
    /// the tenure never writes the old record's bytes again.
    pub async fn rewrite(
        &self,
        cell: &std::sync::Mutex<Option<Hold>>,
        lease_valid: impl Fn() -> bool,
    ) -> Rewritten {
        let peek = |cell: &std::sync::Mutex<Option<Hold>>| {
            cell.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
                .and_then(|h| {
                    h.head
                        .peers
                        .rewrite
                        .map(|a| (h.generation, h.head.inherited, a))
                })
        };
        let Some((generation, inherited, attempt)) = peek(cell) else {
            return Rewritten::NotSent;
        };
        if !self.recorded_head() || !self.may_rewrite(attempt.witness.is_some()) {
            return Rewritten::NotSent;
        }
        let Ok(body) = checked(&self.rewritten(generation, inherited.as_ref(), &attempt)) else {
            return Rewritten::NotSent;
        };
        let Ok(hold) = crate::hold_cell::rewrite_sending(cell, &lease_valid) else {
            return Rewritten::NotSent;
        };
        // One writer of a hold's record at a time (the caller's lock): the
        // attempt marked sent is the one read above.
        let same = hold
            .head
            .peers
            .rewrite
            .is_some_and(|a| a.witness == attempt.witness && a.head == attempt.head);
        if !same || hold.generation != generation {
            return Rewritten::Unresolved;
        }
        let confirmed = |version: Version| {
            // Late: the hold ended meanwhile, with the attempt in it.
            let _ = crate::hold_cell::renamed(cell, version);
            Rewritten::Written
        };
        match self
            .bucket
            .replace(&hold.key, body.clone(), &hold.version)
            .await
        {
            Ok(version) => confirmed(version),
            Err(_) => match self.bucket.get(&hold.key).await {
                Ok(Some((found, version))) if found == body => confirmed(version),
                Ok(Some((found, _))) => match OwnerRecord::decode(&found) {
                    Some(r)
                        if r.generation == hold.generation
                            && r.holder
                                .as_ref()
                                .is_some_and(|(n, i)| n == &self.node && i == &self.instance) =>
                    {
                        Rewritten::Unresolved
                    }
                    Some(_) => Rewritten::Superseded,
                    // Not a record (a migration's tombstone, bytes no reader
                    // decodes): proof of nothing.
                    None => Rewritten::Unresolved,
                },
                Ok(None) => Rewritten::Superseded,
                Err(_) => Rewritten::Unresolved,
            },
        }
    }

    /// Whether the record at `key` still names this instance at
    /// `generation` (one read): the safeguard re-read of a parked hold
    /// (ADR 0024, section 5). `Ok(false)` once it names anything else, or
    /// no record exists; `Err` if the bucket did not answer
    /// (`Unavailable`) or the record cannot be decoded (`Corrupt`: proof of
    /// nothing, so a caller keeps what it holds).
    pub async fn still_names_this(&self, key: &str, generation: u64) -> Result<bool, AcquireError> {
        let Some((body, _)) = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?
        else {
            return Ok(false);
        };
        // A removal's mark names nobody.
        if crate::removal::Mark::decode(&body).is_some() {
            return Ok(false);
        }
        let r = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
        Ok(r.generation == generation
            && r.holder
                .as_ref()
                .is_some_and(|(n, i)| n == &self.node && i == &self.instance))
    }

    /// The record at `key`, read once, if it names nobody at `generation`:
    /// its version (ADR 0042, a release whose answer was lost). Within one
    /// incarnation of the app only a release of the record the hold at
    /// `generation` acquired writes that state: every acquisition writes a
    /// new generation naming its holder, a release keeps its hold's
    /// generation, and a record's generation never goes down. Two writers
    /// can release it, both of this instance from the same state with no
    /// hold in between: that hold's own release, and the resolver of an
    /// earlier attempt of this instance at `generation` still unresolved
    /// (`holds::retry`), once the hold is out of its cell. `Ok(None)` for
    /// any other record or none; `Err` if the bucket did not answer or the
    /// record is unreadable.
    pub async fn released_at(
        &self,
        key: &str,
        generation: u64,
    ) -> Result<Option<Version>, AcquireError> {
        let Some((body, version)) = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?
        else {
            return Ok(None);
        };
        if crate::removal::Mark::decode(&body).is_some() {
            return Ok(None);
        }
        let record = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
        Ok((record.holder.is_none() && record.generation == generation).then_some(version))
    }

    /// Whether the record at `key` names this instance at any generation
    /// (one read): after a release found the record moved on, whether the
    /// actor is still this node's (a wake of it whose write landed
    /// unanswered, which its resolver releases, ADR 0024 section 3). `Err`
    /// if the bucket did not answer or the record is unreadable.
    pub async fn names_this_instance(&self, key: &str) -> Result<bool, AcquireError> {
        let Some((body, _)) = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?
        else {
            return Ok(false);
        };
        if crate::removal::Mark::decode(&body).is_some() {
            return Ok(false);
        }
        let record = OwnerRecord::decode(&body).ok_or(AcquireError::Corrupt)?;
        Ok(record
            .holder
            .is_some_and(|(n, i)| n == self.node && i == self.instance))
    }

    /// After a conflict: `Superseded` unless the record still names this
    /// instance at `generation` (then the release may still be needed),
    /// with what the read found ([`ReadBack`]); `Pending` with no answer.
    async fn still_this_hold(&self, key: &str, generation: u64) -> ReleaseAnswer {
        let superseded = |read| ReleaseAnswer::read(Released::Superseded, Some(read));
        match self.bucket.get(key).await {
            Ok(Some((body, version))) => {
                if crate::removal::Mark::decode(&body).is_some() {
                    return superseded(ReadBack::Other);
                }
                match OwnerRecord::decode(&body) {
                    Some(r)
                        if r.generation == generation
                            && r.holder
                                .as_ref()
                                .is_some_and(|(n, i)| n == &self.node && i == &self.instance) =>
                    {
                        ReleaseAnswer::PENDING
                    }
                    Some(r) if r.generation == generation && r.holder.is_none() => {
                        superseded(ReadBack::ReleasedAt(version))
                    }
                    Some(_) => superseded(ReadBack::Other),
                    None => superseded(ReadBack::Unreadable),
                }
            }
            Ok(None) => superseded(ReadBack::Other),
            Err(_) => ReleaseAnswer::PENDING,
        }
    }

    /// Resolves an unresolved acquire at `generation`, when no hold for the
    /// actor exists here (the caller holds the actor's lock): if the record
    /// names this instance at that generation, it landed: release it.
    /// `Pending` means call it again: it reads the record afresh, which is
    /// equivalent to retrying with the version it read (only this instance
    /// writes this instance at that generation).
    ///
    /// With `wait`, a record that is still `before` (the one the write was
    /// conditioned on; `None`: still absent) gives `Unchanged`: the write
    /// may still land, so the entry stays. Without it (its time is up, and
    /// this read was issued after), that record ends the entry, as does
    /// any other. A record's content never comes back once it changed
    /// (every acquisition raises the generation, a release keeps it and
    /// names nobody), so an equal record is the same state; a version token
    /// is never compared.
    pub async fn resolve(
        &self,
        key: &str,
        generation: u64,
        before: Option<&OwnerRecord>,
        wait: bool,
    ) -> Released {
        match self.bucket.get(key).await {
            Ok(Some((body, version))) => match OwnerRecord::decode(&body) {
                // A version 2 attempt of this process that landed: released
                // with the requirement its bytes carried (ADR 0035, section
                // 2), never reconstructed from an older floor. In an app
                // that has not enabled the format, never released over.
                Some(r)
                    if r.recorded.is_some()
                        && r.generation == generation
                        && r.holder
                            .as_ref()
                            .is_some_and(|(n, i)| n == &self.node && i == &self.instance) =>
                {
                    if !self.recorded_head() {
                        return Released::Pending;
                    }
                    let hold = Hold {
                        key: key.to_owned(),
                        generation,
                        version,
                        previous: None,
                        head: HoldHead {
                            acknowledged: None,
                            inherited: Requirement::of_record(&r),
                            recorded: true,
                            idle_since_ms: r.recorded.as_ref().and_then(|x| x.idle_since_ms),
                            // ADR 0046: what its bytes carried is kept, as
                            // by any hold that says nothing (a tail, or its
                            // witness as a tail at this generation): a hold
                            // of this instance at this generation may have
                            // acknowledged on that witness before it left
                            // its cell.
                            peers: crate::hold_cell::Peers {
                                witness: r.witness().copied(),
                                tail: r.tail().copied(),
                                ..Default::default()
                            },
                        },
                    };
                    self.release(&hold).await
                }
                Some(r)
                    if r.generation == generation
                        && r.holder
                            .as_ref()
                            .is_some_and(|(n, i)| n == &self.node && i == &self.instance) =>
                {
                    let hold = Hold {
                        key: key.to_owned(),
                        generation,
                        version,
                        previous: None,
                        head: Default::default(),
                    };
                    self.release(&hold).await
                }
                Some(r) if wait && before == Some(&r) => Released::Unchanged,
                _ => Released::Superseded,
            },
            Ok(None) if wait && before.is_none() => Released::Unchanged,
            Ok(None) => Released::Superseded,
            Err(_) => Released::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> LeaseConfig {
        LeaseConfig::default_safe()
    }

    #[test]
    fn node_lease_objects_round_trip() {
        for o in [
            NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("ab12".into()),
                written_at_ms: 42,
            },
            NodeLeaseObject {
                state: NodeState::Fenced,
                instance: None,
                written_at_ms: 7,
            },
        ] {
            assert_eq!(NodeLeaseObject::decode(&o.encode()), Some(o));
        }
        assert_eq!(NodeLeaseObject::decode(b"wasmkeep-node 2\nx\n"), None);
    }

    /// A write whose condition failed over another writer's object says
    /// which writer it found.
    #[test]
    fn a_lost_lease_says_what_replaced_it() {
        use crate::lease::tests::{At, Mem, run};
        let fenced = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: Some("i1".into()),
            written_at_ms: 1,
        }
        .encode();
        let released = NodeLeaseObject {
            state: NodeState::Released,
            instance: Some("i1".into()),
            written_at_ms: 1,
        }
        .encode();
        let twin = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i2".into()),
            written_at_ms: 1,
        }
        .encode();
        let cases: [(Option<&[u8]>, LostCause); 6] = [
            (Some(&fenced), LostCause::Fenced),
            (Some(&released), LostCause::Released),
            (Some(&twin), LostCause::OtherProcess),
            (None, LostCause::Deleted),
            (
                Some(b"wasmkeep-node 2\na\nhttp://a\n0.0.0\n1\nt/\n"),
                LostCause::Unreadable,
            ),
            (Some(b"garbage"), LostCause::Unreadable),
        ];
        for (body, cause) in cases {
            let mem = Mem::default();
            let t = std::cell::Cell::new(1_000);
            let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
            run(lease.start(None)).unwrap();
            mem.overwrite("nodes/a", body);
            assert_eq!(run(lease.renew()), Err(NodeLeaseError::Lost(cause)));
        }
        // A start whose condition fails says the same.
        let mem = Mem::default();
        let t = std::cell::Cell::new(1_000);
        mem.overwrite("nodes/a", Some(&twin));
        let (_, stale) = run((&mem).get("nodes/a")).unwrap().unwrap();
        mem.overwrite("nodes/a", Some(&fenced));
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        assert_eq!(
            run(lease.start(Some(&stale))),
            Err(NodeLeaseError::Lost(LostCause::Fenced))
        );
        // And a lease never written has nothing to renew.
        assert_eq!(
            run(lease.renew()),
            Err(NodeLeaseError::Lost(LostCause::NotHeld))
        );
    }

    #[test]
    fn owner_records_round_trip() {
        for r in [
            OwnerRecord {
                holder: Some(("a".into(), "i1".into())),
                generation: 3,
                recorded: None,
            },
            OwnerRecord {
                holder: None,
                generation: 9,
                recorded: None,
            },
        ] {
            assert_eq!(OwnerRecord::decode(&r.encode()), Some(r));
        }
    }

    /// #684: an acquisition record not set below its generation, which no
    /// acquisition writes, is reported before debug builds assert, and a
    /// release build falls back to counting it as the tenure's "no
    /// witness". One set below, or with no recorded head, is not reported.
    #[test]
    fn an_acquisition_not_set_below_its_generation_is_reported() {
        use crate::lease::tests::{At, Mem};
        use std::cell::Cell;
        use std::sync::Arc;
        use std::sync::Mutex;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let seen: Arc<Mutex<Vec<OwnersEvent>>> = Arc::default();
        let into = Arc::clone(&seen);
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg())
            .with_report(move |e| into.lock().unwrap().push(e.clone()));
        let record = |set_at: Option<u64>| OwnerRecord {
            holder: Some(("a".into(), "i1".into())),
            generation: 5,
            recorded: set_at.map(|set_at| RecordedHead {
                set_at,
                ..RecordedHead::UNKNOWN
            }),
        };
        assert!(a.set_below("owners/x", &record(Some(0))));
        assert!(a.set_below("owners/x", &record(Some(4))));
        assert!(!a.set_below("owners/x", &record(None)));
        assert!(seen.lock().unwrap().is_empty());
        let at = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            a.set_below("owners/x", &record(Some(5)))
        }));
        // Debug builds assert after reporting; a release build falls back.
        assert_eq!(at.is_err(), cfg!(debug_assertions), "{at:?}");
        if let Ok(below) = at {
            assert!(!below);
        }
        assert_eq!(
            *seen.lock().unwrap(),
            [OwnersEvent::AcquiredNotSetBelow {
                key: "owners/x".into(),
                generation: 5,
                set_at: 5,
            }]
        );
    }

    #[test]
    fn the_lease_writes_carry_the_payload_and_a_fence_keeps_it() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let payload = b"a\nhttp://a:1\n0.1.0\n".to_vec();
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        lease.set_payload(payload.clone());
        run(lease.start(None)).unwrap();
        let body = run((&mem).get("nodes/a")).unwrap().unwrap().0;
        assert_eq!(&body[body.len() - payload.len()..], &payload[..]);
        assert_eq!(tail(&body), &payload[..]);
        let o = NodeLeaseObject::decode(&body).unwrap();
        assert_eq!((o.state, o.written_at_ms), (NodeState::Live, 1_000));

        // A fence changes the state line only.
        t.set(1_000 + 15_001);
        let f = run(fence(&&mem, &At(&t), &cfg(), "nodes/a", "i1", 1_000));
        assert_eq!(f, Fence::Fenced);
        let fenced = run((&mem).get("nodes/a")).unwrap().unwrap().0;
        assert_eq!(tail(&fenced), &payload[..]);
        assert_eq!(
            NodeLeaseObject::decode(&fenced).unwrap(),
            NodeLeaseObject {
                state: NodeState::Fenced,
                ..o
            }
        );

        // A release keeps it too.
        let mut b = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        b.set_payload(payload.clone());
        run(b.start(None)).unwrap();
        run(b.release()).unwrap();
        let released = run((&mem).get("nodes/b")).unwrap().unwrap().0;
        assert_eq!(tail(&released), &payload[..]);
        assert_eq!(
            NodeLeaseObject::decode(&released).unwrap().state,
            NodeState::Released
        );
    }

    #[test]
    fn without_a_payload_the_body_is_the_three_lease_lines() {
        let o = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i1".into()),
            written_at_ms: 5,
        };
        assert_eq!(o.encode(), b"wasmkeep-node 3\nlive i1\n5\n");
        assert_eq!(tail(&o.encode()), b"");
    }

    #[test]
    fn a_node_is_fenced_only_after_a_full_watch_of_an_unchanged_object() {
        // Window: 10 s / 3 + 2 s = 5.333 s. The watched objects were all
        // written long before `B`, so they are stale by ttl plus grace
        // throughout; the watch alone decides here.
        const B: u64 = 20_000;
        let mut w = FenceWatch::new(&cfg(), 2_000);
        let window = 5_333;
        // Never before this node's own lease is valid.
        assert!(!w.observe("a", "i1", 100, B));
        w.own_lease(Some(B + 1_000_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        assert!(!w.observe("a", "i1", 100, B + (window - 1)));
        assert!(w.observe("a", "i1", 100, B + (window)));
        // It starts over after an attempt.
        assert!(!w.observe("a", "i1", 100, B + (window + 1)));

        // A new write restarts the watch, and so does another instance.
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(B + 1_000_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        assert!(!w.observe("a", "i1", 200, B + (window)));
        assert!(!w.observe("a", "i2", 200, B + (2 * window)));
        assert!(w.observe("a", "i2", 200, B + (3 * window)));

        // A lapse of this node's lease: the wait counts from its renewal,
        // however long the other object has been watched.
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(B + 1_000_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        w.own_lease(None, B + 10_000);
        assert!(!w.observe("a", "i1", 100, B + 10_000));
        w.own_lease(Some(B + 1_000_000), B + 20_000);
        assert!(!w.observe("a", "i1", 100, B + (20_000 + window - 1)));
        assert!(w.observe("a", "i1", 100, B + (20_000 + window)));

        // A lapse that starts and ends inside one renewal: the lease ran
        // out at 8 s, and the next acknowledgement is seen at 9 s. Seen
        // valid before and after, it is still a lapse: the wait restarts.
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(B + 8_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        w.own_lease(Some(B + 17_000), B + 9_000);
        assert!(!w.observe("a", "i1", 100, B + 9_000));
        assert!(!w.observe("a", "i1", 100, B + (9_000 + window - 1)));
        assert!(w.observe("a", "i1", 100, B + (9_000 + window)));
        // A renewal acknowledged in time is not a lapse.
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(B + 8_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        w.own_lease(Some(B + 11_000), B + 3_000);
        assert!(w.observe("a", "i1", 100, B + (window)));
        // Past its validity with no new acknowledgement: invalid.
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(B + 8_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        w.own_lease(Some(B + 8_000), B + 8_000);
        assert!(!w.observe("a", "i1", 100, B + 8_000));

        // Watches are per node.
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(B + 1_000_000), B);
        assert!(!w.observe("a", "i1", 100, B));
        assert!(!w.observe("b", "i9", 100, B));
        assert!(w.observe("a", "i1", 100, B + (window)));
        w.forget("b");
        assert!(!w.observe("b", "i9", 100, B + (window)));
    }

    /// The watch is never ready before the watched object's `written_at`
    /// plus ttl and grace has passed on this clock: `fence` would refuse
    /// then, and the watch would start over each time, delaying every
    /// fence by a window (review B1). Waiting keeps the watch.
    #[test]
    fn the_watch_is_never_ready_before_the_object_is_stale() {
        let window = 5_333;
        let stale = cfg().ttl_ms() + cfg().grace_ms(); // 15 s
        let mut w = FenceWatch::new(&cfg(), 2_000);
        w.own_lease(Some(1_000_000), 0);
        // Last written at 1 s, first seen at 1 s.
        assert!(!w.observe("a", "i1", 1_000, 1_000));
        // The window has passed, the object is not stale yet: not ready,
        // and still watched.
        assert!(!w.observe("a", "i1", 1_000, 1_000 + window));
        assert!(!w.observe("a", "i1", 1_000, 1_000 + stale));
        // Past its written_at plus ttl and grace: ready at once, with no
        // second window.
        assert!(w.observe("a", "i1", 1_000, 1_000 + stale + 1));
    }

    /// `wasmkeep cluster fence`: over a live object (fields kept), creating
    /// one when absent, nothing over a fence or an old format.
    #[test]
    fn an_operator_fences_a_node_or_its_missing_object() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(5_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        lease.set_payload(b"a\nhttp://a\n".to_vec());
        run(lease.start(None)).unwrap();
        t.set(9_000);
        assert_eq!(
            run(operator_fence(
                &&mem,
                &At(&t),
                "nodes/a",
                FenceCreate::by_client(1_000)
            )),
            Ok(OperatorFence::Fenced {
                written_at_ms: 5_000,
                instance: Some("i1".into()),
                created: false
            })
        );
        let (body, _) = run((&mem).get("nodes/a")).unwrap().unwrap();
        assert_eq!(tail(&body), b"a\nhttp://a\n");
        // The node's next write fails: lost.
        assert_eq!(
            run(lease.renew()),
            Err(NodeLeaseError::Lost(LostCause::Fenced))
        );
        // Again: already fenced, nothing written.
        assert_eq!(
            run(operator_fence(
                &&mem,
                &At(&t),
                "nodes/a",
                FenceCreate::by_client(1_000)
            )),
            Ok(OperatorFence::NotLive {
                state: NodeState::Fenced,
                written_at_ms: 5_000
            })
        );
        // Absent: created at the operator's clock dated ahead, naming no
        // instance.
        assert_eq!(
            run(operator_fence(
                &&mem,
                &At(&t),
                "nodes/b",
                FenceCreate::by_client(1_000)
            )),
            Ok(OperatorFence::Fenced {
                written_at_ms: 10_000,
                instance: None,
                created: true
            })
        );
        // A clock behind the bucket's: the created fence moves up, never down;
        // a node's own fence is left alone.
        assert_eq!(run(raise_created_fence(&&mem, "nodes/b", 12_000)), Ok(true));
        assert_eq!(
            run(raise_created_fence(&&mem, "nodes/b", 11_000)),
            Ok(false)
        );
        let (body, _) = run((&mem).get("nodes/b")).unwrap().unwrap();
        assert_eq!(
            NodeLeaseObject::decode(&body).unwrap().written_at_ms,
            12_000
        );
        assert_eq!(
            run(raise_created_fence(&&mem, "nodes/a", 99_000)),
            Ok(false)
        );
        // An old format: refused.
        run((&mem).create("nodes/c", b"wasmkeep-node 2\nc\nhttp://c\n".to_vec())).unwrap();
        assert_eq!(
            run(operator_fence(
                &&mem,
                &At(&t),
                "nodes/c",
                FenceCreate::by_client(1_000)
            )),
            Ok(OperatorFence::Unreadable)
        );
    }

    /// The first generation is computed only for an absent record (seeding
    /// it may cost a listing); an acquisition from a fenced node names
    /// that node as the previous holder, one from nobody names none.
    #[test]
    fn the_first_generation_is_asked_only_for_a_new_record() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(la.start(None)).unwrap();
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let asked = Cell::new(0);
        let seed = async || {
            asked.set(asked.get() + 1);
            Ok(41)
        };
        let hold = run(a.acquire("owners/x", || true, seed)).unwrap();
        assert_eq!(
            (hold.generation, asked.get(), hold.previous.clone()),
            (41, 1, None)
        );
        assert_eq!(run(a.release(&hold)), Released::Released);
        let again = run(a.acquire("owners/x", || true, async || panic!("asked again"))).unwrap();
        assert_eq!((again.generation, again.previous.clone()), (42, None));
        // A seed that fails writes nothing.
        assert_eq!(
            run(a.acquire("owners/y", || true, async || Err(AcquireError::Unavailable))),
            Err(AcquireError::Unavailable)
        );
        assert_eq!(run(b.other_owner("owners/y", |_, _| true)), Ok(None));
        // a is fenced (its written_at, 1 000, plus ttl and grace passed):
        // b takes x over, and the hold says from whom.
        t.set(1_000 + cfg().ttl_ms() + cfg().grace_ms() + 1);
        let key = "nodes/a";
        assert_eq!(
            run(fence(&&mem, &At(&t), &cfg(), key, "i1", 1_000)),
            Fence::Fenced
        );
        run(lb.renew()).unwrap();
        let taken = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(
            (taken.generation, taken.previous),
            (43, Some("a".to_owned()))
        );
    }

    /// An idle expiry's acquisition (ADR 0028, section 4) takes the record
    /// only as the listing showed it: released, at that version. A wake
    /// since the listing (an acquire, or an acquire and its release), a
    /// record naming a holder (this process too) or no record at all
    /// writes nothing.
    #[test]
    fn an_expiry_acquires_only_the_record_the_listing_showed() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(la.start(None)).unwrap();
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let version_of = |key: &str| run((&mem).get(key)).unwrap().unwrap().1;
        // Absent: nothing to expire, nothing created.
        assert_eq!(
            run(b.acquire_unchanged("owners/x", |_| true, || true)),
            Err(AcquireError::Changed)
        );
        assert!(run((&mem).get("owners/x")).unwrap().is_none());
        // Held by a (live): never taken, not even when the version matches.
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let listed = version_of("owners/x");
        assert_eq!(
            run(b.acquire_unchanged("owners/x", |v| *v == listed, || true)),
            Err(AcquireError::Changed)
        );
        assert_eq!(
            run(a.acquire_unchanged("owners/x", |v| *v == listed, || true)),
            Err(AcquireError::Changed),
            "this process's own hold"
        );
        // Released: the listing's version, taken at the next generation.
        assert_eq!(run(a.release(&hold)), Released::Released);
        let listed = version_of("owners/x");
        // A wake after the listing (acquire then release): the record
        // names nobody again, at another version: refused.
        let wake = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(run(a.release(&wake)), Released::Released);
        assert_eq!(
            run(b.acquire_unchanged("owners/x", |v| *v == listed, || true)),
            Err(AcquireError::Changed)
        );
        // Listed again: taken, and the waker's next acquire finds b.
        let listed = version_of("owners/x");
        assert_eq!(
            run(b.acquire_unchanged("owners/x", |v| *v == listed, || false)),
            Err(AcquireError::LeaseInvalid)
        );
        let expired = run(b.acquire_unchanged("owners/x", |v| *v == listed, || true)).unwrap();
        assert_eq!(
            (expired.generation, expired.previous),
            (wake.generation + 1, None)
        );
        assert!(matches!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::Held { .. })
        ));
    }

    /// The idle pass's memory (ADR 0042, section 3): a release gives the
    /// version it wrote, which is the record's version until anything
    /// rewrites it, so an acquisition unchanged on it takes the record,
    /// and on a stale one does not. A release that does not land gives
    /// none.
    #[test]
    fn a_release_gives_the_version_it_wrote() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(la.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let version_of = |key: &str| run((&mem).get(key)).unwrap().unwrap().1;
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        let (released, written) = run(a.release_written(&hold));
        assert_eq!(released, Released::Released);
        assert_eq!(written, Some(version_of("owners/x")));
        // Released again: the record moved on, nothing written.
        assert_eq!(run(a.release_written(&hold)), (Released::Superseded, None));
        let written = written.unwrap();
        let pass = run(a.acquire_unchanged("owners/x", |v| *v == written, || true)).unwrap();
        assert_eq!(pass.generation, hold.generation + 1);
        assert_eq!(run(a.release(&pass)), Released::Released);
        assert_eq!(
            run(a.acquire_unchanged("owners/x", |v| *v == written, || true)),
            Err(AcquireError::Changed),
            "the pass's own release changed the record"
        );
    }

    /// #724: a release that conflicts is judged on the read it made after
    /// the conflict, given back with its answer: a record naming nobody
    /// at the hold's generation (this release, landed with its answer
    /// lost) gives its version; another record, none, or a body that is
    /// not a record, superseded; no answer, pending.
    #[test]
    fn a_superseded_release_gives_back_what_its_read_found() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(la.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let key = "owners/x";
        let hold = run(a.acquire(key, || true, async || Ok(1))).unwrap();
        let answer = run(a.release_answer(&hold));
        assert_eq!(answer.released, Released::Released);
        assert_eq!(answer.read_back, None);
        let written = answer.written.unwrap();
        // Sent again: it conflicts with itself, and its read shows it.
        let answer = run(a.release_answer(&hold));
        assert_eq!(
            (answer.released, answer.written, answer.read_back),
            (
                Released::Superseded,
                None,
                Some(ReadBack::ReleasedAt(written.clone()))
            )
        );
        // Another hold's record (this node's, a generation up).
        let next = run(a.acquire_unchanged(key, |v| *v == written, || true)).unwrap();
        assert_eq!(next.generation, hold.generation + 1);
        let answer = run(a.release_answer(&hold));
        assert_eq!(
            (answer.released, answer.read_back),
            (Released::Superseded, Some(ReadBack::Other))
        );
        // Released a generation up: not this release.
        assert_eq!(run(a.release(&next)), Released::Released);
        assert_eq!(
            run(a.release_answer(&hold)).read_back,
            Some(ReadBack::Other)
        );
        mem.overwrite(
            key,
            Some(b"wasmkeep-owner moved\nstate/t/default/owners/x\n"),
        );
        assert_eq!(
            run(a.release_answer(&hold)).read_back,
            Some(ReadBack::Unreadable)
        );
        mem.overwrite(key, None);
        assert_eq!(
            run(a.release_answer(&hold)).read_back,
            Some(ReadBack::Other)
        );
        mem.fail_get_after.set(Some(0));
        assert_eq!(run(a.release_answer(&hold)), ReleaseAnswer::PENDING);
    }

    /// ADR 0042: the read-back after a superseded release. Only a record
    /// naming nobody at the generation asked gives its version; a holder,
    /// another generation or no record give none; a body that is not a
    /// record (the migration's tombstone), or no answer, is an error.
    #[test]
    fn released_at_gives_the_version_only_of_a_record_naming_nobody_there() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let key = "owners/x";
        let put = |holder: Option<(&str, &str)>, generation| {
            let record = OwnerRecord {
                holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                generation,
                recorded: None,
            };
            mem.overwrite(key, Some(&record.encode()));
        };
        assert_eq!(run(a.released_at(key, 5)), Ok(None), "no record");
        put(Some(("a", "i1")), 5);
        assert_eq!(run(a.released_at(key, 5)), Ok(None), "held at 5");
        put(None, 5);
        let version = run((&mem).get(key)).unwrap().unwrap().1;
        assert_eq!(run(a.released_at(key, 5)), Ok(Some(version)));
        assert_eq!(run(a.released_at(key, 6)), Ok(None), "asked at 6");
        assert_eq!(run(a.released_at(key, 4)), Ok(None), "asked at 4");
        put(None, 4);
        assert_eq!(run(a.released_at(key, 5)), Ok(None), "nobody at 4");
        put(None, 6);
        assert_eq!(run(a.released_at(key, 5)), Ok(None), "nobody at 6");
        mem.overwrite(
            key,
            Some(b"wasmkeep-owner moved\nstate/t/default/owners/x\n"),
        );
        assert_eq!(run(a.released_at(key, 5)), Err(AcquireError::Corrupt));
        mem.fail_get_after.set(Some(0));
        assert_eq!(run(a.released_at(key, 5)), Err(AcquireError::Unavailable));
    }

    /// A write that landed with a failure reported (its reply lost, or a
    /// client retry meeting the landed write: S3's 409 then 412) is read
    /// back: the record names this process at the generation tried, so
    /// the acquisition holds it, with a version that works (it releases).
    /// Whether a record names this process, at any generation (a move of a
    /// parked room asks after a release found the record moved on), and
    /// the parked re-read: an undecodable record is an error for both,
    /// never an answer.
    #[test]
    fn a_record_names_this_process_at_any_generation() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let record = |holder: Option<(&str, &str)>, generation| {
            OwnerRecord {
                holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                generation,
                recorded: None,
            }
            .encode()
        };
        assert_eq!(run(a.names_this_instance("owners/x")), Ok(false));
        for (holder, names) in [
            (Some(("a", "i1")), true),
            (Some(("a", "i0")), false),
            (Some(("b", "i2")), false),
            (None, false),
        ] {
            mem.overwrite("owners/x", Some(&record(holder, 7)));
            assert_eq!(
                run(a.names_this_instance("owners/x")),
                Ok(names),
                "{holder:?}"
            );
        }
        // At another generation than the one asked: still this process,
        // but not the parked hold.
        mem.overwrite("owners/x", Some(&record(Some(("a", "i1")), 7)));
        assert_eq!(run(a.still_names_this("owners/x", 7)), Ok(true));
        assert_eq!(run(a.still_names_this("owners/x", 6)), Ok(false));
        assert_eq!(run(a.still_names_this("owners/y", 6)), Ok(false));
        mem.overwrite("owners/x", Some(b"junk"));
        assert_eq!(
            run(a.names_this_instance("owners/x")),
            Err(AcquireError::Corrupt)
        );
        assert_eq!(
            run(a.still_names_this("owners/x", 7)),
            Err(AcquireError::Corrupt)
        );
        assert_eq!(
            run(a.other_owner("owners/x", |_, _| true)),
            Err(AcquireError::Corrupt)
        );
    }

    #[test]
    fn an_acquire_whose_write_landed_unanswered_holds_it() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(lease.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        // A create (no record yet) reported as a conflict.
        mem.conflict_after_landing.set(true);
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert!(!mem.conflict_after_landing.get(), "the fault fired");
        assert_eq!(hold.generation, 1);
        assert_eq!(run(a.release(&hold)), Released::Released);
        // A replace reported as a conflict, then one whose reply is lost.
        for fault in [&mem.conflict_after_landing, &mem.lose_next_reply] {
            fault.set(true);
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert!(!fault.get(), "the fault fired");
            assert_eq!(run(a.release(&hold)), Released::Released);
        }
    }

    /// A write that met another live holder's record lost a race: the
    /// acquisition names that holder (to forward to), not an unresolved
    /// write. The record naming this node at another generation, or
    /// nobody, is not this write: still unresolved.
    #[test]
    fn an_acquire_that_lost_the_race_names_the_winner() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(la.start(None)).unwrap();
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let record = |holder: Option<(&str, &str)>, generation| {
            OwnerRecord {
                holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                generation,
                recorded: None,
            }
            .encode()
        };
        // On a create, and on a replace.
        for seeded in [false, true] {
            let key = if seeded { "owners/r" } else { "owners/c" };
            if seeded {
                mem.overwrite(key, Some(&record(None, 4)));
            }
            *mem.steal_next.borrow_mut() = Some((key.into(), record(Some(("b", "i2")), 5)));
            assert_eq!(
                run(a.acquire(key, || true, async || Ok(5))),
                Err(AcquireError::Held {
                    node: "b".into(),
                    instance: "i2".into()
                })
            );
        }
        // This node at another generation, or nobody: not this write.
        for other in [record(Some(("a", "i1")), 9), record(None, 9)] {
            mem.overwrite("owners/n", Some(&record(None, 4)));
            *mem.steal_next.borrow_mut() = Some(("owners/n".into(), other));
            assert_eq!(
                run(a.acquire("owners/n", || true, async || Ok(1))),
                Err(AcquireError::Unresolved {
                    generation: 5,
                    before: Some(Box::new(OwnerRecord {
                        holder: None,
                        generation: 4,
                        recorded: None,
                    })),
                })
            );
        }
    }

    /// The read-back's other ways out, each still an unresolved acquire:
    /// the record unchanged since the read before the write (the write
    /// may still be in flight and land), even when its holder's lease
    /// stopped freeing it meanwhile; a rival that its own lease frees; a
    /// failed read of the record, or of the rival's lease.
    #[test]
    fn a_read_back_that_settles_nothing_stays_unresolved() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut la = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(la.start(None)).unwrap();
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let record = |holder: (&str, &str), generation| {
            OwnerRecord {
                holder: Some((holder.0.to_owned(), holder.1.to_owned())),
                generation,
                recorded: None,
            }
            .encode()
        };
        // Each carries the record its write was conditioned on.
        let unresolved = |holder: Option<(&str, &str)>| {
            Err(AcquireError::Unresolved {
                generation: 5,
                before: Some(Box::new(OwnerRecord {
                    holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                    generation: 4,
                    recorded: None,
                })),
            })
        };
        // b's older instance i1 holds it (freed by b's live lease as i2);
        // the write does not land, and b's lease is rewritten released
        // meanwhile: the same record no longer reads as free, yet it is
        // the one the write was conditioned on, not a rival's.
        let released = NodeLeaseObject {
            state: NodeState::Released,
            instance: Some("i2".into()),
            written_at_ms: 1_000,
        }
        .encode();
        mem.overwrite("owners/u", Some(&record(("b", "i1"), 4)));
        mem.refuse_next_write.set(true);
        *mem.steal_next.borrow_mut() = Some(("nodes/b".into(), released));
        assert_eq!(
            run(a.acquire("owners/u", || true, async || Ok(1))),
            unresolved(Some(("b", "i1")))
        );
        // A rival its own lease frees (b restarted as i3; the rival is i2).
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i3", cfg());
        mem.overwrite("nodes/b", None);
        run(lb.start(None)).unwrap();
        mem.overwrite(
            "owners/f",
            Some(
                &OwnerRecord {
                    holder: None,
                    generation: 4,
                    recorded: None,
                }
                .encode(),
            ),
        );
        *mem.steal_next.borrow_mut() = Some(("owners/f".into(), record(("b", "i2"), 5)));
        assert_eq!(
            run(a.acquire("owners/f", || true, async || Ok(1))),
            unresolved(None)
        );
        // A failed read of the record (the second read), then of the
        // rival's lease (the third).
        for after in [1, 2] {
            let key = format!("owners/g{after}");
            mem.overwrite(
                &key,
                Some(
                    &OwnerRecord {
                        holder: None,
                        generation: 4,
                        recorded: None,
                    }
                    .encode(),
                ),
            );
            *mem.steal_next.borrow_mut() = Some((key.clone(), record(("b", "i3"), 5)));
            mem.fail_get_after.set(Some(after));
            assert_eq!(
                run(a.acquire(&key, || true, async || Ok(1))),
                unresolved(None),
                "{after}"
            );
            assert_eq!(mem.fail_get_after.get(), None, "the read failed");
        }
    }

    #[test]
    fn routing_reads_the_record_and_trusts_only_a_live_holder() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(lease.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let anyone = |_: &str, _: &str| true;
        assert_eq!(run(b.other_owner("owners/x", anyone)), Ok(None));
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        // Another node, live in the view: forward there.
        assert_eq!(
            run(b.other_owner("owners/x", |n, i| n == "a" && i == "i1")),
            Ok(Some("a".into()))
        );
        // Not live in the view (gone, fenced, or restarted as i9): here.
        assert_eq!(run(b.other_owner("owners/x", |_, i| i == "i9")), Ok(None));
        // This node itself: here.
        assert_eq!(run(a.other_owner("owners/x", anyone)), Ok(None));
        // Released: nobody, here.
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert_eq!(run(b.other_owner("owners/x", anyone)), Ok(None));
    }

    /// ADR 0041, section 1: the same single read answers who holds the
    /// actor in three ways; only "nobody" (no record, or a released one)
    /// may lead to a placement. A record naming any node, live or not,
    /// this one included, is "named".
    #[test]
    fn routing_tells_nobody_from_a_named_holder() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(lease.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let anyone = |_: &str, _: &str| true;
        assert_eq!(run(b.route("owners/x", anyone)), Ok(Route::Nobody));
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(
            run(b.route("owners/x", |n, i| n == "a" && i == "i1")),
            Ok(Route::Owner("a".into()))
        );
        // Not live in the view: named, so never placed (a takeover).
        assert_eq!(run(b.route("owners/x", |_, i| i == "i9")), Ok(Route::Named));
        // This node's own hold: named.
        assert_eq!(run(a.route("owners/x", anyone)), Ok(Route::Named));
        assert_eq!(run(a.release(&hold)), Released::Released);
        // Released: nobody.
        assert_eq!(run(b.route("owners/x", anyone)), Ok(Route::Nobody));
        // `other_owner` is the same read, two ways.
        assert_eq!(run(b.other_owner("owners/x", anyone)), Ok(None));
    }

    #[test]
    fn what_frees_a_record() {
        let c = cfg();
        let live = |i: &str| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(i.into()),
            written_at_ms: 1_000,
        };
        let fenced = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: Some("i1".into()),
            written_at_ms: 1_000,
        };
        // Absent or old-format: never.
        assert!(!frees("i1", None, u64::MAX, &c));
        // Live, this instance: held; another instance: free at once.
        assert!(!frees("i1", Some(&live("i1")), u64::MAX, &c));
        assert!(frees("i1", Some(&live("i2")), 0, &c));
        // Fenced or released: only after written_at + ttl + grace.
        assert!(!frees("i1", Some(&fenced), 1_000 + 15_000, &c));
        assert!(frees("i1", Some(&fenced), 1_000 + 15_001, &c));
    }

    #[test]
    fn which_body_of_a_lease_is_older() {
        let body = |state, i: Option<&str>, at| NodeLeaseObject {
            state,
            instance: i.map(str::to_owned),
            written_at_ms: at,
        };
        let live = |i, at| body(NodeState::Live, Some(i), at);
        // Twice the default skew allowed.
        let tg = fence_window_ms(&cfg());
        assert_eq!(tg, 2_000);
        let older = |a: &NodeLeaseObject, b: &NodeLeaseObject| older_than(a, b, tg);
        // Dated earlier, across instances or between two live bodies.
        assert!(older(&live("i1", 1_000), &live("i1", 1_001)));
        assert!(older(
            &body(NodeState::Released, Some("i1"), 1_000),
            &live("i2", 1_001)
        ));
        assert!(!older(&live("i1", 1_001), &live("i1", 1_000)));
        for end in [NodeState::Fenced, NodeState::Released] {
            // The same instance: its fence or release keeps the date of the
            // last live body it replaced, so it is newer than a live body
            // dated the same or earlier; a live body dated after it was
            // written after it (an instance that broke the rule that it
            // never writes `live` after its end) and is newer.
            for at in [999, 1_000] {
                assert!(older(&live("i1", at), &body(end, Some("i1"), 1_000)));
                assert!(!older(&body(end, Some("i1"), 1_000), &live("i1", at)));
            }
            assert!(older(&body(end, Some("i1"), 1_000), &live("i1", 1_001)));
            assert!(!older(&live("i1", 1_001), &body(end, Some("i1"), 1_000)));
            // Another instance's, dated the same: not ordered either way.
            assert!(!older(&live("i2", 1_000), &body(end, Some("i1"), 1_000)));
            assert!(!older(&body(end, Some("i1"), 1_000), &live("i2", 1_000)));
        }
        // Two ends of one instance: by date.
        assert!(older(
            &body(NodeState::Released, Some("i1"), 1_000),
            &body(NodeState::Fenced, Some("i1"), 1_001)
        ));
        // The same body is not older than itself.
        assert!(!older(&live("i1", 1_000), &live("i1", 1_000)));
        // A fence an operator created over a deleted object (no instance):
        // newer than every named body, live or ended, dated less than twice
        // the skew after it (a predecessor on a clock ahead), older than one
        // dated that much after it or more (a successor), whatever the
        // instance.
        let created = body(NodeState::Fenced, None, 100_000);
        for state in [NodeState::Live, NodeState::Fenced, NodeState::Released] {
            for at in [99_000, 100_000, 101_000, 100_000 + tg - 1] {
                assert!(older(&body(state, Some("i1"), at), &created));
                assert!(!older(&created, &body(state, Some("i1"), at)));
            }
            for at in [100_000 + tg, 100_000 + tg + 1] {
                assert!(older(&created, &body(state, Some("i2"), at)));
                assert!(!older(&body(state, Some("i2"), at), &created));
            }
        }
        // Two created fences (one raised to a later date): by date.
        assert!(older(&created, &body(NodeState::Fenced, None, 100_001)));
        assert!(!older(&body(NodeState::Fenced, None, 100_001), &created));
    }

    #[test]
    fn the_newest_reads_only_move_forward() {
        let live = |i: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(i.into()),
            written_at_ms: at,
        };
        // ttl plus grace (the unpin window): 15 s.
        let c = cfg();
        let reads = NewestReads::new();
        assert!(!reads.behind("b", &live("i1", 1_000), 0, &c));
        assert!(!reads.behind("b", &live("i2", 2_000), 0, &c));
        // An earlier body is behind, and leaves the newest as it was.
        assert!(reads.behind("b", &live("i1", 1_000), 10, &c));
        reads.observe("b", &live("i1", 1_500), &c);
        assert_eq!(reads.newest("b"), Some(live("i2", 2_000)));
        assert_eq!(reads.behind_count(), 1);
        // Per node.
        assert!(!reads.behind("c", &live("i1", 1_000), 10, &c));
        // Off: nothing held, nothing behind.
        let off = NewestReads::off();
        off.observe("b", &live("i2", 2_000), &c);
        assert!(!off.behind("b", &live("i1", 1_000), 0, &c));
        assert_eq!(off.newest("b"), None);
    }

    /// The newest held never pins a node for ever: a body dated far ahead
    /// (a clock that ran ahead) holds back older bodies only while they
    /// have not persisted for the window with no read confirming it; then
    /// the older body replaces it, reported. The window counts from the
    /// first behind read of a continuous run, each behind read within ttl
    /// (10 s) of the one before: a gap with no reads at all (an outage)
    /// neither shortens it nor counts toward it, and a behind read after a
    /// gap longer than ttl starts it again; a confirming read ends it; a
    /// clock that steps back counts it from the step.
    #[test]
    fn a_body_dated_ahead_holds_the_newest_for_a_window_only() {
        let live = |i: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(i.into()),
            written_at_ms: at,
        };
        // ttl plus grace (the unpin window): 15 s.
        let c = cfg();
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&events);
        let reads = NewestReads::new().with_report(move |e| seen.lock().unwrap().push(e.clone()));
        // k, on a clock an hour ahead, then dead; m, its successor.
        reads.observe("b", &live("k", 3_600_000), &c);
        // A minute with no read, then a behind read: the window starts now.
        assert!(reads.behind("b", &live("m", 61_000), 61_000, &c));
        // A read confirming k ends it.
        reads.observe("b", &live("k", 3_600_000), &c);
        assert!(reads.behind("b", &live("m", 80_000), 80_000, &c));
        // Each behind read within ttl (10 s) of the one before: one run.
        assert!(reads.behind("b", &live("m", 87_000), 87_000, &c));
        assert!(reads.behind("b", &live("m", 94_000), 94_999, &c));
        // Behind for 15 s with no confirming read: m's body replaces it.
        assert!(!reads.behind("b", &live("m", 95_000), 95_000, &c));
        assert_eq!(reads.newest("b"), Some(live("m", 95_000)));
        assert!(events.lock().unwrap().contains(&ReadEvent::Unpinned {
            node: "b".into(),
            held_ms: 3_600_000,
            read_ms: 95_000,
            held_created: false,
            read_created: false,
        }));
        // The reader's clock steps back: the window counts from the step,
        // and the newest older body read before it is kept: unpinned onto
        // it, the body read then is still behind. (x, dated ahead, replaced
        // m, so its successor y is read; m's bodies stay older than y's.)
        reads.observe("b", &live("x", 9_000_000), &c);
        assert!(reads.behind("b", &live("y", 99_000), 99_000, &c));
        assert!(reads.behind("b", &live("y", 50_000), 50_000, &c));
        assert!(reads.behind("b", &live("y", 57_000), 57_000, &c));
        assert!(reads.behind("b", &live("y", 64_000), 64_999, &c));
        assert!(reads.behind("b", &live("y", 65_000), 65_000, &c));
        assert_eq!(reads.newest("b"), Some(live("y", 99_000)));
        assert!(!reads.behind("b", &live("y", 99_000), 65_100, &c));
        assert!(reads.behind("b", &live("m", 60_000), 66_000, &c));
        assert!(reads.behind("b", &live("m", 60_000), 90_000, &c));
    }

    /// A created fence held as the newest, then deleted before its date
    /// (ADR 0020, amendment of 2026-11-30 (4), the reader narrowed): the node
    /// starts over the absence, its bodies dated before the fence, so
    /// older; a stale replica serves an older created fence. Once the
    /// window has passed, the newest held is replaced by the newest older
    /// body read since its last confirmation, by any read (the node's own
    /// live body, read by a heartbeat round before the window began), not
    /// by the stale fence read at that moment, which stays behind and
    /// frees nothing. Unpinned onto the read body (the rule before, which
    /// readers of 0.10.1 and before keep), the stale fence frees the record that node
    /// holds.
    #[test]
    fn an_unpin_goes_onto_the_newest_older_body_read() {
        let created = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let live = |at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i".into()),
            written_at_ms: at,
        };
        // ttl plus grace (the unpin window): 15 s; the fence's window 2 s.
        let c = cfg();
        for fault in [ReadFault::None, ReadFault::UnpinOntoRead] {
            let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = std::sync::Arc::clone(&events);
            let reads = NewestReads::with_fault(fault)
                .with_report(move |e| seen.lock().unwrap().push(e.clone()));
            reads.observe("b", &created(100_000), &c);
            // The node's body, dated before the fence, read by a heartbeat
            // round before any judging read: older, kept as a body to
            // unpin onto; no window starts.
            reads.observe("b", &live(99_500), &c);
            assert_eq!(reads.newest("b"), Some(created(100_000)));
            // A judging read served an earlier body of the node: refused,
            // and the window starts.
            assert!(reads.behind("b", &live(99_000), 110_000, &c));
            // A stale replica's older created fence: refused.
            assert!(reads.behind("b", &created(50_000), 120_000, &c));
            // The window has passed.
            let behind = reads.behind("b", &created(50_000), 125_000, &c);
            let newest = reads.newest("b").unwrap();
            let unpinned = events.lock().unwrap().iter().any(|e| {
                matches!(
                    e,
                    ReadEvent::Unpinned {
                        held_ms: 100_000,
                        held_created: true,
                        ..
                    }
                )
            });
            assert!(unpinned, "{fault:?}");
            if fault == ReadFault::None {
                assert!(behind, "the stale fence stays behind");
                assert_eq!(newest, live(99_500));
                assert!(events.lock().unwrap().contains(&ReadEvent::Unpinned {
                    node: "b".into(),
                    held_ms: 100_000,
                    read_ms: 99_500,
                    held_created: true,
                    read_created: false,
                }));
                // The node's body is judged as read, and frees nothing.
                assert!(!reads.behind("b", &live(99_500), 125_100, &c));
                assert!(!frees("i", Some(&newest), 125_100, &c));
                // The stale fence read again starts a window of its own.
                assert!(reads.behind("b", &created(50_000), 139_000, &c));
                assert!(reads.behind("b", &created(50_000), 139_999, &c));
            } else {
                // The rule before: the stale fence is judged, and frees the
                // record the node's live process holds.
                assert!(!behind);
                assert_eq!(newest, created(50_000));
                assert!(frees("i", Some(&newest), 125_000, &c));
            }
        }
    }

    /// A superseded body is never kept to unpin onto (ADR 0020, amendment of
    /// 2026-11-30 (4)): i1, succeeded by i2 and i2 then read writing again,
    /// is read mid-window with an end dated after i2's older bodies, the
    /// newest of them by date; the unpin goes onto i2's newest older body
    /// read, and i1's end stays behind.
    #[test]
    fn a_superseded_body_is_never_kept_to_unpin_onto() {
        let body = |state, i: &str, at| NodeLeaseObject {
            state,
            instance: Some(i.into()),
            written_at_ms: at,
        };
        let live = |i, at| body(NodeState::Live, i, at);
        let c = cfg();
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&events);
        let reads = NewestReads::new().with_report(move |e| seen.lock().unwrap().push(e.clone()));
        reads.observe("b", &live("i1", 10_000), &c);
        reads.observe("b", &live("i2", 20_000), &c);
        // i2 read writing again: i1 is superseded.
        reads.observe("b", &live("i2", 21_000), &c);
        let ended = body(NodeState::Fenced, "i1", 20_500);
        assert!(older_than(&live("i2", 15_000), &ended, fence_window_ms(&c)));
        assert!(reads.behind("b", &live("i2", 15_000), 30_000, &c));
        // Behind, and not kept, by a judging read or any other read.
        assert!(reads.behind("b", &ended, 35_000, &c));
        reads.observe("b", &ended, &c);
        assert!(reads.behind("b", &live("i2", 15_000), 40_000, &c));
        // The window has passed: onto i2's body read, not i1's end.
        assert!(reads.behind("b", &live("i2", 14_000), 45_000, &c));
        assert_eq!(reads.newest("b"), Some(live("i2", 15_000)));
        assert!(events.lock().unwrap().contains(&ReadEvent::Unpinned {
            node: "b".into(),
            held_ms: 21_000,
            read_ms: 15_000,
            held_created: false,
            read_created: false,
        }));
        assert!(reads.behind("b", &ended, 45_100, &c));
    }

    /// The body read at an unpin, of another instance than the body
    /// unpinned onto, is recorded as replaced (ADR 0020, amendment of
    /// 2026-11-30 (4)): once that instance is read writing again, the other
    /// is superseded, as 0.10.1 supersedes it after unpinning onto it. A
    /// created fence F held; p's body read by a heartbeat round; q's older
    /// bodies judged through the window, the unpin goes onto p; p read
    /// writing again; then q's end, dated after p's body, is behind and
    /// frees nothing.
    #[test]
    fn the_body_read_at_an_unpin_is_recorded_as_replaced() {
        let created = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let body = |state, i: &str, at| NodeLeaseObject {
            state,
            instance: Some(i.into()),
            written_at_ms: at,
        };
        let live = |i, at| body(NodeState::Live, i, at);
        let c = cfg();
        let reads = NewestReads::new();
        reads.observe("b", &created(200_000), &c);
        reads.observe("b", &live("p", 150_000), &c);
        assert!(reads.behind("b", &live("q", 140_000), 151_000, &c));
        assert!(reads.behind("b", &live("q", 140_000), 159_000, &c));
        assert!(reads.behind("b", &live("q", 140_000), 166_000, &c));
        assert_eq!(reads.newest("b"), Some(live("p", 150_000)));
        reads.observe("b", &live("p", 167_000), &c);
        let ended = body(NodeState::Fenced, "q", 168_000);
        assert!(reads.behind("b", &ended, 168_500, &c));
        assert_eq!(reads.newest("b"), Some(live("p", 167_000)));
        let newest = reads.newest("b").unwrap();
        assert!(!frees("p", Some(&newest), 184_000, &c));
    }

    /// A named body dated beyond the reader's clock plus twice the skew is
    /// never unpinned onto (ADR 0020, amendment of 2026-11-30 (4)): x, on a
    /// clock that ran ahead, held; a heartbeat round reads an earlier stale
    /// body of x, still dated ahead; y's bodies judged through the window.
    /// The unpin goes onto y's body and displaces x, as in 0.10.1, so a
    /// stale read of x's newest body stays behind.
    #[test]
    fn a_body_dated_ahead_is_never_unpinned_onto() {
        let live = |i: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(i.into()),
            written_at_ms: at,
        };
        let c = cfg();
        let reads = NewestReads::new();
        reads.observe_at("b", &live("x", 9_000_000), Some(99_000), &c);
        reads.observe_at("b", &live("x", 8_999_000), Some(99_500), &c);
        for at in [100_000, 108_000] {
            assert!(reads.behind_at("b", &live("y", at), at, Some(at), &c));
        }
        assert!(!reads.behind_at("b", &live("y", 115_000), 115_000, Some(115_000), &c));
        assert_eq!(reads.newest("b"), Some(live("y", 115_000)));
        assert!(reads.behind_at("b", &live("x", 9_000_000), 116_000, Some(116_000), &c));
        assert_eq!(reads.newest("b"), Some(live("y", 115_000)));
    }

    /// The body read at an unpin, refused against the body unpinned onto,
    /// and of the instance this unpin displaced dated beyond the reader's
    /// clock plus twice the skew, is behind and neither kept nor starts a
    /// run (ADR 0020, amendment of 2026-11-30 (4)), as 0.10.1 holds such a
    /// body back. k held, a created fence F older than it kept; the
    /// reader's clock then reads earlier, and k's older bodies, dated ahead
    /// of it, are judged through the window: the unpin goes onto F and
    /// displaces k. An older created fence F0 read after it starts a run of
    /// its own, at its first read.
    #[test]
    fn a_displaced_body_read_at_the_unpin_starts_no_run() {
        let created = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let live = |i: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(i.into()),
            written_at_ms: at,
        };
        let c = cfg();
        let reads = NewestReads::new();
        reads.observe_at("b", &live("k", 100_000), Some(100_000), &c);
        reads.observe_at("b", &created(90_000), Some(100_000), &c);
        let k = live("k", 85_000);
        for at in [200_000, 208_000] {
            assert!(reads.behind_at("b", &k, at, Some(50_000), &c));
        }
        assert!(reads.behind_at("b", &k, 215_000, Some(50_000), &c));
        assert_eq!(reads.newest("b"), Some(created(90_000)));
        // No run was started by k's body: F0's first read starts one.
        let f0 = created(10_000);
        assert!(reads.behind_at("b", &f0, 222_000, Some(57_000), &c));
        assert!(reads.behind_at("b", &f0, 230_000, Some(65_000), &c));
        assert_eq!(reads.newest("b"), Some(created(90_000)));
    }

    /// What the unpin rule adds over the rule of 0.10.1, the continuous run
    /// kept on both sides (ADR 0020, amendment of 2026-11-30 (4)): a created
    /// fence F held; j's current bodies judged behind; at the read that
    /// opens the window, a stale earlier fence F'. 0.10.1 unpins onto F' and
    /// frees j's record; the rule unpins onto j's newest body read, and F'
    /// stays behind.
    #[test]
    fn the_unpin_rule_over_the_rule_of_0_10_1() {
        let created = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let live = |at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("j".into()),
            written_at_ms: at,
        };
        let c = cfg();
        for fault in [ReadFault::None, ReadFault::UnpinOntoReadInRun] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &created(140_000), &c);
            assert!(reads.behind("b", &live(110_000), 110_000, &c));
            assert!(reads.behind("b", &live(118_000), 118_000, &c));
            let behind = reads.behind("b", &created(50_000), 125_000, &c);
            let newest = reads.newest("b").unwrap();
            if fault == ReadFault::None {
                assert!(behind);
                assert_eq!(newest, live(118_000));
                assert!(!frees("j", Some(&newest), 125_000, &c));
            } else {
                assert!(!behind);
                assert_eq!(newest, created(50_000));
                assert!(frees("j", Some(&newest), 125_000, &c));
            }
        }
    }

    /// The same, with the stale created fence dated just before the node's
    /// live body (98 s, the body 99.5 s): within the fence's window, so
    /// `older_than` ranks the fence above the body. Read in either order,
    /// the live body is kept to unpin onto, and the stale fence is refused
    /// against it (dated before a named body held), so it frees nothing
    /// while any read of the node returns a current body. A reader that
    /// reads only the stale fence for a second whole window judges it then:
    /// the limit the rule keeps. With the rule before, it frees at the
    /// first unpin.
    #[test]
    fn a_stale_fence_dated_just_before_a_live_body_is_refused_against_it() {
        let created = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let live = |at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i".into()),
            written_at_ms: at,
        };
        let c = cfg();
        let stale = created(98_000);
        assert!(older_than(&live(99_500), &stale, fence_window_ms(&c)));
        for live_first in [true, false] {
            for fault in [ReadFault::None, ReadFault::UnpinOntoRead] {
                let reads = NewestReads::with_fault(fault);
                reads.observe("b", &created(100_000), &c);
                // The window starts at 110 s either way.
                if live_first {
                    reads.observe("b", &live(99_500), &c);
                    assert!(reads.behind("b", &stale, 110_000, &c));
                } else {
                    assert!(reads.behind("b", &stale, 110_000, &c));
                    reads.observe("b", &live(99_500), &c);
                }
                // Behind reads within ttl of each other: one run.
                assert!(reads.behind("b", &stale, 118_000, &c));
                let at = 125_000;
                let behind = reads.behind("b", &stale, at, &c);
                let newest = reads.newest("b").unwrap();
                if fault == ReadFault::UnpinOntoRead {
                    assert!(!behind, "live first {live_first}");
                    assert_eq!(newest, stale);
                    assert!(frees("i", Some(&newest), at, &c));
                    continue;
                }
                assert!(behind, "live first {live_first}");
                assert_eq!(newest, live(99_500), "live first {live_first}");
                // Refused again on every read, by date against the live body.
                assert!(reads.behind("b", &stale, 130_000, &c));
                // A current read of the node confirms it; the stale fence is
                // still refused, for as long as current reads come.
                assert!(!reads.behind("b", &live(99_700), 131_000, &c));
                for t in (132_000..200_000).step_by(5_000) {
                    assert!(reads.behind("b", &stale, t, &c));
                    reads.observe("b", &live(99_700), &c);
                }
                // Then only the stale fence, for a whole window: judged.
                assert!(reads.behind("b", &stale, 200_000, &c));
                assert!(reads.behind("b", &stale, 207_000, &c));
                assert!(!reads.behind("b", &stale, 215_000, &c));
                assert_eq!(reads.newest("b"), Some(stale.clone()));
            }
        }
    }

    /// A deleted lease answers absent between stale reads of its old
    /// bodies: each absent answer is current, so the window starts again
    /// and the old bodies never replace the newest held, however long it
    /// lasts. Without absent answers they do, after the window.
    #[test]
    fn an_absent_lease_keeps_the_newest_pinned() {
        let body = |state, at| NodeLeaseObject {
            state,
            instance: Some("k".into()),
            written_at_ms: at,
        };
        let c = cfg();
        for fault in [ReadFault::None, ReadFault::AbsentKeepsWindow] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &body(NodeState::Fenced, 10_000), &c);
            for at in (20_000..60_000).step_by(1_000) {
                let stale = reads.behind("b", &body(NodeState::Live, 9_000), at, &c);
                reads.absent("b");
                if fault == ReadFault::None {
                    assert!(stale, "{at}: an old body judged");
                }
            }
            let held = reads.newest("b").unwrap().state;
            assert_eq!(
                held == NodeState::Fenced,
                fault == ReadFault::None,
                "{fault:?}"
            );
        }
    }

    /// One renewal's fate in [`renewals_keep_the_lease`].
    #[derive(Clone, Copy)]
    enum Fate {
        /// Answered just before its attempt ends.
        Slow,
        /// No answer, and it did not land.
        TimesOut,
        /// It landed; its answer did not come.
        LandsAnswerLost,
    }

    /// Runs a node lease written at 0 through `fates`, one renewal each,
    /// sent when `next` says (written_at, sent, now, failed), each attempt
    /// `attempt_ms` long: whether the lease stayed valid throughout (no
    /// send, and no answer, at or after the validity of the write before).
    fn renewals_keep_the_lease(
        attempt_ms: u64,
        next: impl Fn(Option<u64>, u64, u64, bool) -> u64,
        fates: &[Fate],
    ) -> bool {
        renewals_keep_the_lease_from(0, attempt_ms, next, fates)
    }

    /// [`renewals_keep_the_lease`] after a first write sent at 0 and
    /// answered at `first_ms`.
    fn renewals_keep_the_lease_from(
        first_ms: u64,
        attempt_ms: u64,
        next: impl Fn(Option<u64>, u64, u64, bool) -> u64,
        fates: &[Fate],
    ) -> bool {
        use crate::lease::tests::{At, Mem, run};
        let mem = Mem::default();
        let t = std::cell::Cell::new(0);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        assert_eq!(run(lease.start(None)), Ok(()));
        t.set(first_ms);
        let mut at = next(lease.written_at_ms(), 0, first_ms, false);
        for fate in fates {
            let valid = lease.valid_until_ms().unwrap();
            if at >= valid {
                return false;
            }
            t.set(at);
            let failed = match fate {
                Fate::Slow => {
                    assert_eq!(run(lease.renew()), Ok(()));
                    t.set(at + attempt_ms - 1);
                    false
                }
                Fate::TimesOut => {
                    mem.refuse_next_write.set(true);
                    assert!(run(lease.renew()).is_err());
                    t.set(at + attempt_ms);
                    true
                }
                Fate::LandsAnswerLost => {
                    mem.lose_next_reply.set(true);
                    assert!(run(lease.renew()).is_err());
                    t.set(at + attempt_ms);
                    true
                }
            };
            if !failed && t.get() >= valid {
                return false;
            }
            at = next(lease.written_at_ms(), at, t.get(), failed);
        }
        true
    }

    /// ADR 0020, section 5, amendment of 2026-11-27: a renewal that times
    /// out is followed by one that may take its whole attempt, before the
    /// lease runs out. Spaced a period after each send (3 s, attempts of
    /// 2.67 s), the retry went at 6 s and could be answered at 8.67 s,
    /// past the 8 s of validity: one timeout, then the lease ran out.
    #[test]
    fn a_timeout_then_a_slow_retry_keeps_the_lease() {
        let c = cfg();
        let r = Renewals::new(&c, 3_000);
        assert_eq!((r.spacing_ms, r.attempt_ms), (2_000, 2_000));
        let valid = c.ttl_ms() - c.safety_ms();
        assert!(r.spacing_ms + 2 * r.attempt_ms < valid);
        let fates = [
            Fate::TimesOut,
            Fate::Slow,
            Fate::Slow,
            Fate::TimesOut,
            Fate::Slow,
        ];
        assert!(renewals_keep_the_lease(
            r.attempt_ms,
            |w, s, n, f| r.next_ms(w, s, n, f),
            &fates
        ));
        // The schedule before: a period after each send.
        let before = |_: Option<u64>, sent: u64, _: u64, _: bool| sent + 3_000;
        assert!(!renewals_keep_the_lease(valid / 3, before, &fates));
    }

    /// A renewal that landed with its answer lost is adopted by the next
    /// one's conflict, at its own, older date: the next renewal goes at
    /// once, so a slow one after it still lands in time. Spaced a period
    /// after each send, the adopted date left the next slow renewal
    /// answered after the lease ran out.
    #[test]
    fn a_timeout_then_a_conflict_that_adopts_keeps_the_lease() {
        let c = cfg();
        let r = Renewals::new(&c, 3_000);
        let fates = [Fate::LandsAnswerLost, Fate::Slow, Fate::Slow, Fate::Slow];
        assert!(renewals_keep_the_lease(
            r.attempt_ms,
            |w, s, n, f| r.next_ms(w, s, n, f),
            &fates
        ));
        let valid = c.ttl_ms() - c.safety_ms();
        let before = |_: Option<u64>, sent: u64, _: u64, _: bool| sent + 3_000;
        assert!(!renewals_keep_the_lease(valid / 3, before, &fates));
        // Adopted: due at once, not a spacing after the send.
        assert_eq!(r.next_ms(Some(2_000), 4_000, 4_100, false), 4_100);
        // A quick error: a quarter of a spacing after its send.
        assert_eq!(r.next_ms(Some(0), 2_000, 2_010, true), 2_500);
        // A timeout: at once.
        assert_eq!(r.next_ms(Some(0), 2_000, 4_000, true), 4_000);
        // The spacing is never above a heartbeat period.
        assert_eq!(Renewals::new(&c, 500).spacing_ms, 500);
        // A clock stepped back 60 s since the last write: still a spacing
        // from now, not 62 s.
        assert_eq!(r.next_ms(Some(100_000), 100_000, 40_000, false), 42_000);
        assert_eq!(r.next_ms(Some(100_000), 100_000, 40_000, true), 42_000);
        // A spacing of a few ms still waits after a quick error.
        let tiny = Renewals::new(&c, 3);
        assert_eq!(tiny.next_ms(Some(0), 10, 10, true), 11);
    }

    /// A slow first write, answered 2.6 s after its send: the first
    /// renewal is due at once (a spacing after the write's date has
    /// passed), and a timeout then a slow retry still keep the lease.
    #[test]
    fn a_slow_first_write_then_a_timeout_keeps_the_lease() {
        let r = Renewals::new(&cfg(), 3_000);
        assert_eq!(r.next_ms(Some(0), 0, 2_600, false), 2_600);
        let fates = [Fate::TimesOut, Fate::Slow, Fate::Slow];
        assert!(renewals_keep_the_lease_from(
            2_600,
            r.attempt_ms,
            |w, s, n, f| r.next_ms(w, s, n, f),
            &fates
        ));
        // Spaced a period after the send, as before: the first renewal at
        // 3 s, its timeout at 5.67 s, the retry answered after 8 s.
        let before = |_: Option<u64>, sent: u64, _: u64, _: bool| sent + 3_000;
        assert!(!renewals_keep_the_lease_from(2_600, 2_666, before, &fates));
    }

    /// The last renewal that fits before the lease runs out may take the
    /// rest of the validity; the others a quarter of `ttl - safety`.
    #[test]
    fn the_last_attempt_that_fits_runs_to_the_end_of_the_validity() {
        let r = Renewals::new(&cfg(), 3_000);
        assert_eq!(r.attempt_for(None, 0), 2_000);
        assert_eq!(r.attempt_for(Some(8_000), 2_000), 2_000);
        assert_eq!(r.attempt_for(Some(8_000), 4_000), 2_000);
        // At 4.5 s, 3.5 s left: no whole attempt after this one.
        assert_eq!(r.attempt_for(Some(8_000), 4_500), 3_500);
        assert_eq!(r.attempt_for(Some(8_000), 6_000), 2_000);
        assert_eq!(r.attempt_for(Some(8_000), 7_500), 2_000);
    }

    /// A conflict whose re-read shows this process's own write, but not a
    /// newer one than held (the same date under another version): no
    /// progress, so a failure. The validity stays the held one's and the
    /// next write is conditioned on what is stored, which then lands.
    #[test]
    fn an_adopted_write_that_is_not_newer_is_a_failure() {
        use crate::lease::tests::{At, Mem, run};
        let mem = Mem::default();
        let t = std::cell::Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        assert_eq!(run(lease.start(None)), Ok(()));
        let valid = lease.valid_until_ms();
        // The stored object rewritten with this process's own body, at the
        // date already held.
        let same = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i1".into()),
            written_at_ms: 1_000,
        }
        .encode();
        *mem.steal_next.borrow_mut() = Some(("nodes/a".into(), same));
        t.set(3_000);
        assert!(matches!(
            run(lease.renew()),
            Err(NodeLeaseError::Unavailable(_))
        ));
        assert_eq!(lease.valid_until_ms(), valid);
        assert_eq!(lease.written_at_ms(), Some(1_000));
        // Progress again: the next write lands on the stored version.
        t.set(3_500);
        assert_eq!(run(lease.renew()), Ok(()));
        assert_eq!(lease.written_at_ms(), Some(3_500));
        // A write that landed late, newer than held, is progress.
        mem.lose_next_reply.set(true);
        t.set(5_000);
        assert!(run(lease.renew()).is_err());
        t.set(6_000);
        assert_eq!(run(lease.renew()), Ok(()));
        assert_eq!(lease.written_at_ms(), Some(5_000));
    }

    /// ADR 0020, amendment of 2026-11-27: a lease answering absent between
    /// stale reads of an older body is not dropped from the table, however
    /// long that goes on (each body, older ones too, starts the absence
    /// again), so a record naming the current instance is never judged on
    /// the older body: b runs as i2 and holds the actor; reads alternate
    /// absent and i1's last live body for more than ttl plus grace; then
    /// a judging read of i1's body is still behind.
    #[test]
    fn absent_answers_between_stale_bodies_never_drop_the_newest() {
        let c = cfg();
        let body = |instance: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let reads = NewestReads::new();
        reads.observe("b", &body("i2", 50_000), &c);
        let window = c.ttl_ms() + c.grace_ms();
        let mut at = 60_000;
        while at < 60_000 + 3 * window {
            reads.gone_at("b", at, &c);
            assert!(reads.behind("b", &body("i1", 40_000), at + 500, &c));
            at += 1_000;
        }
        assert_eq!(reads.newest("b").unwrap().instance.as_deref(), Some("i2"));
        // The record naming i2, judged on i1's stale live body: behind,
        // read again, never free.
        assert!(reads.behind("b", &body("i1", 40_000), at, &c));
        // A listing that shows the key starts the absence again too.
        reads.gone_at("b", at, &c);
        reads.listed(|n| n == "b", at + window - 1, &c);
        reads.gone_at("b", at + window, &c);
        assert!(reads.newest("b").is_some());
        // A whole window of absent answers keeps it too: i1's body stays
        // behind.
        reads.gone_at("b", at + 2 * window, &c);
        assert!(reads.behind("b", &body("i1", 40_000), at + 2 * window, &c));
    }

    /// A clean stop whose `released` write meets a conflict, the stored
    /// object being this process's own write, no newer than the one held:
    /// the release is tried again over it, and lands.
    #[test]
    fn a_release_over_its_own_write_no_newer_lands() {
        use crate::lease::tests::{At, Mem, run};
        let mem = Mem::default();
        let t = std::cell::Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        assert_eq!(run(lease.start(None)), Ok(()));
        let same = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i1".into()),
            written_at_ms: 1_000,
        }
        .encode();
        *mem.steal_next.borrow_mut() = Some(("nodes/a".into(), same));
        assert_eq!(run(lease.release()), Ok(()));
        let (body, _) = run((&mem).get("nodes/a")).unwrap().unwrap();
        assert_eq!(
            NodeLeaseObject::decode(&body).unwrap().state,
            NodeState::Released
        );
    }

    /// The wait of a start that met a removal is the client's request
    /// budget plus ttl and grace.
    #[test]
    fn a_start_after_a_removal_waits_out_the_clients_budget() {
        assert_eq!(after_removal_wait_ms(&cfg(), UNRESOLVED_WAIT_MS), 45_000);
        assert!(after_removal_wait_ms(&cfg(), 0) > forget_delete_bound_ms(&cfg()));
    }

    /// The unpin window never makes a body of an instance already
    /// succeeded the newest (seed 10239 of the stale-reads simulation):
    /// b ran as i1 (fenced), then i2; i1's `fenced` body read behind
    /// continuously for the window (every 5 s) is still behind. The same
    /// instance's older bodies still unpin (a clock stepped back).
    #[test]
    fn a_superseded_instance_is_never_unpinned() {
        let c = cfg();
        let window = c.ttl_ms() + c.grace_ms();
        let body = |state, instance: &str, at| NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let fenced_i1 = body(NodeState::Fenced, "i1", 1_000);
        for (fault, held) in [
            (ReadFault::None, true),
            (ReadFault::UnpinsSuperseded, false),
        ] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &fenced_i1, &c);
            reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
            // i2 read writing again: i1 is succeeded.
            reads.observe("b", &body(NodeState::Live, "i2", 21_000), &c);
            for at in (30_000..30_000 + window).step_by(5_000) {
                assert!(reads.behind("b", &fenced_i1, at, &c), "{fault:?} {at}");
            }
            assert_eq!(
                reads.behind("b", &fenced_i1, 30_000 + window, &c),
                held,
                "{fault:?}"
            );
        }
        let reads = NewestReads::new();
        reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
        let back = body(NodeState::Live, "i2", 18_000);
        for at in (30_000..30_000 + window).step_by(5_000) {
            assert!(reads.behind("b", &back, at, &c));
        }
        assert!(!reads.behind("b", &back, 30_000 + window, &c));
        assert_eq!(reads.newest("b"), Some(back));
    }

    /// An instance that wrote `live` after its own end (a node of 0.10.0 or
    /// before, or the unanswered create over a fence deleted out of band):
    /// a reader that read the later `live` body holds it, and a stale read
    /// of the earlier end of that instance is behind, read again, never
    /// judged at once (it went through the unpin window like any body).
    /// A true end, dated as the last `live` body it replaced, is judged.
    #[test]
    fn an_end_before_a_later_live_body_of_its_instance_is_behind() {
        let c = cfg();
        let body = |state, at| NodeLeaseObject {
            state,
            instance: Some("i".into()),
            written_at_ms: at,
        };
        for end in [NodeState::Fenced, NodeState::Released] {
            // Held the end, then read the instance live again.
            let reads = NewestReads::new();
            reads.observe("b", &body(end, 10_000), &c);
            assert!(!reads.behind("b", &body(NodeState::Live, 30_000), 31_000, &c));
            assert_eq!(reads.newest("b"), Some(body(NodeState::Live, 30_000)));
            assert!(reads.behind("b", &body(end, 10_000), 32_000, &c), "{end:?}");
            // Held the later live body only.
            let reads = NewestReads::new();
            reads.observe("b", &body(NodeState::Live, 30_000), &c);
            assert!(reads.behind("b", &body(end, 10_000), 31_000, &c), "{end:?}");
            // The true end of the live body held: judged.
            assert!(
                !reads.behind("b", &body(end, 30_000), 32_000, &c),
                "{end:?}"
            );
            assert_eq!(reads.newest("b"), Some(body(end, 30_000)));
        }
    }

    /// A fence an operator created over a deleted object, held and then
    /// replaced by a node's `live` body, is superseded: read behind
    /// continuously for the window, it stays behind, so it never frees the
    /// records of the process that replaced it. With `FencesNotSuperseded`
    /// (the rule before) it is unpinned. A created fence with another date
    /// (a later fence, or one never held) still unpins after the window.
    #[test]
    fn a_created_fence_replaced_is_never_unpinned() {
        let c = cfg();
        let window = c.ttl_ms() + c.grace_ms();
        let fence = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let live = |at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i2".into()),
            written_at_ms: at,
        };
        for (fault, held) in [
            (ReadFault::None, true),
            (ReadFault::FencesNotSuperseded, false),
        ] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &fence(1_000), &c);
            reads.observe("b", &live(20_000), &c);
            // i2 read writing again: the fence is succeeded.
            reads.observe("b", &live(21_000), &c);
            assert_eq!(reads.newest("b"), Some(live(21_000)));
            for at in (30_000..30_000 + window).step_by(5_000) {
                assert!(reads.behind("b", &fence(1_000), at, &c), "{fault:?} {at}");
            }
            assert_eq!(
                reads.behind("b", &fence(1_000), 30_000 + window, &c),
                held,
                "{fault:?}"
            );
            assert_eq!(reads.newest("b") == Some(live(21_000)), held, "{fault:?}");
        }
        let reads = NewestReads::new();
        reads.observe("b", &fence(1_000), &c);
        reads.observe("b", &live(20_000), &c);
        reads.observe("b", &live(21_000), &c);
        for at in (30_000..30_000 + window).step_by(5_000) {
            assert!(reads.behind("b", &fence(2_000), at, &c), "{at}");
        }
        assert!(!reads.behind("b", &fence(2_000), 30_000 + window, &c));
    }

    /// A superseded body read behind neither starts nor extends the run of
    /// behind reads: a lagging replica serves i1 (succeeded by i2) at 30,
    /// 35 and 40 s, then i2's earlier `fenced` body at 45 s. That body is
    /// behind (the run starts with it), not unpinned at once by a run the
    /// superseded reads opened, which judged it and freed i2's records.
    #[test]
    fn a_superseded_read_never_runs_the_window() {
        let c = cfg();
        let body = |state, instance: &str, at| NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let reads = NewestReads::new();
        reads.observe("b", &body(NodeState::Live, "i1", 1_000), &c);
        reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
        reads.observe("b", &body(NodeState::Live, "i2", 21_000), &c);
        for at in [30_000, 35_000, 40_000] {
            assert!(reads.behind("b", &body(NodeState::Live, "i1", 1_000), at, &c));
        }
        assert!(reads.behind("b", &body(NodeState::Fenced, "i2", 10_000), 45_000, &c));
        assert_eq!(reads.newest("b"), Some(body(NodeState::Live, "i2", 21_000)));
    }

    /// An instance replaced by a newer one is succeeded only once that one
    /// is read writing again: i1, then i2 read once. Until i2 writes again,
    /// i1's body dated after i2's replaces it by date (as in 0.10.0); once
    /// it has, that body is behind whatever its date.
    #[test]
    fn a_replaced_instance_is_superseded_once_its_successor_writes_again() {
        let c = cfg();
        let live = |instance: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        for (confirmed, behind) in [(false, false), (true, true)] {
            let reads = NewestReads::new();
            reads.observe("b", &live("i1", 1_000), &c);
            reads.observe("b", &live("i2", 20_000), &c);
            if confirmed {
                reads.observe("b", &live("i2", 21_000), &c);
            }
            assert_eq!(
                reads.behind("b", &live("i1", 50_000), 30_000, &c),
                behind,
                "{confirmed}"
            );
        }
    }

    /// A stale body that replaced the running instance by its date, never
    /// held and never read writing again, never buries it: b runs as i2,
    /// and one stale read serves a predecessor p's body dated ahead, at 50
    /// s. It replaces i2's by date (as in 0.10.0); i2's later bodies are
    /// behind until their dates pass it, then i2 takes the entry back. The
    /// same with a created fence dated ahead.
    #[test]
    fn a_stale_body_dated_ahead_never_buries_the_running_instance() {
        let c = cfg();
        let live = |instance: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let reads = NewestReads::new();
        reads.observe("b", &live("i2", 20_000), &c);
        assert!(!reads.behind("b", &live("p", 50_000), 30_000, &c));
        for at in [31_000, 36_000, 41_000] {
            assert!(reads.behind("b", &live("i2", at), at, &c), "{at}");
        }
        assert!(!reads.behind("b", &live("i2", 50_001), 50_001, &c));
        assert_eq!(reads.newest("b"), Some(live("i2", 50_001)));
        let fence = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 40_000,
        };
        let reads = NewestReads::new();
        reads.observe("b", &live("j", 20_000), &c);
        assert!(!reads.behind("b", &fence, 30_000, &c));
        assert!(!reads.behind("b", &live("j", 42_001), 42_001, &c));
        assert_eq!(reads.newest("b"), Some(live("j", 42_001)));
    }

    /// Only a `live` body of the holder dated after the one held confirms
    /// it: a lagging replica replays a crashed predecessor p, `live(p)`
    /// dated after the running i2's body, then `fenced(p)` with the same
    /// date (a fence keeps it). Newer by the order, the fence is not p
    /// writing again, so i2 is not superseded and takes the entry back
    /// once its dates pass p's.
    #[test]
    fn a_fence_of_the_holder_never_confirms_it() {
        let c = cfg();
        let body = |state, instance: &str, at| NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let reads = NewestReads::new();
        reads.observe_at("b", &body(NodeState::Live, "i2", 49_000), Some(49_000), &c);
        let live_p = body(NodeState::Live, "p", 50_000);
        assert!(!reads.behind_at("b", &live_p, 49_500, Some(49_500), &c));
        let fenced_p = body(NodeState::Fenced, "p", 50_000);
        assert!(!reads.behind_at("b", &fenced_p, 49_600, Some(49_600), &c));
        let current = body(NodeState::Live, "i2", 50_001);
        assert!(!reads.behind_at("b", &current, 50_001, Some(50_001), &c));
        assert_eq!(reads.newest("b"), Some(current));
    }

    /// After an unpin to a stale body, the running instance takes the entry
    /// back at its first current read dated after that body, whatever stale
    /// reads come between (a replica stale one read in three): b runs as
    /// i2, a never-held predecessor i0's `released` body is unpinned after
    /// the window (the continuous-stale limit), then reads alternate
    /// between i0's body and i2's current one.
    #[test]
    fn a_displaced_instance_takes_the_entry_back_at_its_first_current_read() {
        let c = cfg();
        let window = c.ttl_ms() + c.grace_ms();
        let body = |state, instance: &str, at| NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let i0 = body(NodeState::Released, "i0", 1_000);
        let reads = NewestReads::new();
        reads.observe("b", &body(NodeState::Live, "i2", 20_000), &c);
        for at in (30_000..30_000 + window).step_by(5_000) {
            assert!(reads.behind("b", &i0, at, &c), "{at}");
        }
        assert!(!reads.behind("b", &i0, 30_000 + window, &c));
        assert!(!reads.behind("b", &i0, 46_000, &c));
        let current = body(NodeState::Live, "i2", 46_500);
        assert!(!reads.behind("b", &current, 46_500, &c));
        assert_eq!(reads.newest("b"), Some(current));
        assert!(reads.behind("b", &i0, 47_000, &c));
    }

    /// An instance an unpin displaced, dated ahead of the reader's clock, is
    /// held back: b ran as k on a clock 50 s ahead, then as m; m's bodies,
    /// read behind for the window, unpin it. A stale body of k, still dated
    /// beyond the reader's clock plus the skew, is behind and never takes
    /// the entry back by its date (nor does it start the run); once m is
    /// read writing again with a date past k's, k is succeeded.
    #[test]
    fn a_displaced_body_dated_ahead_is_held_back() {
        let c = cfg();
        let window = c.ttl_ms() + c.grace_ms();
        let live = |instance: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let k = live("k", 100_000);
        let reads = NewestReads::new();
        reads.observe_at("b", &k, Some(50_000), &c);
        for at in (50_000..50_000 + window).step_by(5_000) {
            assert!(
                reads.behind_at("b", &live("m", at), at, Some(at), &c),
                "{at}"
            );
        }
        let at = 50_000 + window;
        let unpinned = live("m", at);
        assert!(!reads.behind_at("b", &unpinned, at, Some(at), &c));
        for at in [66_000, 67_000, 68_000] {
            assert!(reads.behind_at("b", &k, at, Some(at), &c), "{at}");
        }
        assert_eq!(reads.newest("b"), Some(unpinned));
        reads.observe_at("b", &live("m", 100_500), Some(100_500), &c);
        assert!(reads.behind_at("b", &k, 101_000, Some(101_000), &c));
        assert_eq!(reads.newest("b"), Some(live("m", 100_500)));
    }

    /// A created fence dated at or before one that a node's body replaced is
    /// superseded too: b's lease was fenced over a missing object at 1 s,
    /// that fence raised (or created again) at 3 s, then b started again as
    /// i2. The fence of 1 s, served continuously for the window, stays
    /// behind. Matched by exact date, only the fence of 3 s was superseded
    /// and that of 1 s was unpinned, freeing i2's records.
    #[test]
    fn an_earlier_created_fence_than_one_replaced_is_superseded() {
        let c = cfg();
        let window = c.ttl_ms() + c.grace_ms();
        let fence = |at| NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: at,
        };
        let reads = NewestReads::new();
        reads.observe("b", &fence(1_000), &c);
        reads.observe("b", &fence(3_000), &c);
        reads.observe(
            "b",
            &NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("i2".into()),
                written_at_ms: 20_000,
            },
            &c,
        );
        // i2 read writing again: the fences before it are succeeded.
        reads.observe(
            "b",
            &NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("i2".into()),
                written_at_ms: 21_000,
            },
            &c,
        );
        for at in (30_000..=30_000 + window).step_by(5_000) {
            assert!(reads.behind("b", &fence(1_000), at, &c), "{at}");
        }
    }

    /// A body of an instance already succeeded is behind whatever its
    /// date: b ran as i1, then as i2; i1's body dated after i2's (i1's clock
    /// ran ahead, or was corrected back on i2) never becomes the newest
    /// again, through a judging read or a heartbeat's, and confirms
    /// nothing. With `UnpinsSuperseded` (the superseded instances ignored)
    /// it replaces i2's at once.
    #[test]
    fn a_superseded_body_dated_later_stays_behind() {
        let c = cfg();
        let live = |instance: &str, at| NodeLeaseObject {
            state: NodeState::Live,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        let fenced_i1 = NodeLeaseObject {
            state: NodeState::Fenced,
            ..live("i1", 50_000)
        };
        for (fault, held) in [
            (ReadFault::None, true),
            (ReadFault::UnpinsSuperseded, false),
        ] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &live("i1", 1_000), &c);
            reads.observe("b", &live("i2", 20_000), &c);
            reads.observe("b", &live("i2", 21_000), &c);
            assert_eq!(reads.behind("b", &fenced_i1, 30_000, &c), held, "{fault:?}");
            reads.observe("b", &live("i1", 60_000), &c);
            assert_eq!(
                reads.newest("b") == Some(live("i2", 21_000)),
                held,
                "{fault:?}"
            );
        }
        // A superseded body read between behind reads of a successor's
        // older body confirms nothing: that run still unpins.
        let reads = NewestReads::new();
        reads.observe("b", &live("i1", 1_000), &c);
        reads.observe("b", &live("i2", 20_000), &c);
        reads.observe("b", &live("i2", 21_000), &c);
        let back = live("i2", 18_000);
        for at in (30_000..45_000).step_by(5_000) {
            assert!(reads.behind("b", &back, at, &c));
            reads.observe("b", &live("i1", 90_000), &c);
        }
        assert!(!reads.behind("b", &back, 45_000, &c));
        assert_eq!(reads.newest("b"), Some(back));
    }

    /// The unpin window opens only after a continuous run of behind reads
    /// (seed 10239 of the stale-reads simulation, for any body): behind
    /// reads more than ttl apart start it again each time, so stale reads
    /// around outages with no reads never unpin the newest held, however
    /// long ago the first was. A body not superseded (a created fence, no
    /// instance) so the gap is what holds it; with `UnpinAcrossGap` (the
    /// window counted from the first read) the first read past the window
    /// unpins it. A
    /// run with each read within ttl of the one before still unpins.
    #[test]
    fn behind_reads_across_a_gap_never_unpin() {
        let c = cfg();
        let (ttl, window) = (c.ttl_ms(), c.ttl_ms() + c.grace_ms());
        let fence = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 1_000,
        };
        let live = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i1".into()),
            written_at_ms: 100_000,
        };
        for fault in [ReadFault::None, ReadFault::UnpinAcrossGap] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &live, &c);
            let mut at = 200_000;
            assert!(reads.behind("b", &fence, at, &c));
            for _ in 0..10 {
                at += ttl + 1;
                let behind = reads.behind("b", &fence, at, &c);
                if fault == ReadFault::None {
                    assert!(behind, "{at}: unpinned across a gap");
                } else if at - 200_000 >= window {
                    assert!(!behind, "{at}: kept with the window counted across gaps");
                    break;
                }
            }
            assert_eq!(
                reads.newest("b") == Some(live.clone()),
                fault == ReadFault::None,
                "{fault:?}"
            );
        }
        let reads = NewestReads::new();
        reads.observe("b", &live, &c);
        for at in (200_000..200_000 + window).step_by(usize::try_from(ttl).unwrap()) {
            assert!(reads.behind("b", &fence, at, &c), "{at}");
        }
        assert!(!reads.behind("b", &fence, 200_000 + window, &c));
        assert_eq!(reads.newest("b"), Some(fence));
    }

    /// A lease gone for the unpin window, every answer saying so, is kept
    /// in the table: its node's predecessor bodies stay behind once a new
    /// process of the id writes it again (seed 10077 of the stale-reads
    /// simulation: b's i1 fenced, its lease deleted out of band, absent for
    /// the window, b restarted as i2 and acquired, then i1's `live` body
    /// served stale freed i2's record). No gone entry is ever dropped.
    #[test]
    fn a_lease_gone_for_the_window_is_kept() {
        let c = cfg();
        let window = c.ttl_ms() + c.grace_ms();
        let body = |state, instance: &str, at| NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: at,
        };
        for (fault, kept) in [(ReadFault::None, true), (ReadFault::GoneDropped, false)] {
            let reads = NewestReads::with_fault(fault);
            reads.observe("b", &body(NodeState::Fenced, "i1", 10_000), &c);
            reads.gone_at("b", 20_000, &c);
            reads.gone_at("b", 20_000 + window, &c);
            assert_eq!(reads.newest("b").is_some(), kept, "{fault:?}");
            // i1's earlier live body, served stale after b restarted.
            assert_eq!(
                reads.behind(
                    "b",
                    &body(NodeState::Live, "i1", 9_000),
                    20_000 + window,
                    &c
                ),
                kept,
                "{fault:?}"
            );
        }
        // The same body read again during the absence starts it again.
        let reads = NewestReads::new();
        reads.observe("keep", &body(NodeState::Released, "k", 10_000), &c);
        reads.listed(|n| n != "keep", 100_000, &c);
        reads.observe("keep", &body(NodeState::Released, "k", 10_000), &c);
        reads.listed(|n| n != "keep", 100_000 + window, &c);
        assert!(reads.newest("keep").is_some());
        // Remembering nothing, it drops nothing either.
        let off = NewestReads::off();
        off.gone_at("b", 0, &c);
        assert!(off.is_empty());
    }

    /// A stale read of a predecessor's body never frees a record its
    /// current instance holds, once this process has read that instance's
    /// lease: b's i1 stopped cleanly long ago, b runs as i2 and holds the
    /// actor, and the bucket serves i1's `released` body to a's next reads.
    /// Read again, then refused as a stale read while it stays stale; held
    /// by i2 once a read is current.
    #[test]
    fn a_stale_read_of_a_predecessor_frees_nothing() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(100_000);
        let old = NodeLeaseObject {
            state: NodeState::Released,
            instance: Some("i1".into()),
            written_at_ms: 1_000,
        }
        .encode();
        mem.overwrite("nodes/b", Some(&old));
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
        run(lb.start(Some(&v))).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(hold.generation, 1);
        let reads = std::sync::Arc::new(NewestReads::new());
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        // a's heartbeat reads saw b live as i2.
        let current =
            NodeLeaseObject::decode(&run((&mem).get("nodes/b")).unwrap().unwrap().0).unwrap();
        reads.observe("b", &current, &cfg());
        // Stale on every read: refused, nothing written.
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), BEHIND_READS as u32));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::StaleRead { node: "b".into() })
        );
        assert_eq!(reads.behind_count(), BEHIND_READS as u64);
        // Stale once: read again, and the current body says b holds it.
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), 1));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::Held {
                node: "b".into(),
                instance: "i2".into()
            })
        );
        // Every read stale, with the exhausted read judged anyway: freed.
        let judging = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(
            std::sync::Arc::new(NewestReads::with_fault(ReadFault::ExhaustedJudged)),
        );
        judging.reads().observe("b", &current, &cfg());
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), BEHIND_READS as u32));
        assert_eq!(
            run(judging.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
            Ok(2),
            "judging an exhausted read takes the record b holds"
        );
        // Without the table (the rule before), one stale read frees it.
        let trusting = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg())
            .with_reads(std::sync::Arc::new(NewestReads::off()));
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), old.clone(), 1));
        assert_eq!(
            run(trusting.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
            Ok(3),
            "the unfixed rule takes the record a holds"
        );
    }

    /// The run of behind reads is timed on the table's monotonic clock, not
    /// the reader's wall clock: a's wall clock jumps ahead 9 s twice
    /// between judgements a moment apart, and the stale `released` body of
    /// b's predecessor stays behind (the window has not run), so it frees
    /// nothing. Timed on the wall clock, the jumps ran the window, and that
    /// body, judged, freed the record b holds.
    #[test]
    fn a_wall_clock_jump_never_opens_the_unpin_window() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        use std::sync::atomic::{AtomicU64, Ordering};
        let mem = Mem::default();
        let t = Cell::new(100_000);
        let old = NodeLeaseObject {
            state: NodeState::Released,
            instance: Some("i1".into()),
            written_at_ms: 1_000,
        }
        .encode();
        mem.overwrite("nodes/b", Some(&old));
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
        run(lb.start(Some(&v))).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        assert_eq!(
            run(b.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
            Ok(1)
        );
        let mono = std::sync::Arc::new(AtomicU64::new(7_000));
        let source = std::sync::Arc::clone(&mono);
        let reads = std::sync::Arc::new(
            NewestReads::new().with_monotonic(move || source.load(Ordering::Relaxed)),
        );
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        let current =
            NodeLeaseObject::decode(&run((&mem).get("nodes/b")).unwrap().unwrap().0).unwrap();
        reads.observe("b", &current, &cfg());
        for jump in [0, 9_000, 9_000, 9_000] {
            t.set(t.get() + jump);
            mono.fetch_add(100, Ordering::Relaxed);
            *mem.serve_stale.borrow_mut() =
                Some(("nodes/b".into(), old.clone(), BEHIND_READS as u32));
            assert_eq!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                Err(AcquireError::StaleRead { node: "b".into() }),
                "wall clock {}",
                t.get()
            );
        }
        assert_eq!(reads.newest("b"), Some(current));
    }

    /// An operator deleted b's lease while b ran as i1 on a clock ahead,
    /// and `cluster fence` created a fence dated by a clock behind it, so
    /// before i1's last `live` body. b then runs as i2 and holds the actor,
    /// and the bucket serves i1's `live` body to a once more. The created
    /// fence is newer than every body of a named instance dated less than
    /// twice the skew after it, so i1's body is behind and frees nothing
    /// (judged by date alone, the fence was behind and i1's body the
    /// newest, and that stale read took the record i2 held).
    #[test]
    fn a_created_fence_is_newer_than_the_bodies_before_it() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(100_500);
        let i1 = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i1".into()),
            written_at_ms: 101_000,
        };
        let fence = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 100_000,
        };
        mem.overwrite("nodes/b", Some(&i1.encode()));
        mem.overwrite(
            "owners/x",
            Some(
                &OwnerRecord {
                    holder: Some(("b".into(), "i1".into())),
                    generation: 1,
                    recorded: None,
                }
                .encode(),
            ),
        );
        let reads = std::sync::Arc::new(NewestReads::new());
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        // a's heartbeat reads saw i1 live.
        reads.observe("b", &i1, &cfg());
        // Deleted, and the fence created: current, so judged (not yet free).
        mem.overwrite("nodes/b", Some(&fence.encode()));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::Held {
                node: "b".into(),
                instance: "i1".into()
            })
        );
        assert_eq!(reads.newest("b"), Some(fence.clone()));
        assert_eq!(reads.behind_count(), 0);
        // b starts as i2 at the earliest its start check allows (twice the
        // skew after the fence, on its clock), and takes the actor.
        t.set(102_000);
        let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(Some(&v))).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(hold.generation, 2);
        // i1's body served once more: behind the fence, read again, and the
        // current body says i2 holds the actor.
        t.set(102_100);
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), i1.encode(), 1));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::Held {
                node: "b".into(),
                instance: "i2".into()
            })
        );
        assert_eq!(reads.behind_count(), 1);
    }

    /// What the window leaves to a successor that starts soon after a
    /// created fence (review of the window's first form, ttl plus grace):
    /// a pins b's fence (100 s), and b starts as i2 without waiting for
    /// the fence's date, as a node of 0.8.0 may when the fence lands near
    /// the end of its start check (at 101 s, inside the window), or at the
    /// earliest a node of this version starts (102 s). b takes the actor and
    /// renews at 114 s. At 116 s, past the fence's ttl plus grace, a's
    /// current read and then the fence served again both leave the record
    /// to i2, either way. Under a window of ttl plus grace, the renewed body
    /// was behind the fence and the fence then took the record.
    #[test]
    fn a_successor_soon_after_a_created_fence_keeps_its_record() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let fence = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 100_000,
        };
        for start in [101_000, 102_000] {
            let mem = Mem::default();
            let t = Cell::new(100_500);
            mem.overwrite("nodes/b", Some(&fence.encode()));
            let reads = std::sync::Arc::new(NewestReads::new());
            let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
            reads.observe("b", &fence, &cfg());
            t.set(start);
            let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
            let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
            run(lb.start(Some(&v))).unwrap();
            let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
            let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(hold.generation, 1);
            t.set(114_000);
            run(lb.renew()).unwrap();
            t.set(116_000);
            assert!(lb.is_valid());
            let held = Err(AcquireError::Held {
                node: "b".into(),
                instance: "i2".into(),
            });
            assert_eq!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                held,
                "start {start}: the current body"
            );
            *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), fence.encode(), 1));
            assert_eq!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                held,
                "start {start}: the fence served again"
            );
        }
    }

    /// The limit of the window in a cluster with nodes of 0.8.0 (ADR 0020,
    /// amendment on lease reads): a node of 0.8.0 whose start check ends
    /// right after a fence lands over its deleted lease may date its first
    /// body inside the window (101 s for a fence at 100 s). A reader whose
    /// last read of b is that body takes it for a stale read and keeps the
    /// fence; once the fence's ttl plus grace has passed, the fence served
    /// again frees the record b holds. A node of this version dates its
    /// first body past the window (102 s), and the same reads leave the
    /// record to b.
    #[test]
    fn a_start_inside_the_fence_window_is_not_closed() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let fence = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 100_000,
        };
        for (start, freed) in [(101_000, true), (102_000, false)] {
            let mem = Mem::default();
            let t = Cell::new(100_500);
            mem.overwrite("nodes/b", Some(&fence.encode()));
            let reads = std::sync::Arc::new(NewestReads::new());
            let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
            reads.observe("b", &fence, &cfg());
            t.set(start);
            let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
            let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
            run(lb.start(Some(&v))).unwrap();
            let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
            run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
            // a reads b's first body, and nothing of b after it.
            t.set(start + 100);
            let first = run((&mem).get("nodes/b")).unwrap().unwrap().0;
            let first = NodeLeaseObject::decode(&first).unwrap();
            assert_eq!(reads.behind("b", &first, t.get(), &cfg()), freed);
            // b renews; past the fence's ttl plus grace, the fence again.
            t.set(114_000);
            run(lb.renew()).unwrap();
            t.set(116_000);
            assert!(lb.is_valid());
            *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), fence.encode(), 1));
            let got = run(a.acquire("owners/x", || true, async || Ok(1)));
            if freed {
                assert_eq!(got.map(|h| h.generation), Ok(2), "the limit");
            } else {
                assert_eq!(
                    got,
                    Err(AcquireError::Held {
                        node: "b".into(),
                        instance: "i2".into()
                    })
                );
            }
        }
    }

    /// A created fence that lands late (ADR 0020, amendment of
    /// 2026-11-28): the operator's create, sent at 100 s, is still in
    /// flight (a bucket retrying it after a 5xx) when b starts at 108 s over
    /// no object and takes the actor. Then b's lease is deleted out of band,
    /// and the create lands at 109 s: `If-None-Match: *` cannot tell that
    /// absence from the one it was sent for. `operator_fence` dated it
    /// ahead by as long as its create may take to land, so at 115.5 s,
    /// while b's lease is valid until 116 s, it frees nothing; the record
    /// is free once that date is ttl plus grace old.
    #[test]
    fn a_created_fence_landing_late_frees_nothing_early() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        // The body the operator's create carries, as sent at 100 s.
        let sent = Mem::default();
        let t = Cell::new(100_000);
        assert!(matches!(
            run(operator_fence(
                &&sent,
                &At(&t),
                "nodes/b",
                FenceCreate::by_client(CREATED_FENCE_AHEAD_MS)
            )),
            Ok(OperatorFence::Fenced { created: true, .. })
        ));
        let fence = run((&sent).get("nodes/b")).unwrap().unwrap().0;
        let mem = Mem::default();
        t.set(108_000);
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "ib", cfg());
        run(lb.start(None)).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "ib", "nodes/", cfg());
        let hold = run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(hold.generation, 1);
        // Deleted out of band; the create lands at 109 s.
        t.set(109_000);
        mem.overwrite("nodes/b", None);
        mem.overwrite("nodes/b", Some(&fence));
        t.set(115_500);
        assert_eq!(lb.valid_until_ms(), Some(116_000));
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg());
        let held = Err(AcquireError::Held {
            node: "b".into(),
            instance: "ib".into(),
        });
        assert_eq!(run(a.acquire("owners/x", || true, async || Ok(1))), held);
        // Held until the fence's date is ttl plus grace old, free after.
        let free = NodeLeaseObject::decode(&fence).unwrap().written_at_ms
            + cfg().ttl_ms()
            + cfg().grace_ms();
        t.set(free);
        assert_eq!(run(a.acquire("owners/x", || true, async || Ok(1))), held);
        t.set(free + 1);
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
            Ok(2)
        );
    }

    /// Why a created fence's date is never moved back once it is dated
    /// ahead (ADR 0020, amendment of 2026-11-28): a reads the fence dated
    /// 140 s; were it then moved back to the bucket's time (101 s), b's
    /// next process could start over it at 116.1 s and take the actor, and
    /// a, served the first version again past 155 s, would free that
    /// record while b's lease is valid. `raise_created_fence` only moves a
    /// date forward.
    #[test]
    fn a_created_fence_is_never_moved_back() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(100_000);
        run(operator_fence(
            &&mem,
            &At(&t),
            "nodes/b",
            FenceCreate::by_client(CREATED_FENCE_AHEAD_MS),
        ))
        .unwrap();
        let ahead = run((&mem).get("nodes/b")).unwrap().unwrap().0;
        assert_eq!(
            NodeLeaseObject::decode(&ahead).unwrap().written_at_ms,
            140_000
        );
        assert_eq!(
            run(raise_created_fence(&&mem, "nodes/b", 101_000)),
            Ok(false)
        );
        let reads = std::sync::Arc::new(NewestReads::new());
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        reads.observe("b", &NodeLeaseObject::decode(&ahead).unwrap(), &cfg());
        // Moved back by hand, as a settle to the bucket's time would.
        let back = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: None,
            written_at_ms: 101_000,
        };
        mem.overwrite("nodes/b", Some(&back.encode()));
        t.set(116_100);
        let v = run((&mem).get("nodes/b")).unwrap().unwrap().1;
        let mut lb = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lb.start(Some(&v))).unwrap();
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        t.set(150_000);
        run(lb.renew()).unwrap();
        t.set(155_100);
        assert!(lb.is_valid());
        *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), ahead, 1));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
            Ok(2),
            "moved back, the fence frees a running process's record"
        );
    }

    /// A bucket whose creates never answer (a client still retrying),
    /// over `Mem` otherwise.
    struct ParkedCreates<'a>(&'a crate::lease::tests::Mem);

    impl Bucket for ParkedCreates<'_> {
        async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
            self.0.get(key).await
        }
        async fn create(&self, _key: &str, _body: Vec<u8>) -> Result<Version, BucketError> {
            std::future::pending().await
        }
        async fn replace(
            &self,
            key: &str,
            body: Vec<u8>,
            expected: &Version,
        ) -> Result<Version, BucketError> {
            self.0.replace(key, body, expected).await
        }
    }

    /// Only the create is bounded: a create still parked when its timer
    /// fires is given up (`Unavailable`, the timer asked for the bound, and
    /// nothing written after), while a fence over a live lease is not given
    /// up by that timer.
    #[test]
    fn only_the_create_of_an_operator_fence_is_given_up() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(100_000);
        let asked = Cell::new(None);
        let create = FenceCreate::bounded(OPERATOR_FENCE_BOUND_MS, |ms| {
            asked.set(Some(ms));
            std::future::ready(())
        });
        assert_eq!(create.ahead_ms(), CREATED_FENCE_AHEAD_MS);
        let parked = ParkedCreates(&mem);
        assert!(matches!(
            run(operator_fence(&parked, &At(&t), "nodes/b", create)),
            Err(BucketError::Unavailable(_))
        ));
        assert_eq!(asked.get(), Some(OPERATOR_FENCE_BOUND_MS));
        assert_eq!(run((&mem).get("nodes/b")), Ok(None));
        // Over a live lease: fenced, though the same timer fires at once.
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(lease.start(None)).unwrap();
        let create = FenceCreate::bounded(OPERATOR_FENCE_BOUND_MS, |_| std::future::ready(()));
        assert_eq!(
            run(operator_fence(&parked, &At(&t), "nodes/a", create)),
            Ok(OperatorFence::Fenced {
                written_at_ms: 100_000,
                instance: Some("i1".into()),
                created: false
            })
        );
    }

    /// An operator's clock behind the bucket's is detected once the
    /// fence's last-modified time is more than the skew (1 s) after the
    /// clock that dated it (its date less the date ahead); the figure adds
    /// the second of resolution, an upper bound. The bucket's time a fence
    /// is raised to is its last-modified time plus a second and the skew.
    #[test]
    fn an_operator_clock_behind_is_detected_past_the_skew() {
        let c = cfg();
        let ahead = CREATED_FENCE_AHEAD_MS;
        assert_eq!(bucket_time_ms(100_000, &c), 102_000);
        // Read at the bucket's time: nothing.
        assert_eq!(
            operator_clock_behind_ms(102_000 + ahead, ahead, 100_000, &c),
            None
        );
        // Last modified 1 s after the clock read: within the skew.
        assert_eq!(
            operator_clock_behind_ms(99_000 + ahead, ahead, 100_000, &c),
            None
        );
        // 1.001 s and 18 s after: detected, up to a second more.
        assert_eq!(
            operator_clock_behind_ms(98_999 + ahead, ahead, 100_000, &c),
            Some(2_001)
        );
        assert_eq!(
            operator_clock_behind_ms(82_000 + ahead, ahead, 100_000, &c),
            Some(19_000)
        );
        // Ahead: nothing.
        assert_eq!(
            operator_clock_behind_ms(150_000 + ahead, ahead, 100_000, &c),
            None
        );
    }

    /// The create's timer ends at its bound by the monotonic sleep alone
    /// when the wall clock keeps pace; after a suspend (the wall clock past
    /// the bound, the sleep not), within one step of the resume; and a wall
    /// clock stepped back does not make it later than the monotonic bound.
    #[test]
    fn a_create_is_given_up_by_the_wall_clock_after_a_suspend() {
        use crate::lease::tests::{At, run};
        use std::cell::Cell;
        let wall = Cell::new(100_000);
        let slept = Cell::new(0);
        // Each sleep advances the wall clock by `pace(step)`.
        let timer = |pace: &dyn Fn(u64) -> u64| {
            wall.set(100_000);
            slept.set(0);
            run(give_up_after(OPERATOR_FENCE_BOUND_MS, At(&wall), |step| {
                assert!(step <= GIVE_UP_STEP_MS);
                slept.set(slept.get() + step);
                wall.set(wall.get() + pace(step));
                std::future::ready(())
            }));
            (slept.get(), wall.get())
        };
        // In pace: the whole bound, by the sleep.
        assert_eq!(timer(&|s| s), (OPERATOR_FENCE_BOUND_MS, 110_000));
        // Suspended for a minute during the third step: it ends there.
        let n = Cell::new(0);
        let suspended = |s| {
            n.set(n.get() + 1);
            if n.get() == 3 { s + 60_000 } else { s }
        };
        assert_eq!(timer(&suspended), (3 * GIVE_UP_STEP_MS, 160_300));
        // The wall clock stands still (stepped back at each sleep): the
        // monotonic bound still ends it.
        assert_eq!(timer(&|_| 0).0, OPERATOR_FENCE_BOUND_MS);
    }

    /// b's clock steps back while it runs as i2, then b is fenced: the
    /// fence keeps i2's last date, earlier than a live body a read before
    /// the step. Dated before the body held, the fence cannot be told from
    /// a stale read of an end that i2 wrote `live` after (ADR 0020,
    /// amendment of 2026-11-30 (3)), so it is behind until behind reads ran
    /// continuously for the unpin window (ttl plus grace); then it is
    /// unpinned, judged, and the record b held frees, its date long past.
    #[test]
    fn a_fence_after_a_clock_step_back_frees_after_ttl_and_grace() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(50_000);
        let body = |state, at| NodeLeaseObject {
            state,
            instance: Some("i2".into()),
            written_at_ms: at,
        };
        mem.overwrite(
            "owners/x",
            Some(
                &OwnerRecord {
                    holder: Some(("b".into(), "i2".into())),
                    generation: 3,
                    recorded: None,
                }
                .encode(),
            ),
        );
        // a's monotonic clock, kept with its wall clock here.
        let mono = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(50_000));
        let source = std::sync::Arc::clone(&mono);
        let reads = std::sync::Arc::new(
            NewestReads::new()
                .with_monotonic(move || source.load(std::sync::atomic::Ordering::Relaxed)),
        );
        let set = |at| {
            t.set(at);
            mono.store(at, std::sync::atomic::Ordering::Relaxed);
        };
        let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
        // a read b live as i2 at 50 s; b's clock then went back 20 s.
        reads.observe("b", &body(NodeState::Live, 50_000), &cfg());
        mem.overwrite("nodes/b", Some(&body(NodeState::Live, 30_000).encode()));
        set(52_000);
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::StaleRead { node: "b".into() }),
            "a live body of i2 dated before one read is not judged"
        );
        // Fenced over that body: it keeps 30 s. Behind for the window,
        // read every 5 s.
        mem.overwrite("nodes/b", Some(&body(NodeState::Fenced, 30_000).encode()));
        for at in [53_000, 58_000, 63_000] {
            set(at);
            assert_eq!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                Err(AcquireError::StaleRead { node: "b".into() }),
                "{at}"
            );
        }
        set(68_000);
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))).map(|h| h.generation),
            Ok(4)
        );
    }

    /// The read back after a failed acquisition write judges the rival's
    /// lease as the acquisition does: a rival b as i3 took the record, a
    /// read b live as i3, and the bucket serves b's earlier `live` body as
    /// i2 once. Read again: the race is lost to i3 (`Held`). Judged as read
    /// (the fault), the stale body frees i3's record and the acquire stays
    /// unresolved instead.
    #[test]
    fn the_read_back_never_judges_a_stale_body() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(100_000);
        let live = |i: &str, at| {
            NodeLeaseObject {
                state: NodeState::Live,
                instance: Some(i.into()),
                written_at_ms: at,
            }
            .encode()
        };
        let record = |holder: Option<(&str, &str)>, generation| {
            OwnerRecord {
                holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                generation,
                recorded: None,
            }
            .encode()
        };
        mem.overwrite("nodes/b", Some(&live("i3", 99_000)));
        for (fault, want) in [
            (
                ReadFault::None,
                Err(AcquireError::Held {
                    node: "b".into(),
                    instance: "i3".into(),
                }),
            ),
            (
                ReadFault::ReadBackUnchecked,
                Err(AcquireError::Unresolved {
                    generation: 5,
                    before: Some(Box::new(OwnerRecord {
                        holder: None,
                        generation: 4,
                        recorded: None,
                    })),
                }),
            ),
        ] {
            let reads = std::sync::Arc::new(NewestReads::with_fault(fault));
            let a = Owners::new(&mem, At(&t), "a", "a1", "nodes/", cfg()).with_reads(reads.clone());
            reads.observe(
                "b",
                &NodeLeaseObject::decode(&live("i3", 99_000)).unwrap(),
                &cfg(),
            );
            mem.overwrite("owners/r", Some(&record(None, 4)));
            *mem.steal_next.borrow_mut() = Some(("owners/r".into(), record(Some(("b", "i3")), 5)));
            *mem.serve_stale.borrow_mut() = Some(("nodes/b".into(), live("i2", 90_000), 1));
            assert_eq!(
                run(a.acquire("owners/r", || true, async || Ok(1))),
                want,
                "{fault:?}"
            );
        }
    }

    /// A version 2 record (ADR 0035) is read everywhere a version 1 record
    /// is, but a node whose app has not enabled the format never writes
    /// over one: acquisition (either path) refuses with a format mismatch,
    /// and a release or a resolution over it writes nothing.
    #[test]
    fn a_version_2_record_is_read_but_never_written_over() {
        use crate::lease::tests::{At, Mem, run};
        use crate::recorded_head::{Completeness, Position, RecordedHead};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let mut lease = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
        run(lease.start(None)).unwrap();
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let recorded = RecordedHead {
            head: Position::Known {
                generation: 4,
                txid: 9,
                checksum: 0xfeed,
            },
            set_at: 5,
            completeness: Completeness::Complete,
            idle_since_ms: None,
            witness: None,
            tail: None,
        };
        let released = OwnerRecord {
            holder: None,
            generation: 5,
            recorded: Some(recorded),
        };
        let read = |k: &str| run((&mem).get(k)).unwrap().unwrap();

        mem.overwrite("owners/x", Some(&released.encode()));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::FormatMismatch)
        );
        let (_, version) = read("owners/x");
        assert_eq!(
            run(a.acquire_unchanged("owners/x", |v| v == &version, || true)),
            Err(AcquireError::FormatMismatch)
        );
        assert_eq!(read("owners/x").0, released.encode());

        // Held by this very process in version 2 (which this binary never
        // writes): routing and the read helpers see it; a release or a
        // resolution never replaces it with version 1 bytes.
        let mine = OwnerRecord {
            holder: Some(("a".into(), "i1".into())),
            generation: 6,
            recorded: Some(RecordedHead {
                completeness: Completeness::LowerBound,
                ..recorded
            }),
        };
        mem.overwrite("owners/x", Some(&mine.encode()));
        let (_, version) = read("owners/x");
        assert_eq!(run(a.still_names_this("owners/x", 6)), Ok(true));
        assert_eq!(run(a.names_this_instance("owners/x")), Ok(true));
        let hold = Hold {
            key: "owners/x".into(),
            generation: 6,
            version,
            previous: None,
            head: Default::default(),
        };
        let _ = hold;
        assert_eq!(
            run(a.resolve("owners/x", 6, None, false)),
            Released::Pending
        );
        assert_eq!(read("owners/x").0, mine.encode());

        // Another live node's version 2 record routes there.
        let theirs = OwnerRecord {
            holder: Some(("b".into(), "i2".into())),
            generation: 7,
            recorded: mine.recorded,
        };
        mem.overwrite("owners/x", Some(&theirs.encode()));
        assert_eq!(
            run(a.other_owner("owners/x", |n, i| n == "b" && i == "i2")),
            Ok(Some("b".into()))
        );
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::FormatMismatch)
        );
        // A migration tombstone is unreadable: never acquired.
        mem.overwrite("owners/x", Some(b"wasmkeep-owner moved\np2/\n"));
        assert_eq!(
            run(a.acquire("owners/x", || true, async || Ok(1))),
            Err(AcquireError::Corrupt)
        );
    }

    /// A version 2 record whose fields would not decode (a stamp above its
    /// generation, here) is never written: refused, nothing sent.
    #[test]
    fn an_invalid_version_2_record_is_never_written() {
        use crate::lease::tests::{At, Mem, run};
        use crate::local_heads::Requirement;
        use crate::recorded_head::{Completeness, Position};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        a.set_recorded_head(true);
        let bad = Requirement {
            head: Position::Known {
                generation: 9,
                txid: 3,
                checksum: 1,
            },
            set_at: 99,
            completeness: Completeness::Complete,
        };
        let got = run(a.acquire_prepared(
            "owners/x",
            || true,
            async || Ok(1),
            |_, _| Ok(Some((bad, 1))),
        ));
        assert_eq!(got, Err(AcquireError::Corrupt));
        assert!(
            run((&mem).get("owners/x")).unwrap().is_none(),
            "nothing written"
        );
    }

    /// Review of S3 (M1): an idle origin is carried only from a released
    /// record. A record held by a node that crashed after activating the
    /// actor (verified, writes served) still carries the origin its own
    /// acquisition took; the takeover must not carry it on, or a recently
    /// active actor would be expired as idle.
    #[test]
    fn an_idle_origin_is_carried_only_from_a_released_record() {
        use crate::lease::tests::{At, Mem, run};
        use std::cell::Cell;
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
        let b = Owners::new(&mem, At(&t), "b", "i2", "nodes/", cfg());
        for o in [&a, &b] {
            o.set_recorded_head(true);
        }
        let idle = |k: &str| {
            OwnerRecord::decode(&run((&mem).get(k)).unwrap().unwrap().0)
                .unwrap()
                .recorded
                .and_then(|r| r.idle_since_ms)
        };
        // A refused expiry left the origin in a released record.
        let released = OwnerRecord {
            holder: None,
            generation: 3,
            recorded: Some(RecordedHead {
                idle_since_ms: Some(1_234),
                ..RecordedHead::UNKNOWN
            }),
        };
        mem.overwrite("owners/x", Some(&released.encode()));
        // B takes it (carried: the record was released), activates, and
        // crashes holding it.
        run(b.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(idle("owners/x"), Some(1_234));
        let fenced = NodeLeaseObject {
            state: NodeState::Fenced,
            instance: Some("i2".into()),
            written_at_ms: 0,
        };
        mem.overwrite("nodes/b", Some(&fenced.encode()));
        t.set(100_000);
        // The takeover over B's held record carries no origin.
        let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
        assert_eq!(idle("owners/x"), None);
        assert_eq!(hold.head.idle_since_ms, None);
        assert_eq!(run(a.release(&hold)), Released::Released);
        assert_eq!(idle("owners/x"), None, "released without the stale origin");
    }

    /// The mark of `cluster forget` (ADR 0043): exactly its two lines, and
    /// never read as a node lease, a heartbeat or a lost lease's unknown
    /// object.
    #[test]
    fn a_forgotten_mark_is_exact_or_not_one() {
        let mark = encode_forgotten(1_700_000_000_123);
        assert_eq!(mark, b"wasmkeep-node-forgotten 1\n1700000000123\n");
        assert_eq!(forgotten(&mark), Some(1_700_000_000_123));
        assert_eq!(forgotten(&encode_forgotten(0)), Some(0));
        for other in [
            &b""[..],
            b"wasmkeep-node-forgotten 1\n",
            b"wasmkeep-node-forgotten 1\n\n",
            b"wasmkeep-node-forgotten 1\n12",
            b"wasmkeep-node-forgotten 1\n12\n\n",
            b"wasmkeep-node-forgotten 1\r\n12\r\n",
            b"wasmkeep-node-forgotten 1\n012\n",
            b"wasmkeep-node-forgotten 1\n+12\n",
            b"wasmkeep-node-forgotten 1\n12 \n",
            b"wasmkeep-node-forgotten 1\n12\nmore\n",
            b"wasmkeep-node-forgotten 2\n12\n",
            b"wasmkeep-node-forgotten 10\n12\n",
            b"wasmkeep-node 3\nreleased i1\n12\n",
            b"\xff\xfe",
        ] {
            assert_eq!(
                forgotten(other),
                None,
                "{:?}",
                String::from_utf8_lossy(other)
            );
        }
        // Not a lease, in any reader of one.
        assert_eq!(NodeLeaseObject::decode(&mark), None);
        assert_eq!(crate::membership::NodeInfo::decode(&mark), None);
        assert!(tail(&mark).is_empty());
        assert_eq!(LostCause::of(Some(&mark)), LostCause::Forgotten);
        // And a lease is not a mark.
        let released = NodeLeaseObject {
            state: NodeState::Released,
            instance: Some("i1".into()),
            written_at_ms: 12,
        };
        assert_eq!(forgotten(&released.encode()), None);
        assert_eq!(LostCause::of(Some(&released.encode())), LostCause::Released);
    }

    /// A node's lease writes are conditional, so none lands over the mark:
    /// a first write conditioned on the released lease the start check
    /// read fails once `cluster forget` replaced it, and says why. A fence
    /// does not write over it either.
    #[test]
    fn a_node_never_writes_over_a_forgotten_mark() {
        use crate::lease::tests::{At, Mem, run};
        let mem = Mem::default();
        let t = std::cell::Cell::new(100_000);
        let mut old = NodeLease::new(&mem, At(&t), "nodes/a", "i1", cfg());
        run(old.start(None)).unwrap();
        run(old.release()).unwrap();
        let (_, released) = run((&mem).get("nodes/a")).unwrap().unwrap();
        // `cluster forget` is half-way: the mark is written, not deleted.
        let mark = encode_forgotten(100_500);
        run((&mem).replace("nodes/a", mark.clone(), &released)).unwrap();
        let mut new = NodeLease::new(&mem, At(&t), "nodes/a", "i2", cfg());
        assert_eq!(
            run(new.start(Some(&released))),
            Err(NodeLeaseError::Lost(LostCause::Forgotten))
        );
        assert_eq!(
            run(new.start(None)),
            Err(NodeLeaseError::Lost(LostCause::Forgotten))
        );
        assert!(!new.is_valid());
        assert_eq!(
            run(operator_fence(
                &&mem,
                &At(&t),
                "nodes/a",
                FenceCreate::by_client(1_000)
            )),
            Ok(OperatorFence::Forgotten)
        );
        assert_eq!(
            run(fence(&&mem, &At(&t), &cfg(), "nodes/a", "i1", 100_000)),
            Fence::NotLive
        );
        assert_eq!(
            run(raise_created_fence(&&mem, "nodes/a", 999_000)),
            Ok(false)
        );
        assert_eq!(run((&mem).get("nodes/a")).unwrap().unwrap().0, mark);
        // Once the command deleted it, the node creates its lease.
        mem.overwrite("nodes/a", None);
        assert_eq!(run(new.start(None)), Ok(()));
        assert!(new.is_valid());
    }

    #[cfg(feature = "object-store")]
    mod forget {
        use super::*;
        use crate::control::Keys as _;
        use crate::object_store::ObjectStoreBucket;

        fn bucket() -> ObjectStoreBucket {
            ObjectStoreBucket::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                "wk",
            )
        }

        /// A timer that never ends: the delete is waited for.
        fn never() -> std::future::Pending<()> {
            std::future::pending()
        }

        /// A remover held between its read and its delete: the delete is
        /// sent only once `gate` opens.
        struct Held(ObjectStoreBucket, std::sync::Arc<tokio::sync::Notify>);

        impl Bucket for Held {
            async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
                self.0.get(key).await
            }
            async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
                self.0.create(key, body).await
            }
            async fn replace(
                &self,
                key: &str,
                body: Vec<u8>,
                expected: &Version,
            ) -> Result<Version, BucketError> {
                self.0.replace(key, body, expected).await
            }
        }

        impl crate::control::Keys for Held {
            async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
                self.0.list_keys(prefix).await
            }
            async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
                self.0.put_empty(key).await
            }
            async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
                self.0.put_body(key, body).await
            }
            async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
                self.0.get_body(key).await
            }
            async fn delete(&self, key: &str) -> Result<(), BucketError> {
                self.1.notified().await;
                crate::control::Keys::delete(&self.0, key).await
            }
        }

        /// Two removers end one mark that stayed (ADR 0020, amendment of
        /// 2026-11-27). The first is held between its read of the mark and
        /// its delete; the second deletes it, and a node starting under
        /// that id creates its lease. The first one's deadline, taken
        /// before its read, has passed by the time it could send its
        /// delete: it sends nothing, and the node keeps its lease. A
        /// remover that reads after the node wrote, or finds another mark
        /// than the one it selected, deletes nothing.
        #[tokio::test]
        async fn a_held_remover_never_deletes_a_lease_written_after_the_mark() {
            let b = bucket();
            let mark = b.create("nodes/a", encode_forgotten(5)).await.unwrap();
            let gate = std::sync::Arc::new(tokio::sync::Notify::new());
            let held = Held(b.clone(), std::sync::Arc::clone(&gate));
            let (deadline, passed) = tokio::sync::oneshot::channel::<()>();
            let first = {
                let mark = mark.clone();
                tokio::spawn(async move {
                    let give_up = async move {
                        let _ = passed.await;
                    };
                    forget_finish_mark(&held, "nodes/a", Some(&mark), give_up).await
                })
            };
            // The first remover has read the mark and waits to send.
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                forget_finish_mark(&b, "nodes/a", Some(&mark), never()).await,
                Ok(Forgot::Removed)
            );
            let live = lease(NodeState::Live, "i2");
            b.create("nodes/a", live.clone()).await.unwrap();
            // Its deadline passes, and it could now send its delete.
            gate.notify_one();
            deadline.send(()).unwrap();
            assert_eq!(first.await.unwrap(), Ok(Forgot::Unfinished));
            assert_eq!(b.get("nodes/a").await.unwrap().unwrap().0, live);
            // A remover reading after the node wrote: nothing deleted.
            assert_eq!(
                forget_finish_mark(&b, "nodes/a", Some(&mark), never()).await,
                Ok(Forgot::Changed)
            );
            // Another mark than the one selected: nothing deleted.
            b.put_body("nodes/c", encode_forgotten(7)).await.unwrap();
            let (_, selected) = b.get("nodes/c").await.unwrap().unwrap();
            b.put_body("nodes/c", encode_forgotten(8)).await.unwrap();
            assert_eq!(
                forget_finish_mark(&b, "nodes/c", Some(&selected), never()).await,
                Ok(Forgot::Changed)
            );
            assert!(b.get("nodes/c").await.unwrap().is_some());
        }

        /// A bucket whose DELETE gets no answer: a client that keeps
        /// sending it again.
        struct NoDelete(ObjectStoreBucket);

        impl Bucket for NoDelete {
            async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
                self.0.get(key).await
            }
            async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
                self.0.create(key, body).await
            }
            async fn replace(
                &self,
                key: &str,
                body: Vec<u8>,
                expected: &Version,
            ) -> Result<Version, BucketError> {
                self.0.replace(key, body, expected).await
            }
        }

        impl crate::control::Keys for NoDelete {
            async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
                self.0.list_keys(prefix).await
            }
            async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
                self.0.put_empty(key).await
            }
            async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
                self.0.put_body(key, body).await
            }
            async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
                self.0.get_body(key).await
            }
            async fn delete(&self, _key: &str) -> Result<(), BucketError> {
                std::future::pending().await
            }
        }

        /// The mark's delete is bounded: one that gets no answer before
        /// the timer ends is given up (no retry lands much later, on a
        /// lease a node created meanwhile), the mark stays, and the next
        /// run reads the key first. A timer that has already ended sends
        /// no request at all.
        #[tokio::test]
        async fn a_delete_of_the_mark_that_gets_no_answer_is_given_up() {
            let cfg = LeaseConfig::default_safe();
            let bound = forget_delete_bound_ms(&cfg);
            assert_eq!(bound, 10_000);
            assert!(bound < cfg.ttl_ms() + cfg.grace_ms());
            let b = NoDelete(bucket());
            let version =
                b.0.create("nodes/a", lease(NodeState::Released, "i1"))
                    .await
                    .unwrap();
            let ended = std::future::ready(());
            assert_eq!(
                forget_released(&b, "nodes/a", &version, 99, ended).await,
                Ok(Forgot::Unfinished)
            );
            let (body, _) = b.0.get("nodes/a").await.unwrap().unwrap();
            assert_eq!(forgotten(&body), Some(99));
            assert_eq!(
                forget_finish(&b, "nodes/a", std::future::ready(())).await,
                Ok(Forgot::Unfinished)
            );
            assert!(b.0.get("nodes/a").await.unwrap().is_some());
            // A deadline already passed sends nothing, even to a bucket
            // that answers; before it, removed.
            assert_eq!(
                forget_finish(&b.0, "nodes/a", std::future::ready(())).await,
                Ok(Forgot::Unfinished)
            );
            assert!(b.0.get("nodes/a").await.unwrap().is_some());
            assert_eq!(
                forget_finish(&b.0, "nodes/a", never()).await,
                Ok(Forgot::Removed)
            );
            assert_eq!(b.0.get("nodes/a").await, Ok(None));
        }

        fn lease(state: NodeState, instance: &str) -> Vec<u8> {
            NodeLeaseObject {
                state,
                instance: Some(instance.into()),
                written_at_ms: 12,
            }
            .encode_with(b"a\nhttp://a\n0.9.0\nacme/shop\n")
        }

        /// The removal is the mark, written only over the version that
        /// was checked, then the delete.
        #[tokio::test]
        async fn forget_removes_the_released_lease_it_checked() {
            let b = bucket();
            let version = b
                .create("nodes/a", lease(NodeState::Released, "i1"))
                .await
                .unwrap();
            assert_eq!(
                forget_released(&b, "nodes/a", &version, 99, never()).await,
                Ok(Forgot::Removed)
            );
            assert_eq!(b.get("nodes/a").await, Ok(None));
            // Again, over nothing: the condition fails, nothing is created.
            assert_eq!(
                forget_released(&b, "nodes/a", &version, 99, never()).await,
                Ok(Forgot::Changed)
            );
            assert_eq!(b.get("nodes/a").await, Ok(None));
        }

        /// A process that started under the id after the lease was
        /// checked wrote its own over it: the mark's condition fails, and
        /// its lease stays. Before the mark, the delete removed it.
        #[tokio::test]
        async fn forget_leaves_a_lease_written_since_it_was_checked() {
            let b = bucket();
            let checked = b
                .create("nodes/a", lease(NodeState::Released, "i1"))
                .await
                .unwrap();
            let live = lease(NodeState::Live, "i2");
            b.replace("nodes/a", live.clone(), &checked).await.unwrap();
            assert_eq!(
                forget_released(&b, "nodes/a", &checked, 99, never()).await,
                Ok(Forgot::Changed)
            );
            assert_eq!(b.get("nodes/a").await.unwrap().unwrap().0, live);
            // Nor does the end of an unfinished removal touch a lease.
            assert_eq!(
                forget_finish(&b, "nodes/a", never()).await,
                Ok(Forgot::Changed)
            );
            assert_eq!(b.get("nodes/a").await.unwrap().unwrap().0, live);
        }

        /// A run that wrote the mark and stopped there is ended by the
        /// next one.
        #[tokio::test]
        async fn forget_ends_a_removal_that_did_not_finish() {
            let b = bucket();
            assert_eq!(
                forget_finish(&b, "nodes/a", never()).await,
                Ok(Forgot::Changed)
            );
            b.put_body("nodes/a", encode_forgotten(99)).await.unwrap();
            assert_eq!(
                forget_finish(&b, "nodes/a", never()).await,
                Ok(Forgot::Removed)
            );
            assert_eq!(b.get("nodes/a").await, Ok(None));
        }
    }

    /// ADR 0046's second amendment, inside `Owners`. Fixtures: node
    /// `b` is live as instance `i2`, so a record naming `b`/`old` is free
    /// at once; `w` is a witness's node.
    mod peers {
        use super::*;
        use crate::hold_cell::{self, Peers};
        use crate::lease::tests::{At, Mem, run};
        use crate::recorded_head::{Position, StoreId, Witness};
        use std::cell::Cell;
        use std::sync::Mutex;

        const STORE: StoreId = StoreId([7; 16]);

        fn witness() -> Witness {
            Witness {
                node: crate::recorded_head::NodeName::new("w").unwrap(),
                store: STORE,
            }
        }

        fn tail(generation: u64) -> Tail {
            Tail {
                node: crate::recorded_head::NodeName::new("w").unwrap(),
                store: STORE,
                generation,
            }
        }

        fn record(
            holder: Option<(&str, &str)>,
            generation: u64,
            witness: Option<Witness>,
            tail: Option<Tail>,
        ) -> OwnerRecord {
            OwnerRecord {
                holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
                generation,
                recorded: Some(RecordedHead {
                    witness,
                    tail,
                    ..RecordedHead::UNKNOWN
                }),
            }
        }

        fn read(mem: &Mem) -> OwnerRecord {
            OwnerRecord::decode(&run(mem.get("owners/x")).unwrap().unwrap().0).unwrap()
        }

        fn bytes(mem: &Mem) -> Vec<u8> {
            run(mem.get("owners/x")).unwrap().unwrap().0
        }

        /// `a`, with the recorded head and the gate of version 3 open,
        /// beside a live `b` (instance `i2`).
        fn setup<'a>(mem: &'a Mem, t: &'a Cell<u64>) -> Owners<&'a Mem, At<'a>> {
            let mut lease = NodeLease::new(mem, At(t), "nodes/b", "i2", cfg());
            run(lease.start(None)).unwrap();
            let a = Owners::new(mem, At(t), "a", "i1", "nodes/", cfg());
            a.set_recorded_head(true);
            a.set_witness_format(true);
            a.set_floor(Some(crate::takeover::REWRITE_SINCE));
            a
        }

        /// Below the floor of the release that adds it, a hold never
        /// writes its record twice: it behaves as the release before.
        #[test]
        fn nothing_is_rewritten_below_the_floor() {
            use crate::app_format::floor::Minor;
            use crate::hold_cell::NoRewrite;
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let mut lease = NodeLease::new(&mem, At(&t), "nodes/b", "i2", cfg());
            run(lease.start(None)).unwrap();
            let a = Owners::new(&mem, At(&t), "a", "i1", "nodes/", cfg());
            a.set_recorded_head(true);
            a.set_witness_format(true);
            let cell = held(&a);
            let before = bytes(&mem);
            for floor in [
                None,
                Some(Minor {
                    major: 0,
                    minor: 12,
                }),
            ] {
                a.set_floor(floor);
                for to in [Some(other()), None] {
                    assert_eq!(a.rewriting(&cell, || true, to), Err(NoRewrite::Gate));
                }
                assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::NotSent);
            }
            assert_eq!(bytes(&mem), before);
            assert!(!crate::takeover::may_rewrite(None, true));
            assert!(!crate::takeover::may_rewrite(
                Some(crate::takeover::REWRITE_SINCE),
                false
            ));
            // At the floor: it may. A floor read lower later changes
            // nothing: a floor never goes down.
            a.set_floor(Some(crate::takeover::REWRITE_SINCE));
            a.set_floor(None);
            a.rewriting(&cell, || true, Some(other())).unwrap();
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        }

        #[test]
        fn acquiring_turns_a_held_witness_into_a_tail_and_copies_a_tail() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            // Rule 1: a held record that names a witness, freed.
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("b", "old")), 4, Some(witness()), None).encode()),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(hold.generation, 5);
            assert_eq!(hold.previous.as_deref(), Some("b"));
            assert_eq!(read(&mem).tail(), Some(&tail(4)));
            assert_eq!(read(&mem).witness(), None);
            assert_eq!(hold.head.peers.tail, Some(tail(4)));
            assert_eq!(hold.head.peers.witness, None);
            assert!(!hold.head.peers.tail_resolved);
            // The taker stops before resolving, twice: each acquisition
            // copies the tail unchanged, generation included.
            for (holder, generation) in [(("b", "old"), 6), (("a", "i1"), 7)] {
                let before = read(&mem);
                mem.overwrite(
                    "owners/x",
                    Some(
                        &OwnerRecord {
                            holder: Some((holder.0.into(), holder.1.into())),
                            ..before
                        }
                        .encode(),
                    ),
                );
                let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
                assert_eq!(hold.generation, generation);
                assert_eq!(read(&mem).tail(), Some(&tail(4)));
                assert_eq!(hold.head.peers.tail, Some(tail(4)));
            }
            // A released record that keeps a tail: copied too.
            mem.overwrite(
                "owners/x",
                Some(&record(None, 9, None, Some(tail(9))).encode()),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(read(&mem).tail(), Some(&tail(9)));
            assert_eq!(hold.head.peers.tail, Some(tail(9)));
        }

        fn named(a: &Owners<&Mem, At<'_>>, naming: Naming) -> Result<Hold, AcquireError> {
            run(a.acquire_naming("owners/x", || true, async || Ok(1), |_, _| Ok(None), naming))
        }

        /// The gate as last read stands for [`WITNESS_FORMAT_TTL_MS`]: past
        /// it, a release that must keep a pointer stays pending and an
        /// acquisition that must carry one is refused, until the gate is
        /// read again. An "open" never goes stale without bound.
        #[test]
        fn the_gate_read_open_goes_stale() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            assert!(a.witness_format());
            mem.overwrite(
                "owners/x",
                Some(&record(None, 9, None, Some(tail(9))).encode()),
            );
            t.set(1_000 + WITNESS_FORMAT_TTL_MS - 1);
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            t.set(1_000 + WITNESS_FORMAT_TTL_MS);
            assert!(!a.witness_format(), "stale");
            let before = bytes(&mem);
            assert_eq!(run(a.release(&hold)), Released::Pending);
            assert_eq!(bytes(&mem), before, "nothing written on a stale read");
            a.set_witness_format(true);
            assert_eq!(run(a.release(&hold)), Released::Released);
            assert_eq!(read(&mem).tail(), Some(&tail(9)));
            t.set(t.get() + WITNESS_FORMAT_TTL_MS);
            assert!(matches!(
                run(a.acquire("owners/x", || true, async || Ok(1))),
                Err(AcquireError::WitnessFormat)
            ));
        }

        /// A hold acquired naming a witness starts drained: ended before
        /// anything is acknowledged there (its restore failed), its release
        /// names neither field.
        #[test]
        fn a_hold_naming_a_witness_starts_drained() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let hold = named(
                &a,
                Naming {
                    witness: Some(witness()),
                    drained_own: None,
                },
            )
            .unwrap();
            assert!(hold.head.peers.drained);
            assert_eq!(run(a.release(&hold)), Released::Released);
            assert!(!read(&mem).carries());
        }

        /// Section 3.2 and rule 4: an acquisition whose new record carries
        /// no tail names the witness chosen for it, in version 3, while
        /// the gate is open; beside a tail, with the gate closed or for
        /// this very node, it names none.
        #[test]
        fn an_acquisition_names_its_witness_only_beside_no_tail() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let naming = Naming {
                witness: Some(witness()),
                drained_own: None,
            };
            // An actor's first record.
            let hold = named(&a, naming).unwrap();
            assert_eq!(hold.head.peers.witness, Some(witness()));
            assert_eq!(read(&mem).witness(), Some(&witness()));
            assert!(bytes(&mem).starts_with(OWNER_HEADER_V3.as_bytes()));
            // Released drained: neither field, and the next names it again.
            let mut ended = hold;
            ended.head.peers.drained = true;
            assert_eq!(run(a.release(&ended)), Released::Released);
            assert!(!read(&mem).carries());
            let hold = named(&a, naming).unwrap();
            assert_eq!(read(&mem).witness(), Some(&witness()));
            // A freed held record with no pointer names one too.
            drop(hold);
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("b", "old")), 9, None, None).encode()),
            );
            assert_eq!(
                named(&a, naming).unwrap().head.peers.witness,
                Some(witness())
            );
            // Beside a tail: none (rule 4).
            mem.overwrite(
                "owners/x",
                Some(&record(None, 12, None, Some(tail(11))).encode()),
            );
            let hold = named(&a, naming).unwrap();
            assert_eq!(hold.head.peers.witness, None);
            assert_eq!(hold.head.peers.tail, Some(tail(11)));
            assert_eq!(read(&mem).witness(), None);
            // The gate closed: a strict tenure, in version 2.
            mem.overwrite("owners/x", Some(&record(None, 20, None, None).encode()));
            a.set_witness_format(false);
            let hold = named(&a, naming).unwrap();
            assert_eq!(hold.head.peers.witness, None);
            assert!(bytes(&mem).starts_with(OWNER_HEADER_V2.as_bytes()));
            a.set_witness_format(true);
            // This node as its own witness: none.
            mem.overwrite("owners/x", Some(&record(None, 30, None, None).encode()));
            let own = Naming {
                witness: Some(Witness {
                    node: crate::recorded_head::NodeName::new("a").unwrap(),
                    store: STORE,
                }),
                drained_own: None,
            };
            assert_eq!(named(&a, own).unwrap().head.peers.witness, None);
            // An idle expiry names none.
            mem.overwrite("owners/x", Some(&record(None, 40, None, None).encode()));
            let v = run((&mem).get("owners/x")).unwrap().unwrap().1;
            let hold = run(a.acquire_unchanged("owners/x", |x| x == &v, || true)).unwrap();
            assert_eq!(hold.head.peers.witness, None);
        }

        /// A parked hold of this process that ended drained: a record that
        /// still names this very process at exactly its generation gives no
        /// tail, and the wake names a witness again. Any other record
        /// follows rule 1.
        #[test]
        fn a_drained_parked_hold_wakes_with_a_witness() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let wake = |g| Naming {
                witness: Some(witness()),
                drained_own: Some(g),
            };
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("a", "i1")), 6, Some(witness()), None).encode()),
            );
            let hold = named(&a, wake(6)).unwrap();
            assert_eq!(hold.head.peers.tail, None);
            assert_eq!(hold.head.peers.witness, Some(witness()));
            assert_eq!(read(&mem).generation, 7);
            // Another generation, another instance, or a tail there: rule 1.
            for (holder, g, w, tl, at) in [
                (("a", "i1"), 8, Some(witness()), None, 7),
                (("b", "old"), 8, Some(witness()), None, 8),
                (("a", "i1"), 8, None, Some(tail(5)), 8),
            ] {
                mem.overwrite("owners/x", Some(&record(Some(holder), g, w, tl).encode()));
                let hold = named(&a, wake(at)).unwrap();
                assert!(hold.head.peers.tail.is_some(), "{holder:?} {g} {at}");
                assert_eq!(hold.head.peers.witness, None);
            }
        }

        /// Rule 5's last sentence: this very process acquiring a record
        /// that names it and a witness follows rule 1.
        #[test]
        fn the_same_process_acquiring_again_follows_rule_1() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("a", "i1")), 4, Some(witness()), None).encode()),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(hold.previous, None);
            assert_eq!(read(&mem).tail(), Some(&tail(4)));
        }

        /// Rule 7: a record that must carry a pointer is written in
        /// version 3 or not at all.
        #[test]
        fn a_pointer_is_never_dropped_by_a_closed_gate() {
            for held in [false, true] {
                let mem = Mem::default();
                let t = Cell::new(1_000);
                let a = setup(&mem, &t);
                let r = if held {
                    record(Some(("b", "old")), 4, Some(witness()), None)
                } else {
                    record(None, 4, None, Some(tail(3)))
                };
                mem.overwrite("owners/x", Some(&r.encode()));
                a.set_witness_format(false);
                assert_eq!(
                    run(a.acquire("owners/x", || true, async || Ok(1))),
                    Err(AcquireError::WitnessFormat)
                );
                a.set_recorded_head(false);
                assert_eq!(
                    run(a.acquire("owners/x", || true, async || Ok(1))),
                    Err(AcquireError::FormatMismatch)
                );
                assert_eq!(bytes(&mem), r.encode(), "nothing written");
            }
        }

        /// An idle expiry never takes a record that points at a witness.
        #[test]
        fn an_expiry_never_takes_a_record_with_a_pointer() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let r = record(None, 4, None, Some(tail(4)));
            mem.overwrite("owners/x", Some(&r.encode()));
            let (_, version) = run((&mem).get("owners/x")).unwrap().unwrap();
            assert_eq!(
                run(a.acquire_unchanged("owners/x", |v| v == &version, || true)),
                Err(AcquireError::Changed)
            );
            assert_eq!(bytes(&mem), r.encode());
        }

        /// Rules 3 and 5 on release.
        #[test]
        fn a_release_keeps_a_pointer_until_the_hold_says_otherwise() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            // A tail, unresolved: kept.
            mem.overwrite(
                "owners/x",
                Some(&record(None, 4, None, Some(tail(3))).encode()),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            assert_eq!(run(a.release(&hold)), Released::Released);
            assert_eq!(read(&mem).tail(), Some(&tail(3)));
            assert_eq!(read(&mem).holder, None);
            // Resolved: dropped, and the record is version 2 again.
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            let cell = Mutex::new(Some(hold));
            hold_cell::resolved(&cell, || true).unwrap();
            let hold = hold_cell::end(&cell).unwrap();
            assert_eq!(run(a.release(&hold)), Released::Released);
            assert!(bytes(&mem).starts_with(b"wasmkeep-owner 2\n"));
            assert!(!read(&mem).carries());
            // Resolution refused on an invalid lease: kept.
            mem.overwrite(
                "owners/x",
                Some(&record(None, 9, None, Some(tail(8))).encode()),
            );
            let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
            let cell = Mutex::new(Some(hold));
            assert_eq!(hold_cell::resolved(&cell, || false), Err(hold_cell::Late));
            let hold = hold_cell::end(&cell).unwrap();
            assert_eq!(run(a.release(&hold)), Released::Released);
            assert_eq!(read(&mem).tail(), Some(&tail(8)));

            // A tenure with a witness (named here by hand: nothing picks
            // one yet), its backlog
            // not drained: the release turns it into a tail at its own
            // generation; drained, neither field.
            for drained in [false, true] {
                let mem = Mem::default();
                let t = Cell::new(1_000);
                let a = setup(&mem, &t);
                mem.overwrite(
                    "owners/x",
                    Some(&record(Some(("a", "i1")), 6, Some(witness()), None).encode()),
                );
                let (_, version) = run((&mem).get("owners/x")).unwrap().unwrap();
                let hold = Hold {
                    key: "owners/x".into(),
                    generation: 6,
                    version,
                    previous: None,
                    head: HoldHead {
                        recorded: true,
                        peers: Peers {
                            witness: Some(witness()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                };
                let cell = Mutex::new(Some(hold));
                if drained {
                    hold_cell::drained(&cell).unwrap();
                }
                let hold = hold_cell::end(&cell).unwrap();
                // The gate closed meanwhile: not written in version 2.
                if !drained {
                    a.set_witness_format(false);
                    assert_eq!(run(a.release(&hold)), Released::Pending);
                    assert_eq!(read(&mem).holder.map(|h| h.0).as_deref(), Some("a"));
                    a.set_witness_format(true);
                }
                assert_eq!(run(a.release(&hold)), Released::Released);
                let after = read(&mem);
                assert_eq!(after.holder, None);
                assert_eq!(after.witness(), None);
                assert_eq!(after.tail().copied(), (!drained).then(|| tail(6)));
            }
        }

        /// A hold that would keep both a tail and a witness (which rule 4
        /// forbids) writes nothing.
        #[test]
        fn a_release_that_would_need_a_list_is_never_written() {
            let peers = Peers {
                witness: Some(witness()),
                tail: Some(tail(3)),
                ..Default::default()
            };
            assert_eq!(peers.released_tail(5), Err(hold_cell::BothKept));
            let resolved = Peers {
                tail_resolved: true,
                ..peers
            };
            assert_eq!(resolved.released_tail(5), Ok(Some(tail(5))));
            let drained = Peers {
                drained: true,
                ..peers
            };
            assert_eq!(drained.released_tail(5), Ok(Some(tail(3))));
            assert_eq!(Peers::default().released_tail(5), Ok(None));
        }

        /// The resolver of an unresolved acquire whose write landed keeps
        /// the tail its bytes carried.
        #[test]
        fn a_resolution_keeps_the_tail_of_the_landed_attempt() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("a", "i1")), 5, None, Some(tail(4))).encode()),
            );
            assert_eq!(
                run(a.resolve("owners/x", 5, None, false)),
                Released::Released
            );
            let after = read(&mem);
            assert_eq!(after.holder, None);
            assert_eq!(after.tail(), Some(&tail(4)));
            // Its witness is kept as a tail at its generation: a hold at
            // that generation may have acknowledged on it.
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("a", "i1")), 7, Some(witness()), None).encode()),
            );
            assert_eq!(
                run(a.resolve("owners/x", 7, None, false)),
                Released::Released
            );
            assert_eq!(read(&mem).tail(), Some(&tail(7)));
            assert_eq!(read(&mem).witness(), None);
            // The gate closed: nothing written.
            mem.overwrite(
                "owners/x",
                Some(&record(Some(("a", "i1")), 9, None, Some(tail(4))).encode()),
            );
            a.set_witness_format(false);
            assert_eq!(
                run(a.resolve("owners/x", 9, None, false)),
                Released::Pending
            );
            assert_eq!(read(&mem).generation, 9);
            assert!(read(&mem).holder.is_some());
        }

        /// Opening the gate changes no byte where no pointer is involved:
        /// version 1 and version 2 records are written exactly as before.
        #[test]
        fn records_without_a_pointer_keep_their_bytes() {
            for (head, witness_format) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let mem = Mem::default();
                let t = Cell::new(1_000);
                let a = setup(&mem, &t);
                a.set_recorded_head(head);
                a.set_witness_format(witness_format);
                let hold = run(a.acquire("owners/x", || true, async || Ok(3))).unwrap();
                let acquired: &[u8] = if head {
                    b"wasmkeep-owner 2\na i1\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
                } else {
                    b"wasmkeep-owner 1\na i1\n3\n"
                };
                assert_eq!(bytes(&mem), acquired);
                assert_eq!(run(a.release(&hold)), Released::Released);
                let released: &[u8] = if head {
                    b"wasmkeep-owner 2\n- -\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
                } else {
                    b"wasmkeep-owner 1\n- -\n3\n"
                };
                assert_eq!(bytes(&mem), released);
                // And over a version 1 or 2 record named by a stopped node.
                mem.overwrite(
                    "owners/x",
                    Some(if head {
                        b"wasmkeep-owner 2\nb old\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
                    } else {
                        b"wasmkeep-owner 1\nb old\n3\n"
                    }),
                );
                let hold = run(a.acquire("owners/x", || true, async || Ok(1))).unwrap();
                let taken: &[u8] = if head {
                    b"wasmkeep-owner 2\na i1\n4\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
                } else {
                    b"wasmkeep-owner 1\na i1\n4\n"
                };
                assert_eq!(bytes(&mem), taken);
                assert_eq!(
                    hold.head.peers,
                    Peers {
                        named: hold_cell::Named::acquired(None, None, head),
                        ..Peers::default()
                    }
                );
            }
        }

        #[test]
        fn the_acquired_tail_follows_rule_1() {
            assert_eq!(acquired_tail(None), None);
            let held_witness = record(Some(("b", "i")), 4, Some(witness()), None);
            assert_eq!(acquired_tail(Some(&held_witness)), Some(tail(4)));
            let held_tail = record(Some(("b", "i")), 4, None, Some(tail(2)));
            assert_eq!(acquired_tail(Some(&held_tail)), Some(tail(2)));
            let released_tail = record(None, 4, None, Some(tail(4)));
            assert_eq!(acquired_tail(Some(&released_tail)), Some(tail(4)));
            let plain = record(Some(("b", "i")), 4, None, None);
            assert_eq!(acquired_tail(Some(&plain)), None);
        }

        fn other() -> Witness {
            Witness {
                node: crate::recorded_head::NodeName::new("v").unwrap(),
                store: StoreId([9; 16]),
            }
        }

        /// A verified hold of `a` naming [`witness`], in its cell.
        fn held(a: &Owners<&Mem, At<'_>>) -> Mutex<Option<Hold>> {
            let hold = named(
                a,
                Naming {
                    witness: Some(witness()),
                    drained_own: None,
                },
            )
            .unwrap();
            let cell = Mutex::new(Some(hold));
            hold_cell::verify(&cell, || true, Position::Empty).unwrap();
            cell
        }

        fn version(mem: &Mem) -> Version {
            run(mem.get("owners/x")).unwrap().unwrap().1
        }

        /// The holder's second write is one conditional write on the
        /// hold's own version, at its generation: a reader of the record
        /// of before fails its condition once it landed, and it fails its
        /// own once another holder's write landed.
        #[test]
        fn a_rewrite_is_conditional_on_the_holds_version() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let cell = held(&a);
            let (before, generation) = (version(&mem), read(&mem).generation);
            a.rewriting(&cell, || true, Some(other())).unwrap();
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            let after = read(&mem);
            assert_eq!(after.generation, generation);
            assert_eq!(after.witness(), Some(&other()));
            assert_eq!(after.tail(), None);
            {
                let guard = cell.lock().unwrap();
                let hold = guard.as_ref().unwrap();
                assert_eq!(hold.version, version(&mem));
                assert_eq!(hold.head.peers.witness, Some(other()));
                assert!(hold.head.peers.drained && hold.head.peers.rewrite.is_none());
            }
            // A takeover decided on the record of before: its write fails.
            let taken = record(
                Some(("b", "i2")),
                generation + 1,
                None,
                Some(tail(generation)),
            );
            assert_eq!(
                run((&mem).replace("owners/x", taken.encode(), &before)),
                Err(BucketError::Conflict)
            );
            // Another holder's record landed first: the rewrite fails its
            // condition, and the hold is over.
            a.rewriting(&cell, || true, None).unwrap();
            mem.overwrite("owners/x", Some(&taken.encode()));
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Superseded);
            assert_eq!(read(&mem), taken);
        }

        /// A tenure names each store at most once and "no witness" at
        /// most once, the record it acquired with included: no record of
        /// one tenure is written twice.
        #[test]
        fn a_tenure_never_writes_a_record_twice() {
            use crate::hold_cell::NoRewrite;
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let cell = held(&a);
            assert_eq!(
                a.rewriting(&cell, || true, Some(witness())),
                Err(NoRewrite::Same)
            );
            a.rewriting(&cell, || true, Some(other())).unwrap();
            // One attempt at a time.
            assert_eq!(
                a.rewriting(&cell, || true, None),
                Err(NoRewrite::Unresolved)
            );
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            // Back to the store it acquired with: never.
            assert_eq!(
                a.rewriting(&cell, || true, Some(witness())),
                Err(NoRewrite::Spent)
            );
            a.rewriting(&cell, || true, None).unwrap();
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            assert!(!read(&mem).carries());
            for again in [Some(witness()), Some(other())] {
                assert_eq!(a.rewriting(&cell, || true, again), Err(NoRewrite::Spent));
            }
            assert_eq!(a.rewriting(&cell, || true, None), Err(NoRewrite::Same));
            // An attempt nothing was sent for is forgotten, pointer and all:
            // the store it would have named may be named later.
            let third = Witness {
                node: crate::recorded_head::NodeName::new("u").unwrap(),
                store: StoreId([5; 16]),
            };
            a.rewriting(&cell, || true, Some(third)).unwrap();
            assert!(hold_cell::rewrite_dropped(&cell));
            a.rewriting(&cell, || true, Some(third)).unwrap();
            // Once sent, it is not: the record may be it.
            assert_eq!(run(a.rewrite(&cell, || false)), Rewritten::NotSent);
            assert!(hold_cell::rewrite_dropped(&cell));
            a.rewriting(&cell, || true, Some(third)).unwrap();
            hold_cell::rewrite_sending(&cell, || true).unwrap();
            assert!(!hold_cell::rewrite_dropped(&cell));
            // A node never names itself, and names nothing with the gate
            // closed.
            let cell = held_again(&a, &mem);
            let own = Witness {
                node: crate::recorded_head::NodeName::new("a").unwrap(),
                store: StoreId([4; 16]),
            };
            assert_eq!(a.rewriting(&cell, || true, Some(own)), Err(NoRewrite::Gate));
            a.set_witness_format(false);
            assert_eq!(
                a.rewriting(&cell, || true, Some(other())),
                Err(NoRewrite::Gate)
            );
            a.rewriting(&cell, || true, None).unwrap();
        }

        /// The record freed (as if its holder's process was replaced) and
        /// acquired again by `a`, naming [`witness`].
        fn held_again(a: &Owners<&Mem, At<'_>>, mem: &Mem) -> Mutex<Option<Hold>> {
            let generation = read(mem).generation;
            mem.overwrite(
                "owners/x",
                Some(&record(None, generation, None, None).encode()),
            );
            held(a)
        }

        /// The rewritten record carries the tenure's acknowledged head, as
        /// a lower bound set at the tenure's generation: the store it
        /// leaves was the only other one to know how far the tenure got.
        #[test]
        fn a_rewrite_records_the_acknowledged_head() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let cell = held(&a);
            let generation = read(&mem).generation;
            let head = Position::Known {
                generation,
                txid: 5,
                checksum: 35,
            };
            hold_cell::acknowledge(&cell, || true, Some(head)).unwrap();
            let attempt = a.rewriting(&cell, || true, Some(other())).unwrap();
            assert_eq!(attempt.head, head);
            // Acknowledged at the bucket since: the attempt is unchanged,
            // and so are the bytes sent.
            let later = Position::Known {
                generation,
                txid: 6,
                checksum: 42,
            };
            hold_cell::acknowledge(&cell, || true, Some(later)).unwrap();
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            let recorded = read(&mem).recorded.unwrap();
            assert_eq!(recorded.head, head);
            assert_eq!(recorded.set_at, generation);
            assert_eq!(
                recorded.completeness,
                crate::recorded_head::Completeness::LowerBound
            );
            // A takeover inherits it.
            let record = read(&mem);
            assert_eq!(
                Requirement::of_record(&record),
                Some(Requirement {
                    head,
                    set_at: generation,
                    completeness: crate::recorded_head::Completeness::LowerBound,
                })
            );
            // An unverified hold has no head to record.
            let cell = Mutex::new(hold_cell::end(&cell).map(|mut hold| {
                hold.head.acknowledged = None;
                hold
            }));
            assert_eq!(
                a.rewriting(&cell, || true, None),
                Err(crate::hold_cell::NoRewrite::NotReady)
            );
        }

        /// A rewrite that landed with its hold not knowing: the hold's
        /// release meets a conflict on the version it has, finds exactly
        /// the bytes it was writing, and is sent again on their version.
        #[test]
        fn a_release_adopts_a_rewrite_whose_answer_was_lost() {
            let mem = Mem::default();
            let t = Cell::new(1_000);
            let a = setup(&mem, &t);
            let cell = held(&a);
            let generation = read(&mem).generation;
            a.rewriting(&cell, || true, Some(other())).unwrap();
            // The hold as it leaves its cell while the write is in flight.
            let ended = hold_cell::rewrite_sending(&cell, || true).unwrap();
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            assert_ne!(ended.version, version(&mem));
            assert_eq!(run(a.release(&ended)), Released::Released);
            let released = read(&mem);
            assert_eq!(
                (released.holder.clone(), released.generation),
                (None, generation)
            );
            assert!(!released.carries());
            // Released first, the write then finds another record: it
            // never lands, and the release needs no second try.
            let cell = held(&a);
            a.rewriting(&cell, || true, Some(other())).unwrap();
            let ended = hold_cell::rewrite_sending(&cell, || true).unwrap();
            assert_eq!(run(a.release(&ended)), Released::Released);
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Superseded);
            // A read back that finds the attempt confirms it: the answer of
            // the write itself was lost.
            let cell = held(&a);
            a.rewriting(&cell, || true, Some(other())).unwrap();
            mem.lose_next_reply.set(true);
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
            assert_eq!(read(&mem).witness(), Some(&other()));
            // One whose record is still its hold's of before is not
            // resolved, and is sent again as it was.
            let cell = held_again(&a, &mem);
            a.rewriting(&cell, || true, Some(other())).unwrap();
            mem.refuse_next_write.set(true);
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Unresolved);
            assert_eq!(run(a.rewrite(&cell, || true)), Rewritten::Written);
        }
    }
}
