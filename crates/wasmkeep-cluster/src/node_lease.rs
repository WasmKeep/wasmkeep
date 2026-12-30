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
use crate::lease::{Bucket, BucketError, Clock, LeaseConfig, Now, Until, Version};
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

/// The line of a payload ([`tail`]) that holds the heartbeat's words, which every
/// reader skips when it does not know them: line 12 of the object.
const WORDS_LINE: usize = 8;
/// The word a node adds there when it writes `released` and its stop was complete: no
/// write of that process may still reach the bucket (ADR 0020, amendment of
/// 2026-12-24), but for a DELETE of a clean-up of an actor's history. Such a one may still
/// be under way: it takes only keys below a snapshot, which no later owner writes or
/// reads, this node's next process included (ADR 0054, the table of 2026-12-24). It names the instance, so that a body that carries the payload on (a
/// fence) does not say it of another.
const COMPLETE: &str = "complete=";

/// `payload` for the `released` body of `instance`, whose stop was complete.
pub fn stopped_complete(payload: &[u8], instance: &str) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(payload) else {
        return payload.to_vec();
    };
    let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
    let Some(words) = lines.get_mut(WORDS_LINE) else {
        return payload.to_vec();
    };
    if !words.is_empty() {
        words.push(' ');
    }
    words.push_str(COMPLETE);
    words.push_str(instance);
    (lines.join("\n") + "\n").into_bytes()
}

/// Whether `body` is a `released` lease that says its own instance's stop was complete:
/// then nothing that process sent can still land that its successor would have to wait for
/// (a clean-up's DELETE may, and does no harm: see the word itself). False
/// for any other state, and for a release that does not say so (one cut short, or by a
/// version before 0.19).
pub fn is_stopped_complete(body: &[u8]) -> bool {
    let Some(lease) = NodeLeaseObject::decode(body) else {
        return false;
    };
    let words = std::str::from_utf8(tail(body))
        .ok()
        .and_then(|text| text.lines().nth(WORDS_LINE));
    lease.state == NodeState::Released
        && lease.instance.is_some_and(|instance| {
            words
                .into_iter()
                .flat_map(str::split_whitespace)
                .any(|w| w.strip_prefix(COMPLETE) == Some(instance.as_str()))
        })
}

/// From when on a process may write its first lease over `body` without the rest of the
/// start check's wait, by its own clock: if `body` says that the stop of the one before it
/// was complete, once twice the skew has passed since that one's last write. Readers order
/// two instances by date ([`older_than`]), and the id may have moved to a machine whose
/// clock is behind.
pub fn follows_at_once_from_ms(body: &[u8], config: &LeaseConfig) -> Option<u64> {
    is_stopped_complete(body).then(|| {
        let at = NodeLeaseObject::decode(body).map_or(u64::MAX, |o| o.written_at_ms);
        at.saturating_add(fence_window_ms(config))
    })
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
/// lease.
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
/// caller gives up, when each read precedes the newest state this process
/// has already read ([`NewestReads`]).
pub const BEHIND_READS: usize = 3;

/// What [`NewestReads`] reports, for the server's counters and logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadEvent {
    /// A read made to judge a record precedes the newest state held: it
    /// is read again, including a live body read across a known fence.
    Behind {
        /// The node.
        node: String,
        /// The newest body's date.
        held_ms: u64,
        /// The date of the body read.
        read_ms: u64,
        /// Why the read precedes the held state.
        reason: BehindReason,
    },
    /// Every read was behind and at least one was older or superseded.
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

/// Why a lease read is behind the newest state known to this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BehindReason {
    /// An older body, or one belonging to a superseded or displaced instance.
    OlderOrSuperseded,
    /// A live body of the same instance and date as a fence already read.
    /// Parallel reads crossing that fence can return these two bodies.
    FenceCrossing,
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
/// here is read again, never trusted. A live body can arrive after a
/// parallel read of the same instance's fence with the same date. This
/// affects reporting only: it does not establish a stale bucket read.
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
        self.behind_reason(node, body, now_ms, wall_ms, config)
            .is_some()
    }

    /// The reason is only for reporting. Either reason requires the same retry.
    fn behind_reason(
        &self,
        node: &str,
        body: &NodeLeaseObject,
        now_ms: u64,
        wall_ms: Option<u64>,
        config: &LeaseConfig,
    ) -> Option<BehindReason> {
        if self.fault == ReadFault::Off {
            return None;
        }
        let unpin_ms = config.ttl_ms().saturating_add(config.grace_ms());
        let window_ms = self.window_ms(config);
        let mut newest = self.lock();
        let Some(held) = newest.get_mut(node) else {
            newest.insert(node.to_owned(), Newest::new(body));
            return None;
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
                reason: BehindReason::OlderOrSuperseded,
            });
            return Some(BehindReason::OlderOrSuperseded);
        }
        let strict = self.strict();
        if !refused_against(body, &held.body, window_ms, strict && held.unpinned) {
            held.gone_since_ms = None;
            if older_than(&held.body, body, window_ms) {
                held.replace(body, false, current(body, wall_ms, config));
            }
            held.confirm();
            return None;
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
        let reason = if body.state == NodeState::Live
            && held.body.state == NodeState::Fenced
            && body.instance.is_some()
            && body.instance == held.body.instance
            && read_ms == held_ms
        {
            BehindReason::FenceCrossing
        } else {
            BehindReason::OlderOrSuperseded
        };
        drop(newest);
        if let Some(event) = unpinned {
            self.report(event);
        }
        if !still_behind {
            return None;
        }
        self.behind
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.report(ReadEvent::Behind {
            node: node.to_owned(),
            held_ms,
            read_ms,
            reason,
        });
        Some(reason)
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

    /// Reports a judgement exhausted by more than fence crossings alone.
    fn exhausted(&self, node: &str) {
        self.report(ReadEvent::Exhausted {
            node: node.to_owned(),
        });
    }

    /// The newest body held for node `node`.
    pub fn newest(&self, node: &str) -> Option<NodeLeaseObject> {
        self.lock().get(node).map(|n| n.body.clone())
    }

    /// All reads refused since the start, including fence crossings.
    /// Used by simulations to count retries regardless of cause.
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
    /// The write's condition failed, and the re-read shows this process
    /// live, but not at a newer date than held: no progress. The lease
    /// stays valid as long as before; keep writing.
    NotNewer(NotNewer),
}

/// What a re-read showed after a failed condition, when it was this
/// process's own lease and not newer than the one held. One read cannot
/// tell why; the next write settles it: it lands, or its condition fails
/// again and the re-read shows this process's landed write, or a fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotNewer {
    /// The very version the write named: the bucket refused the write
    /// without cause, or this read is behind.
    Unchanged,
    /// Another version, dated no later than the one held: the read is
    /// behind, or this node's clock went back.
    Older {
        /// The date read (ms).
        found_ms: u64,
        /// The date held (ms).
        held_ms: u64,
    },
}

impl std::fmt::Display for NodeLeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lost(cause) => write!(f, "replaced by another writer ({cause:?})"),
            Self::Unavailable(e) => f.write_str(e),
            Self::NotNewer(NotNewer::Unchanged) => f.write_str(
                "the bucket refused the write, and a read shows the version the write named",
            ),
            Self::NotNewer(NotNewer::Older { found_ms, held_ms }) => write!(
                f,
                "the bucket refused the write, and a read shows this process's lease dated \
                 {found_ms}, not after the one held, dated {held_ms}: the read is behind, or \
                 this node's clock went back"
            ),
        }
    }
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
    /// When that write was sent, by the steady clock.
    last_steady_ms: u64,
    /// The writes sent since that have no answer yet, or none that said they landed: their
    /// `written_at`, and the steady clock then. One of them may be adopted.
    sent: Vec<Now>,
    /// See [`NodeLease::adopted`].
    adopted: bool,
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
            last_steady_ms: 0,
            sent: Vec::new(),
            adopted: false,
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

    /// The same by both clocks, the steady one counted from the send of the write.
    pub fn valid_until(&self) -> Option<Until> {
        let ttl = self.config.ttl_ms().saturating_sub(self.config.safety_ms());
        let sent = self.last.as_ref().map(|(_, at)| Now {
            wall_ms: *at,
            steady_ms: self.last_steady_ms,
        });
        sent.map(|sent| sent.plus(ttl))
    }

    /// Takes `version` as the object's, by the write dated `at_ms`.
    fn hold(&mut self, version: Version, at_ms: u64) {
        // One that is not among those sent is not known: it lasts no longer than the one
        // before it, by the steady clock.
        let sent = self.sent.iter().find(|sent| sent.wall_ms == at_ms);
        if let Some(sent) = sent {
            self.last_steady_ms = sent.steady_ms;
        }
        self.sent.retain(|sent| sent.wall_ms > at_ms);
        self.last = Some((version, at_ms));
    }

    /// The clocks as a write is sent, its date the wall clock's.
    fn sends(&mut self) -> u64 {
        // The steady one first: standing still in between makes the lease shorter.
        let steady_ms = self.clock.steady_ms();
        let wall_ms = self.clock.now_ms();
        // A clock set back can give a second write the date of an earlier one. Which of the
        // two landed cannot be told then, so the date counts from the first.
        if self.sent.iter().any(|sent| sent.wall_ms == wall_ms) {
            return wall_ms;
        }
        // A long outage: one that is older than these is not known if it is adopted.
        if self.sent.len() >= 64 {
            self.sent.remove(0);
        }
        self.sent.push(Now { wall_ms, steady_ms });
        wall_ms
    }

    /// The `written_at` of the last acknowledged (or adopted) `live` write,
    /// which its validity counts from; `None` before the first.
    pub fn written_at_ms(&self) -> Option<u64> {
        self.last.as_ref().map(|(_, at)| *at)
    }

    /// Whether the last write that returned `Ok` was refused, and the
    /// object found to be a write of this process that had landed without
    /// its answer: the validity counts from that write's own date.
    pub fn adopted(&self) -> bool {
        self.adopted
    }

    /// Whether it may act as owner now.
    pub fn is_valid(&self) -> bool {
        self.valid_until()
            .is_some_and(|until| until.is_ahead(self.clock.now()))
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
        let sent = self.sends();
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
        let sent = self.sends();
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
        self.adopted = false;
        match written {
            Ok(version) => {
                self.hold(version, sent);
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
                            let found = if version == *held {
                                NotNewer::Unchanged
                            } else {
                                NotNewer::Older {
                                    found_ms: o.written_at_ms,
                                    held_ms: at,
                                }
                            };
                            self.last = Some((version, at));
                            return Err(NodeLeaseError::NotNewer(found));
                        }
                        self.adopted = true;
                        self.hold(version, o.written_at_ms);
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
                        Err(NodeLeaseError::NotNewer(_))
                            if self.last.as_ref().is_some_and(|(v, _)| *v != version) => {}
                        Err(e) => return Err(e),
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
    /// The node wrote since it was watched, or is not stale yet: alive. Also
    /// when the object changed under the fence's write into anything but an
    /// end of the lease that was watched.
    Alive,
    /// The object is already not live (fenced or released), or absent; or the
    /// lease that was watched ended, or went, under the fence's write.
    NotLive,
    /// No answer.
    Unavailable,
}

/// Fences the node at `key` if its object, read once here, still shows the
/// watched `instance` and `written_at` and is stale on this node's clock.
/// The caller holds a valid node lease and has watched that object
/// unchanged for a lease period plus one attempt timeout. The decision and
/// the condition come from the same read.
///
/// A write whose condition fails says only that the object changed. Nodes
/// that watch one dead node fence it in the same moment, and one write
/// lands; the bucket's client may also send a write again whose first try
/// landed. So the object is read once more: an end of the very lease that
/// was watched, or no object, is [`Fence::NotLive`], and anything else is
/// [`Fence::Alive`]. The caller bounds both reads and the write together by
/// one attempt.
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
        Err(BucketError::Conflict) => match bucket.get(key).await {
            Ok(None) => Fence::NotLive,
            Ok(Some((now, _))) => match NodeLeaseObject::decode(&now) {
                Some(end)
                    if end.state != NodeState::Live
                        && end.instance.as_deref() == Some(watched_instance)
                        && end.written_at_ms == watched_written_at_ms =>
                {
                    Fence::NotLive
                }
                _ => Fence::Alive,
            },
            Err(_) => Fence::Unavailable,
        },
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
///
/// A node stays watched, from when its lease was first seen, until a reading
/// shows another lease of it or none: whatever became of an attempt. One that
/// got no answer, or that the caller dropped, is so made again at the next
/// reading that shows the lease unchanged, and not a whole watch later. If the
/// node wrote, that reading shows it, and the watch begins again there.
#[derive(Debug, Clone)]
pub struct FenceWatch {
    /// By the steady clock, like every time here but a lease's own date.
    window_ms: u64,
    /// A lease's ttl plus grace: `fence` refuses an object younger than
    /// that, so the watch never reports one ready before.
    stale_ms: u64,
    /// Since when this node's lease has been valid without a lapse.
    valid_since_ms: Option<u64>,
    /// The lease's validity as last told.
    valid_until: Option<Until>,
    /// Per watched node: (instance, `written_at`, first seen at, whether
    /// [`Self::take_ripe`] gave it out since it was last seen).
    watching: std::collections::HashMap<String, (String, u64, u64, bool)>,
}

impl FenceWatch {
    /// A watch of `ttl / 3` (the lease period) plus `attempt_timeout_ms`.
    pub fn new(config: &LeaseConfig, attempt_timeout_ms: u64) -> Self {
        Self {
            window_ms: (config.ttl_ms() / 3).saturating_add(attempt_timeout_ms),
            stale_ms: config.ttl_ms().saturating_add(config.grace_ms()),
            valid_since_ms: None,
            valid_until: None,
            watching: std::collections::HashMap::new(),
        }
    }

    /// This node's own lease `now`: its [`NodeLease::valid_until`],
    /// on the same clocks; call it on every tick. A lapse restarts the wait,
    /// including one that began and ended between two calls: a validity
    /// seen only once the previous one had run out counts as regained now
    /// (the acknowledgement may have come a little earlier; counting from
    /// now only waits longer).
    pub fn own_lease(&mut self, valid_until: Option<Until>, now: Now) {
        let ahead = |until: Option<Until>| until.is_some_and(|until| until.is_ahead(now));
        if !ahead(valid_until) {
            self.valid_since_ms = None;
        } else if !ahead(self.valid_until) || self.valid_since_ms.is_none() {
            self.valid_since_ms = Some(now.steady_ms);
            // The wait begins again for every node: so does its one look
            // between two readings.
            for seen in self.watching.values_mut() {
                seen.3 = false;
            }
        }
        self.valid_until = valid_until;
    }

    /// `node`'s object was seen `live`, naming `instance`, written at
    /// `written_at_ms`. `true` once it may be fenced now (watched for the
    /// window, and older than ttl plus grace on this clock): the caller then
    /// calls [`fence`] with these values. The node stays watched: each later
    /// reading that shows this same lease says `true` again, so an attempt
    /// without an answer is made again then, and [`Self::take_ripe`] has it
    /// once more.
    pub fn observe(&mut self, node: &str, instance: &str, written_at_ms: u64, now: Now) -> bool {
        let Some(valid_since) = self.valid_since_ms else {
            return false;
        };
        match self.watching.get(node) {
            Some((i, at, since, _)) if i == instance && *at == written_at_ms => {
                let ready = self.ripe_in(valid_since, written_at_ms, *since, now) == 0;
                if ready && let Some(seen) = self.watching.get_mut(node) {
                    seen.3 = false;
                }
                ready
            }
            _ => {
                self.watching.insert(
                    node.to_owned(),
                    (instance.to_owned(), written_at_ms, now.steady_ms, false),
                );
                false
            }
        }
    }

    /// How long from `now` until a node may be fenced whose object, written at
    /// `written_at_ms`, was first seen at `since_ms`. Also past its written_at plus ttl and
    /// grace, as `fence` checks: before that an attempt only starts the watch over. That
    /// date is of another node, so the wall clock's; the watch itself is a time of this
    /// one, and no clock set forward ends it.
    fn ripe_in(&self, valid_since_ms: u64, written_at_ms: u64, since_ms: u64, now: Now) -> u64 {
        let watched = since_ms.max(valid_since_ms).saturating_add(self.window_ms);
        let stale = written_at_ms
            .saturating_add(self.stale_ms)
            .saturating_add(1);
        let watched = watched.saturating_sub(now.steady_ms);
        watched.max(stale.saturating_sub(now.wall_ms))
    }

    /// Whether the time after which a node is ripe is over for `turn_ms`: how long yet.
    fn turn_in(&self, valid_since_ms: u64, seen: (u64, u64), turn_ms: u64, now: Now) -> u64 {
        let (written_at_ms, since_ms) = seen;
        let earlier = Now {
            wall_ms: now.wall_ms.saturating_sub(turn_ms),
            steady_ms: now.steady_ms.saturating_sub(turn_ms),
        };
        self.ripe_in(valid_since_ms, written_at_ms, since_ms, earlier)
    }

    /// How long until the first of the watched nodes may be fenced if none of them is seen again,
    /// each `after` its own delay: then [`Self::take_ripe`] has it. One that it gave out
    /// already waits for its next reading, and is not counted. Never later than
    /// what a node seen from now on needs at least, so that a caller who asks again then
    /// misses none. `None` while this node's own lease is not valid.
    pub fn next_ripe_in(&self, now: Now, after: impl Fn(&str) -> u64) -> Option<u64> {
        let valid_since = self.valid_since_ms?;
        let watching = self.watching.iter().filter(|(_, seen)| !seen.3);
        let ripe = watching
            .map(|(node, (_, at, since, _))| {
                self.turn_in(valid_since, (*at, *since), after(node), now)
            })
            .min();
        Some(ripe.unwrap_or(self.window_ms).min(self.window_ms))
    }

    /// The nodes that may be fenced `now`, each `after` its own delay, as they
    /// were last seen: (id, instance, `written_at`). Not one of them was read at this
    /// moment. [`fence`] reads it, and leaves one alone that wrote since; so this asks
    /// for no read of its own, and is no weaker than [`Self::observe`], after which the
    /// same read follows. Each is given out once: it stays watched, and only a reading
    /// that shows its lease unchanged ([`Self::observe`]) makes it due again, so an
    /// attempt without an answer is made again no faster than the readings come.
    pub fn take_ripe(
        &mut self,
        now: Now,
        after: impl Fn(&str) -> u64,
    ) -> Vec<(String, String, u64)> {
        let Some(valid_since) = self.valid_since_ms else {
            return Vec::new();
        };
        let ripe = |node: &str, at: u64, since: u64| {
            self.turn_in(valid_since, (at, since), after(node), now) == 0
        };
        let watching = self.watching.iter().filter(|(_, seen)| !seen.3);
        let due: Vec<_> = watching
            .filter(|(node, (_, at, since, _))| ripe(node, *at, *since))
            .map(|(node, (instance, at, ..))| (node.clone(), instance.clone(), *at))
            .collect();
        for (node, ..) in &due {
            if let Some(seen) = self.watching.get_mut(node) {
                seen.3 = true;
            }
        }
        due
    }

    /// How many nodes are watched.
    pub fn watched(&self) -> usize {
        self.watching.len()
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

/// How long `me` waits once `node` may be fenced, among `watched` nodes: another time for
/// each of the two, up to 50 ms for each node watched and a second at most. Every
/// survivor of a dead node asks for its lease at that moment, and a survivor of a whole
/// rack asks for each of its nodes: so they do not all ask at once, and the one that comes
/// first has fenced it by the time most others read it.
pub fn fence_turn_ms(me: &str, node: &str, watched: usize) -> u64 {
    use std::hash::{Hash as _, Hasher as _};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (me, node).hash(&mut hasher);
    let most = u64::try_from(watched)
        .unwrap_or(u64::MAX)
        .saturating_mul(50);
    hasher.finish() % most.clamp(1, 1_000)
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
    /// When that node wrote its lease last, if it was fenced: it died, and its actors
    /// were free a lease and its grace later.
    pub died_at_ms: Option<u64>,
    /// Its acknowledged head (ADR 0035, section 2), kept in the hold cell
    /// and frozen when the hold ends: what its release, park or pending
    /// release carries. Unverified at acquisition.
    pub head: crate::hold_cell::HoldHead,
}

impl Hold {
    /// Whether nothing that this hold may still see land can replace a history that its
    /// restore found to end at `end` ([`crate::ancestry::is_settled`]).
    pub fn is_settled(&self, end: crate::replication::SegmentId) -> bool {
        let inherited = self.head.inherited.as_ref();
        let had_record = !self.head.first_record || inherited.is_some();
        let stamp = inherited.and_then(crate::ancestry::Stamp::of);
        crate::ancestry::is_settled(end, self.generation, stamp, had_record)
    }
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
    /// The read of the record was stale: the write conflicted, and the
    /// record read back names this very process at the generation tried,
    /// where it already held the actor (or released it). That is the ended
    /// hold's record, whose release is still under way, not this attempt's
    /// write, though its bytes can be the same (#800). Nothing written, no
    /// hold: acquired again, from a new read.
    StaleRecord,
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
    /// An acquisition takes the record of a hold that ended here for its
    /// own write (#800).
    TakesEndedRecord,
    /// The resolver of an unanswered acquisition releases a record that a
    /// later hold of the same generation has yet to release.
    ResolverIgnoresHold,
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

/// A generation of this process's own ([`Owners::own`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Own {
    generation: u64,
    /// A hold was given there. `false`: only a resolver's release was sent,
    /// of an acquisition that no hold was given for.
    held: bool,
}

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
    /// Whether the gate of `wasmkeep-owner 3` was read open for the app (ADR
    /// 0046: a record that carries a witness or a tail may be written), and
    /// when (this process's steady clock, ms) the read that said so was
    /// asked. One value: the word is never read with another read's time.
    witness_format: std::sync::Mutex<(bool, u64)>,
    /// A simulation's deliberate fault.
    #[cfg(madsim)]
    fault: OwnersFault,
    /// The newest node lease bodies the process has read.
    reads: std::sync::Arc<NewestReads>,
    /// By key, the newest generation at which this value gave a hold, or
    /// sent a release: a record that names this process there is that
    /// hold's, never a later attempt's write ([`Self::read_back`]). An
    /// entry ends once the record is known to name this process there no
    /// more, so there is one per actor held, or whose release is pending.
    own: std::sync::Mutex<std::collections::HashMap<String, Own>>,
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
            witness_format: std::sync::Mutex::new((false, 0)),
            reads: std::sync::Arc::default(),
            own: std::sync::Mutex::default(),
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
        let mut saw_stale = false;
        for _ in 0..BEHIND_READS {
            let Ok(read) = self.bucket.get(&key).await else {
                return LeaseRead::Unknown;
            };
            let Some((body, _)) = read else {
                self.reads.gone_at(node, self.clock.now_ms(), &self.config);
                return LeaseRead::Read(None);
            };
            let obj = NodeLeaseObject::decode(&body);
            let reason = obj.as_ref().and_then(|o| {
                self.reads.behind_reason(
                    node,
                    o,
                    self.reads.monotonic_ms(),
                    Some(self.clock.now_ms()),
                    &self.config,
                )
            });
            let Some(reason) = reason else {
                return LeaseRead::Read(obj);
            };
            saw_stale |= reason == BehindReason::OlderOrSuperseded;
            last = obj;
        }
        if saw_stale {
            self.reads.exhausted(node);
        }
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

    /// Until when (this node's steady clock, ms) an unresolved acquire made now
    /// waits for a record that has not changed.
    pub fn unresolved_until_steady_ms(&self) -> u64 {
        self.clock
            .steady_ms()
            .saturating_add(self.unresolved_wait_ms)
    }

    /// This node's id.
    pub fn node(&self) -> &str {
        &self.node
    }

    /// This process's instance token.
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// This node's steady clock (ms).
    pub fn steady_ms(&self) -> u64 {
        self.clock.steady_ms()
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
    ///
    /// For a word known as of now. The answer to a read that took time
    /// goes through [`Self::witness_format_read`].
    pub fn set_witness_format(&self, open: bool) {
        self.witness_format_read(open, self.clock.steady_ms());
    }

    /// [`Self::set_witness_format`] for an answer to a read of the gate asked
    /// at `asked_ms` (this process's steady clock, read before the read was
    /// sent). Whether the answer was kept.
    ///
    /// The answer stands from its question: what it says was true no later
    /// than that, so the time of [`WITNESS_FORMAT_TTL_MS`] counts from
    /// there, not from the answer's arrival. And reads are not made one at
    /// a time: an answer to a question older than the one whose answer is
    /// kept is dropped, or an "open" from before a node withdrew its word
    /// would replace the "closed" read after it.
    pub fn witness_format_read(&self, open: bool, asked_ms: u64) -> bool {
        let mut kept = self
            .witness_format
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if asked_ms < kept.1 {
            return false;
        }
        *kept = (open, asked_ms);
        true
    }

    /// Whether a hold of this process may write its record a second time
    /// now (ADR 0046), to name a witness (`names_witness`) or none, or take
    /// its level back on the store its record names (as naming one): the
    /// recorded-head format, and, to name a witness or resume on one, the
    /// gate of `wasmkeep-owner 3` read open now. Whether a store
    /// is asked anything is decided at each action
    /// ([`crate::takeover::opens`]), never here.
    pub fn may_rewrite(&self, names_witness: bool) -> bool {
        self.recorded_head() && (!names_witness || self.witness_format())
    }

    /// Whether a record carrying a witness or a tail may be written: the
    /// gate was read open within [`WITNESS_FORMAT_TTL_MS`].
    pub fn witness_format(&self) -> bool {
        let (open, at) = *self
            .witness_format
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let fresh = self.clock.steady_ms().saturating_sub(at) < WITNESS_FORMAT_TTL_MS;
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
            let said = Requirement::stored(inherited, true, idle);
            RecordedHead {
                tail,
                witness,
                // Whoever held the record: only the next accepted loss replaces it.
                loss_accepted: before
                    .and_then(|b| b.recorded.as_ref())
                    .and_then(|r| r.loss_accepted),
                in_bucket: said.in_bucket.filter(|_| tail.is_some()),
                ..said
            }
        }))
    }

    fn own(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, Own>> {
        self.own
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// This process's record of `key` at `generation` is a hold's, or is
    /// being released ([`Self::own`]).
    fn note_own(&self, key: &str, generation: u64, held: bool) {
        let mut own = self.own();
        match own.get_mut(key) {
            Some(o) if o.generation > generation => {}
            Some(o) if o.generation == generation => o.held |= held,
            Some(o) => *o = Own { generation, held },
            None => {
                own.insert(key.to_owned(), Own { generation, held });
            }
        }
    }

    /// The record of `key` names this process at `generation` no more, or
    /// no release of it will be sent again: what this value kept of its
    /// holds up to there goes ([`Self::own`]). A release that gets an
    /// answer does it itself; this is for a hold that ends without one (a
    /// removal's mark replaced its record, a release was given up).
    pub fn ended(&self, key: &str, generation: u64) {
        let mut own = self.own();
        if own.get(key).is_some_and(|o| o.generation <= generation) {
            own.remove(key);
        }
    }

    /// Whether this value gave a hold of `key` at `generation` whose release
    /// has not landed ([`Self::own`]): the record there is that hold's.
    pub fn held_at(&self, key: &str, generation: u64) -> bool {
        #[cfg(madsim)]
        if self.fault == OwnersFault::ResolverIgnoresHold {
            return false;
        }
        self.own()
            .get(key)
            .is_some_and(|o| o.held && o.generation == generation)
    }

    /// How many actors this value keeps a generation of its own for
    /// ([`Self::own`]): those held, or whose release is under way.
    pub fn own_kept(&self) -> usize {
        self.own().len()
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
        self.note_own(key, attempted.generation, true);
        Hold {
            key: key.to_owned(),
            generation: attempted.generation,
            version,
            previous,
            died_at_ms: None,
            head: HoldHead {
                acknowledged: None,
                in_bucket: None,
                inherited,
                recorded: attempted.recorded.is_some(),
                idle_since_ms: attempted.recorded.as_ref().and_then(|r| r.idle_since_ms),
                loss_accepted: attempted.recorded.as_ref().and_then(|r| r.loss_accepted),
                first_record: false,
                anchored: false,
                by_record: Default::default(),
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
        // Before any read: a release that lands meanwhile ends the entry.
        let own = self.own().get(key).map(|o| o.generation);
        let read = self
            .bucket
            .get(key)
            .await
            .map_err(|_| AcquireError::Unavailable)?;
        let mut previous = None;
        let mut died_at_ms = None;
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
                        let fenced = obj.filter(|o| o.state == NodeState::Fenced);
                        died_at_ms = fenced.map(|o| o.written_at_ms);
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
        let first_record = before.is_none();
        let version = match written {
            Ok(version) => version,
            Err(_) => self.read_back(key, &attempted, before, own).await?,
        };
        debug_assert_eq!(attempted.generation, generation);
        let mut hold = self.hold_of(key, version, previous, inherited, &attempted);
        hold.head.first_record = first_record;
        Ok(Hold { died_at_ms, ..hold })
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
        let own = self.own().get(key).map(|o| o.generation);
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
                self.read_back(key, &attempted, Some((version, record)), own)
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
    /// live holder, the race is lost: `Held`. Naming this process at
    /// `generation` though it already held the actor there (`own`,
    /// [`Self::own`] as the acquisition began), it is that ended hold's
    /// record: generations only rise, so the read before the write was
    /// stale ([`AcquireError::StaleRecord`]); an equal body proves nothing,
    /// and neither does the version (a store may derive it from the body). Anything else stays
    /// unresolved, the record unchanged above all: the write may still be
    /// in flight, and land. The unresolved acquire carries the record the
    /// write was conditioned on, for the resolver.
    async fn read_back(
        &self,
        key: &str,
        attempted: &OwnerRecord,
        before: Option<(Version, OwnerRecord)>,
        own: Option<u64>,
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
                let ended = own.is_some_and(|own| own >= g);
                #[cfg(madsim)]
                let ended = ended && self.fault != OwnersFault::TakesEndedRecord;
                if g == generation && ended {
                    Err(AcquireError::StaleRecord)
                } else if g == generation && exact {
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
        self.release_answer_if(hold, || true).await
    }

    /// [`Self::release_answer`]. `stands` is asked right before the write: whether this
    /// node's lease is still the one the hold was acquired in. If not, a hold that ran
    /// nothing says nothing of the history ([`crate::hold_cell::HoldHead::took`]).
    pub async fn release_answer_if(&self, hold: &Hold, stands: impl Fn() -> bool) -> ReleaseAnswer {
        // Before it is sent: a resolver's release is of a record no hold
        // was given for.
        self.note_own(&hold.key, hold.generation, false);
        let answer = self.send_release(hold, stands).await;
        // The record names this process there no more, unless that is not
        // known (no answer, a record not readable).
        if answer.released != Released::Pending && answer.read_back != Some(ReadBack::Unreadable) {
            self.ended(&hold.key, hold.generation);
        }
        answer
    }

    async fn send_release(&self, hold: &Hold, stands: impl Fn() -> bool) -> ReleaseAnswer {
        let Some(body) = self.released_body(hold, Requirement::released(hold, stands())) else {
            return ReleaseAnswer::PENDING;
        };
        match self.bucket.replace(&hold.key, body, &hold.version).await {
            Ok(version) => ReleaseAnswer::sent(Released::Released, Some(version)),
            Err(BucketError::Unavailable(_)) => ReleaseAnswer::PENDING,
            Err(BucketError::Conflict) => {
                // The hold was writing its own record again, and that write
                // landed with the hold not knowing: the record is exactly
                // the attempt, under a version the hold never took. The
                // release is sent again on that version, with the stamp that
                // is there now (ADR 0068, section 3). Nothing was
                // acknowledged on a witness since the attempt started.
                if let Some(version) = self.attempt_landed(hold).await {
                    let Some(body) = self.released_body(hold, Requirement::frozen(hold)) else {
                        return ReleaseAnswer::PENDING;
                    };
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

    /// The bytes of `hold`'s release that says `requirement` of the history, with the idle
    /// origin that the hold carries (ADR 0035, section 1), and the tail it keeps (ADR 0046,
    /// rules 3, 5 and 7), in version 3 or not at all. `None`: it cannot be written now, or
    /// is a record that no reader could decode (a permanent refusal of the actor) or that
    /// decodes to less.
    fn released_body(&self, hold: &Hold, requirement: Option<Requirement>) -> Option<Vec<u8>> {
        let tail = hold
            .head
            .released_tail(requirement.as_ref(), hold.generation)
            .ok()?;
        let stored = || {
            let said = Requirement::stored(requirement, false, hold.head.idle_since_ms);
            RecordedHead {
                loss_accepted: hold.head.loss_accepted,
                in_bucket: said.in_bucket.filter(|_| tail.is_some()),
                ..said
            }
        };
        let mut recorded = hold.head.recorded.then(stored);
        if let Some(tail) = tail {
            match recorded.as_mut() {
                Some(r) if self.witness_format() => r.tail = Some(tail),
                _ => return None,
            }
        }
        checked(&OwnerRecord {
            holder: None,
            generation: hold.generation,
            recorded,
        })
        .ok()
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
                // Nothing that it acknowledged is on the witness only.
                in_bucket: None,
                loss_accepted: attempt.loss_accepted,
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
    /// recorded-head format; one that names a witness also needs the gate
    /// of `wasmkeep-owner 3` read open ([`Self::may_rewrite`]), and never
    /// names this node.
    pub fn rewriting(
        &self,
        cell: &std::sync::Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
        witness: Option<crate::recorded_head::Witness>,
    ) -> Result<crate::hold_cell::Attempt, crate::hold_cell::NoRewrite> {
        use crate::hold_cell::NoRewrite;
        if !self.may_rewrite(witness.is_some())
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

    /// The first step of the write that anchors the hold in `cell`
    /// ([`crate::hold_cell::anchoring`], ADR 0068), sent as any other by
    /// [`Self::rewrite`]. Nothing is sent yet.
    ///
    /// # Errors
    /// Why not: see [`crate::hold_cell::NoRewrite`].
    pub fn anchoring(
        &self,
        cell: &std::sync::Mutex<Option<Hold>>,
        valid: impl FnOnce() -> bool,
    ) -> Result<crate::hold_cell::Attempt, crate::hold_cell::NoRewrite> {
        if !self.may_rewrite(false) {
            return Err(crate::hold_cell::NoRewrite::Gate);
        }
        crate::hold_cell::anchoring(cell, valid)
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
        // An anchor names nobody whom the record did not name already.
        if !self.may_rewrite(attempt.witness.is_some() && !attempt.anchors) {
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
    ///
    /// `Superseded` too, with nothing read or sent, once this process was
    /// given a hold at that very generation (a later acquisition that read
    /// the same record, before this write or its own landed) whose release
    /// has not landed: the record is that hold's, and its release says what
    /// it acknowledged. The bytes here say only what the acquisition
    /// inherited: released first, they would leave the record with an older
    /// head than was acknowledged, and that hold's release superseded.
    pub async fn resolve(
        &self,
        key: &str,
        generation: u64,
        before: Option<&OwnerRecord>,
        wait: bool,
    ) -> Released {
        if self.held_at(key, generation) {
            return Released::Superseded;
        }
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
                        died_at_ms: None,
                        head: HoldHead {
                            acknowledged: None,
                            in_bucket: None,
                            inherited: Requirement::of_record(&r),
                            recorded: true,
                            idle_since_ms: r.recorded.as_ref().and_then(|x| x.idle_since_ms),
                            loss_accepted: r.recorded.as_ref().and_then(|x| x.loss_accepted),
                            first_record: false,
                            anchored: false,
                            by_record: Default::default(),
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
                        died_at_ms: None,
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
mod tests;
