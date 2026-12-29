//! Released node leases removed by the live nodes ([ADR 0020], amendment
//! of 2026-11-27): no operator runs `wasmkeep cluster forget` for them.
//!
//! One node of each app removes: the lowest-id live node that serves it
//! (the server chooses it as idle expiry chooses its collector). Every
//! round ([`round_every_ms`]) it lists the keys of `nodes/` (keys and
//! last-modified times, no bodies) and reads only the keys it has not read
//! at that time yet and that were not written lately, the most recently
//! written first, at most [`READS_PER_ROUND`] per round. A key it read
//! stays judged until the listing shows it written again.
//!
//! - A **mark** dated more than [`stale_mark_ms`] ago on this node's clock
//!   was left by a removal that did not finish (a remover or a `cluster
//!   forget` that stopped between its two requests, or whose delete was
//!   given up): it is deleted, read right before the delete and only if it
//!   is still the very mark read (its version), with a deadline taken
//!   before that read ([`crate::node_lease::forget_finish_mark`]). That age
//!   is longer than any remover sends its own delete for
//!   ([`forget_delete_bound_ms`](crate::node_lease::forget_delete_bound_ms)).
//! - A **released** or **fenced** lease of its app whose `written_at` is
//!   older than the removal period (24 h by default, never less than the
//!   window `cluster forget` itself waits) is removed with the command's
//!   steps: the lease read with its version; no ownership record of any app
//!   under the prefix naming the node (as its holder, or as its witness or
//!   tail, ADR 0046), found by a sweep of the records (below); then the
//!   mark written `If-Match` on that version and deleted
//!   ([`crate::node_lease::forget_released`]). As in the command, an object
//!   under `owners/` that cannot be read as a record may name any node, a
//!   migration tombstone included: it keeps every lease (`names_of`).
//! - A **live** lease of its app not written for the removal period, by
//!   its own `written_at` and by the bucket's last-modified time both, is
//!   fenced ([`crate::node_lease::fence`], the conditional write a
//!   takeover makes, which keeps `written_at`): a process paused that long
//!   finds its next conditional write refused and stops. Read again once
//!   the fence is old enough to be read, it is a fenced lease (ADR 0054,
//!   section 8; #483).
//!
//! **The sweep of the records** (ADR 0054, section 8; #478). It reads the
//! records of every app under the prefix (`state/<tenant>/<app>/owners/`,
//! a node id can move between apps) in key order, one page of
//! [`SCAN_PAGE`] keys at a time, at most [`SCAN_PAGES`] pages a round,
//! within the round's time budget, reading [`SCAN_PARALLEL`] records at
//! a time. Its cursor (the app and the last key judged) survives rounds,
//! and a failed request ends the round but not the sweep. A sweep answers
//! for the leases due when it began, at the versions read before its
//! first page: one that becomes due while it runs waits for the next
//! sweep, which starts from the first app again. What a record names (its
//! holder, its witness or tail) is kept by the `ETag` of the body read,
//! and a later sweep that lists the record with that `ETag` does not read
//! it again ([`JUDGED_MAX`] records at most). A record that cannot be read
//! as one may name any node and is never kept.
//!
//! Bounds: [`MAX_PER_ROUND`] removals, fences and ends of marks together,
//! oldest first, within one round period of time, and only while `go_on` says
//! this node is still the remover. A lease a record names, and every
//! lease of a round the gate blocked, is held back for [`HOLD_BACK_MS`]
//! from the end of that read; a failed request stops the round and holds
//! the due leases of the next ones back (a round, then two, then four at
//! most), while the listing and the end of marks go on every round. A
//! lease a sweep cleared keeps that until its version changes: a record
//! written since its read names a process that rewrote the lease first,
//! which the conditional removal then refuses. That is also why a sweep
//! answers only for leases read before its first page: a record it passed
//! may have been written before a later lease's read.
//!
//! A lease a sweep found named keeps the key of what named it (the first
//! record naming its node, or the first object that is not a record) for
//! the version that sweep answered for (#600). Due again at that version,
//! that key alone is read, [`BLOCKER_READS`] keys a round at most, the
//! longest unread first (none waits for good past the bound): while
//! it still names the node, or is still not a record, the lease is held
//! back again and begins no sweep. A crashed node that records still name
//! thus costs one read per hold-back, not a sweep of the prefix. Gone, or
//! naming the node no longer, the key is forgotten and the lease goes to
//! a sweep as any due lease: that read never clears a lease, as another
//! record may name its node. The keys are lost with a restart or a change
//! of remover, which then sweeps once again.
//!
//! Two removers at once (two nodes that each take themselves for the
//! lowest, for a heartbeat period) are safe through the conditional write
//! alone: the second one's write fails on the version the first one
//! replaced. Only a mark's delete can be sent twice: a remover whose
//! delete got no answer in time and that ends its own mark a round later,
//! or two removers (two apps on one prefix) ending one mark that stayed.
//! A remover held between its read and its delete sends nothing past its
//! deadline. What is left is a delete already sent that the network holds
//! past the mark's age: a store's DELETE takes no condition here
//! (`object_store` 0.14.2 has no conditional delete).
//!
//! [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::control::Keys;
use crate::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use crate::membership::{Directory, NODES_PREFIX, NodeInfo};
use crate::node_lease::{
    Fence, Forgot, NodeLeaseObject, NodeState, OwnerObject, fence, forget_finish_mark,
    forget_released, forgotten,
};
use crate::store::{ObjectMeta, Store};

/// The removal period by default: a released or fenced lease is removed
/// once it is a day old.
pub const DEFAULT_AFTER_MS: u64 = 24 * 60 * 60 * 1000;

/// Leases removed, leases fenced and marks ended per round, at most,
/// together: the rest wait for the next round.
pub const MAX_PER_ROUND: usize = 16;

/// Keys of `nodes/` read per round, at most: a first round over many
/// released leases reads them over several rounds.
pub const READS_PER_ROUND: usize = 64;

/// How long a lease kept because a record names its node, or every lease
/// of a round the gate of the mark blocked, waits before it is tried
/// again (ms): ten minutes. Until then it takes no place in a round and
/// costs no read of the records or of the gate.
pub const HOLD_BACK_MS: u64 = 10 * 60 * 1000;

/// Keys of `owners/` a page of the sweep lists: one listing request.
pub const SCAN_PAGE: usize = crate::store::PAGE;

/// Pages of `owners/` the sweep lists per round, at most (and never past
/// the round's time budget).
pub const SCAN_PAGES: usize = 10;

/// Records the sweep reads at once.
pub const SCAN_PARALLEL: usize = 8;

/// Records whose judgment (the nodes they name, by `ETag`) is kept, at
/// most; past it, the records without one are read again at each sweep.
/// Each costs its key, two hashes and the names (most records name
/// nobody once released).
pub const JUDGED_MAX: usize = 1_000_000;

/// Records read per round, at most, to see whether the record that kept a
/// lease at its last sweep still names its node ([`Remover`], #600), at
/// least one. The keys read longest ago (or never) go first: the leases
/// of the keys past it come first in the next rounds, so with *K* such
/// keys each is read within *K* / 64 rounds of its lease being due.
pub const BLOCKER_READS: usize = 64;

/// How often the remover runs a round: a lease's ttl plus grace (15 s at
/// the defaults). A round with nothing to do is one listing of `nodes/`,
/// keys only.
pub fn round_every_ms(config: &LeaseConfig) -> u64 {
    config.ttl_ms().saturating_add(config.grace_ms())
}

/// How old a mark must be, by its own date on this node's clock, before a
/// node ends it: a lease's ttl plus grace plus the skew allowed (16 s at
/// the defaults). Longer than [`forget_delete_bound_ms`](crate::node_lease::forget_delete_bound_ms), after which the
/// removal that wrote it no longer sends its delete, and the skew covers a
/// writer whose clock was behind this one.
pub fn stale_mark_ms(config: &LeaseConfig) -> u64 {
    config
        .ttl_ms()
        .saturating_add(config.grace_ms())
        .saturating_add(config.max_skew_ms())
}

/// The youngest a released or fenced lease is removed at, and a live one
/// fenced at, whatever the period: the window of `cluster forget`, the
/// heartbeat horizon plus a lease's ttl and grace (25 s at the defaults).
pub fn least_age_ms(config: &LeaseConfig, horizon_ms: u64) -> u64 {
    horizon_ms
        .saturating_add(config.ttl_ms())
        .saturating_add(config.grace_ms())
}

/// What a remover is given.
#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// The removal period (ms): a released or fenced lease older than this
    /// is removed, and a live one not written for this long is fenced.
    pub after_ms: u64,
    /// The heartbeat horizon (ms), as the nodes count a heartbeat live.
    pub horizon_ms: u64,
    /// The lease timing.
    pub config: LeaseConfig,
    /// How long a lease a record names, and the leases of a blocked round,
    /// wait (ms): [`HOLD_BACK_MS`].
    pub hold_back_ms: u64,
    /// The bounds of the sweep of the records.
    pub scan: Scan,
}

impl Settings {
    /// `after_ms`, `horizon_ms` and `config` as given, the rest the
    /// defaults: [`HOLD_BACK_MS`] and [`Scan::default`].
    #[must_use]
    pub fn new(after_ms: u64, horizon_ms: u64, config: LeaseConfig) -> Self {
        Self {
            after_ms,
            horizon_ms,
            config,
            hold_back_ms: HOLD_BACK_MS,
            scan: Scan::default(),
        }
    }
}

/// The bounds of the sweep of the records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scan {
    /// Keys a page lists: [`SCAN_PAGE`].
    pub page: usize,
    /// Pages per round, at most: [`SCAN_PAGES`].
    pub pages: usize,
    /// Records read at once: [`SCAN_PARALLEL`].
    pub parallel: usize,
    /// Judgments kept, at most: [`JUDGED_MAX`].
    pub judged_max: usize,
    /// Records that kept a lease read again per round, at most:
    /// [`BLOCKER_READS`] (0 reads one).
    pub blocker_reads: usize,
}

impl Default for Scan {
    fn default() -> Self {
        Self {
            page: SCAN_PAGE,
            pages: SCAN_PAGES,
            parallel: SCAN_PARALLEL,
            judged_max: JUDGED_MAX,
            blocker_reads: BLOCKER_READS,
        }
    }
}

/// Deliberate faults, for a simulation's broken variants only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fault {
    /// None: the rule.
    #[default]
    None,
    /// The lease is read again and deleted without a condition, as
    /// `cluster forget` did before the mark (and does before the gate
    /// allows it).
    Unmarked,
    /// No ownership record is read.
    RecordsUnchecked,
    /// A mark that stayed is never ended.
    MarksKept,
    /// A mark's delete is sent whenever the remover gets to it, with no
    /// deadline taken before its first request.
    NoDeadline,
    /// A record's judgment is kept whatever `ETag` it is listed with.
    JudgmentsKept,
    /// A lease that became due while a sweep ran is cleared by that sweep.
    JoinsSweep,
    /// A lease whose blocking record no longer names its node is cleared
    /// on that read alone, with no sweep.
    BlockerFreedClears,
    /// A lease's blocking record is taken to name its node whatever the
    /// read finds.
    BlockerKept,
}

/// What a key held when it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    /// A released or fenced lease of `app`, with its date and version.
    Ended {
        app: String,
        written_at_ms: u64,
        version: Version,
    },
    /// A live lease of `app`, with the process it names and its date.
    Live {
        app: String,
        instance: String,
        written_at_ms: u64,
    },
    /// The mark of a removal, with its date and version.
    Mark { at_ms: u64, version: Version },
    /// Anything else: a heartbeat from before node leases, a fence an
    /// operator created over an absent object (it carries no app), an
    /// object no version reads.
    Other,
}

fn judge(body: &[u8], version: Version) -> Seen {
    if let Some(at_ms) = forgotten(body) {
        return Seen::Mark { at_ms, version };
    }
    let (Some(lease), Some(info)) = (NodeLeaseObject::decode(body), NodeInfo::decode(body)) else {
        return Seen::Other;
    };
    match (lease.state, lease.instance) {
        (NodeState::Released | NodeState::Fenced, _) => Seen::Ended {
            app: info.app,
            written_at_ms: lease.written_at_ms,
            version,
        },
        (NodeState::Live, Some(instance)) => Seen::Live {
            app: info.app,
            instance,
            written_at_ms: lease.written_at_ms,
        },
        (NodeState::Live, None) => Seen::Other,
    }
}

/// One round's keys and bucket dates, with the start of its time
/// budget. Only this input is shared by simultaneous removers on the
/// same prefix and clock. Each keeps its own judgments and sweep.
#[derive(Debug, Clone)]
pub struct NodeListing {
    started: u64,
    keys: Result<Vec<(String, u64)>, BucketError>,
}

impl NodeListing {
    /// Start the budget before sending the LIST, even if it fails.
    pub async fn read(bucket: &impl Keys, clock: &impl Clock) -> Self {
        Self {
            started: clock.now_ms(),
            keys: bucket.list_keys(NODES_PREFIX).await,
        }
    }

    /// Only a complete listing may serve another remover.
    pub fn is_ok(&self) -> bool {
        self.keys.is_ok()
    }
}

/// What one round did, by node id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Round {
    /// Released or fenced leases removed.
    pub removed: Vec<String>,
    /// Live leases not written for the removal period, fenced: a later
    /// round removes them.
    pub fenced: Vec<String>,
    /// Marks that stayed, deleted.
    pub ended: Vec<String>,
    /// Leases found written since they were read (a node started under
    /// that id): left alone.
    pub changed: Vec<String>,
    /// Marks written whose delete got no answer in time: a later round
    /// ends them.
    pub unfinished: Vec<String>,
    /// Leases kept because an ownership record names their node (or a
    /// record could not be read).
    pub named: Vec<String>,
    /// Cleared for removal but left for a later round ([`MAX_PER_ROUND`],
    /// the round's time budget, or the remover told to stop).
    pub left: usize,
    /// The request that failed, when one did: the round stopped there.
    pub failed: Option<String>,
    /// Ownership records the sweep judged this round.
    pub scanned: usize,
    /// Of them, the ones read (the others were judged by their `ETag`).
    pub record_reads: usize,
    /// Pages of `owners/` listed this round.
    pub pages: usize,
    /// Whether a sweep of the records reached its end this round.
    pub swept: bool,
    /// Records read alone, each the one that kept a lease at its last
    /// sweep, to see whether it still names the node (#600).
    pub blocker_reads: usize,
    /// Of [`Round::named`], the leases kept by those reads alone, with no
    /// sweep.
    pub kept: Vec<String>,
}

impl Round {
    /// Whether it wrote or deleted nothing.
    pub fn is_idle(&self) -> bool {
        self.removed.is_empty()
            && self.fenced.is_empty()
            && self.ended.is_empty()
            && self.unfinished.is_empty()
    }
}

/// The nodes one record names, as holder or as witness or tail (ADR
/// 0046), as `cluster forget` reads them: a removal's mark (ADR 0054,
/// section 4: it replaced a record that named
/// nobody but its remover, and its remover is the only writer until it is
/// stale) name nobody; `None`, an object that is not a record, may name
/// any node.
fn names_of(body: &[u8]) -> Option<Vec<String>> {
    match OwnerObject::decode(body)? {
        OwnerObject::Removed(_) => Some(Vec::new()),
        OwnerObject::Record(record) => {
            let mut names = Vec::new();
            // Its witness or tail: actors whose takeover waits for that
            // node's store keep it.
            if let Some((node, _, _)) = crate::takeover::pointer(&record) {
                names.push(node.as_str().to_owned());
            }
            if let Some((node, _)) = record.holder {
                names.push(node);
            }
            Some(names)
        }
    }
}

/// The part of an `ETag` to compare, the same in a listing and in a read's
/// version (which carries the store's version id after a newline).
fn tag(raw: &str) -> &str {
    crate::expiry::etag(raw.split('\n').next().unwrap_or_default())
}

/// A record key's or an `ETag`'s hash for the judgments kept (#600): 128
/// bits, keyed at random per process, so no two texts agree by design and
/// a wrong judgment by chance needs a key's and an `ETag`'s 128-bit
/// hashes to agree at once.
fn hashed(text: &str) -> u128 {
    use std::hash::BuildHasher as _;
    static KEYS: std::sync::OnceLock<[std::collections::hash_map::RandomState; 2]> =
        std::sync::OnceLock::new();
    let [high, low] = KEYS.get_or_init(Default::default);
    (u128::from(high.hash_one(text)) << 64) | u128::from(low.hash_one(text))
}

/// What the sweeps keep of a record they read: the `ETag` of the body
/// read (hashed), the nodes that body names, and the last sweep that met
/// it. Keyed by the record's key, hashed: a wrong judgment needs two
/// keys and two `ETag`s whose hashes both agree.
#[derive(Debug, Clone)]
struct Judged {
    tag: u128,
    names: Box<[String]>,
    sweep: u64,
}

/// What a sweep found naming a lease's node, kept for the lease's version
/// (#600).
#[derive(Debug, Clone)]
struct Blocked {
    /// The lease's version that sweep answered for.
    version: Version,
    /// The key of what named the node: a record, or an object that is not
    /// one.
    by: String,
    /// When it was recorded or last read, in [`Remover::turns`]: past the
    /// bound of a round, the longest unread keys are read first, so none
    /// waits for good.
    turn: u64,
}

/// A sweep of the records under way.
#[derive(Debug, Clone)]
struct Sweep {
    /// Its number, given to the judgments it meets.
    number: u64,
    /// The leases it answers for, at the versions read before its first
    /// page, by key.
    targets: BTreeMap<String, Version>,
    /// Their node ids.
    nodes: BTreeSet<String>,
    /// The ones a record named so far.
    named: BTreeSet<String>,
    /// A record could not be read as one: it may name any node.
    any: bool,
    /// For each node of `nodes` a record named, the first such record's
    /// key; and the first object that could not be read as a record.
    blockers: BTreeMap<String, String>,
    unreadable: Option<String>,
    /// Where it stands: the app (`tenant`, `app`) it lists and the last key
    /// judged there; `None` before its first page.
    at: Option<(String, String, Option<String>)>,
}

/// How far a round took the sweep.
enum Swept {
    /// To its end: every app listed and judged.
    Done,
    /// Stopped by its bounds (pages, time, the remover told to stop): the
    /// next round goes on from the cursor.
    Paused,
}

/// The prefix of the records of an app.
fn owners_of(tenant: &str, app: &str) -> String {
    format!("state/{tenant}/{app}/owners/")
}

/// Every app under the prefix, as (tenant, app), in order.
async fn apps<B: Store>(bucket: &B) -> Result<Vec<(String, String)>, BucketError> {
    let mut out = Vec::new();
    for tenant in bucket.list_dirs("state/").await? {
        for app in bucket.list_dirs(&format!("state/{tenant}/")).await? {
            out.push((tenant.clone(), app));
        }
    }
    out.sort();
    Ok(out)
}

/// The removal before the mark ([`Fault::Unmarked`]): read again, and
/// deleted if unchanged.
async fn delete_unmarked<B: Bucket + Keys>(
    bucket: &B,
    key: &str,
    version: &Version,
) -> Result<Forgot, BucketError> {
    match bucket.get(key).await? {
        Some((body, v))
            if &v == version && matches!(judge(&body, v.clone()), Seen::Ended { .. }) =>
        {
            Keys::delete(bucket, key).await.map(|()| Forgot::Removed)
        }
        _ => Ok(Forgot::Changed),
    }
}

/// The judgment kept for a listed record, if it is listed with the `ETag`
/// of the body judged.
fn kept<'a>(
    judged: &'a HashMap<u128, Judged>,
    fault: Fault,
    meta: &ObjectMeta,
) -> Option<&'a Judged> {
    let judgment = judged.get(&hashed(&meta.key))?;
    if fault == Fault::JudgmentsKept {
        return Some(judgment);
    }
    let listed = tag(meta.etag.as_deref()?);
    (!listed.is_empty() && judgment.tag == hashed(listed)).then_some(judgment)
}

/// What a batch found of one record: the nodes it names (`None`: not a
/// record, it may name any), and the version read, if it was read.
type Found = (ObjectMeta, Option<Box<[String]>>, Option<Version>);

/// Takes `sweep` on from its cursor, one page at a time, until its end or
/// its bounds: `scan.pages` pages this round, and `in_time` asked before
/// each page and each batch of reads. The cursor moves past a batch only
/// once every record of it is judged; a failed request leaves it there.
async fn sweep_on<B: Store>(
    bucket: &B,
    sweep: &mut Sweep,
    judged: &mut HashMap<u128, Judged>,
    fault: Fault,
    scan: &Scan,
    round: &mut Round,
    in_time: &impl Fn() -> bool,
) -> Result<Swept, BucketError> {
    let apps = apps(bucket).await?;
    // The first app at or after the cursor's: one gone since is passed
    // (its records went with it), one created since holds only records
    // written after the sweep began.
    let (mut index, mut after) = match &sweep.at {
        None => (0, None),
        Some((tenant, app, after)) => {
            let i = apps.partition_point(|(t, a)| (t, a) < (tenant, app));
            let same = apps.get(i).is_some_and(|(t, a)| t == tenant && a == app);
            (i, if same { after.clone() } else { None })
        }
    };
    loop {
        let Some((tenant, app)) = apps.get(index) else {
            return Ok(Swept::Done);
        };
        if round.pages >= scan.pages || !in_time() {
            return Ok(Swept::Paused);
        }
        let page = bucket
            .list_page(&owners_of(tenant, app), after.as_deref(), scan.page.max(1))
            .await?;
        round.pages += 1;
        let mut objects = page.objects.into_iter().peekable();
        while objects.peek().is_some() {
            if !in_time() {
                return Ok(Swept::Paused);
            }
            // A batch, in key order: the records judged by their `ETag`,
            // and up to `parallel` to read, read at once.
            let mut batch: Vec<(ObjectMeta, Option<Box<[String]>>)> = Vec::new();
            let mut reads = 0;
            while reads < scan.parallel.max(1) {
                let Some(meta) = objects.next() else {
                    break;
                };
                let names = kept(judged, fault, &meta).map(|j| j.names.clone());
                reads += usize::from(names.is_none());
                batch.push((meta, names));
            }
            let mut read = futures_util::future::join_all(
                batch
                    .iter()
                    .filter(|(_, names)| names.is_none())
                    .map(|(meta, _)| bucket.get(&meta.key)),
            )
            .await
            .into_iter();
            let mut found: Vec<Found> = Vec::with_capacity(batch.len());
            for (meta, names) in batch {
                if names.is_some() {
                    found.push((meta, names, None));
                    continue;
                }
                round.record_reads += 1;
                match read.next() {
                    Some(Ok(Some((body, version)))) => {
                        let names = names_of(&body).map(Vec::into_boxed_slice);
                        found.push((meta, names, Some(version)));
                    }
                    // Gone since the listing: it names nobody now.
                    Some(Ok(None)) => {
                        judged.remove(&hashed(&meta.key));
                        found.push((meta, Some(Box::default()), None));
                    }
                    Some(Err(e)) => return Err(e),
                    None => return Err(BucketError::Unavailable("a read was lost".into())),
                }
            }
            for (meta, names, version) in found {
                round.scanned += 1;
                let key = hashed(&meta.key);
                let Some(names) = names else {
                    // Not a record: it may name any node, and is never kept.
                    sweep.any = true;
                    sweep.unreadable.get_or_insert_with(|| meta.key.clone());
                    judged.remove(&key);
                    after = Some(meta.key);
                    continue;
                };
                for node in &names {
                    if sweep.nodes.contains(node) {
                        sweep.named.insert(node.clone());
                        sweep
                            .blockers
                            .entry(node.clone())
                            .or_insert_with(|| meta.key.clone());
                    }
                }
                match version {
                    // Read now: kept by the `ETag` of the body read.
                    Some(version) => {
                        let read_tag = tag(&version.0);
                        if read_tag.is_empty() {
                            judged.remove(&key);
                        } else if judged.len() < scan.judged_max || judged.contains_key(&key) {
                            let judgment = Judged {
                                tag: hashed(read_tag),
                                names,
                                sweep: sweep.number,
                            };
                            judged.insert(key, judgment);
                        }
                    }
                    // Judged by its `ETag` (or gone): met by this sweep.
                    None => {
                        if let Some(j) = judged.get_mut(&key) {
                            j.sweep = sweep.number;
                        }
                    }
                }
                after = Some(meta.key);
            }
            sweep.at = Some((tenant.clone(), app.clone(), after.clone()));
        }
        // The page judged in full: the next one starts where the listing
        // said, past any object it listed that names no key here.
        if let Some(next) = &page.next {
            after = Some(next.clone());
            sweep.at = Some((tenant.clone(), app.clone(), after.clone()));
        }
        if page.next.is_none() {
            // This app is done: the next one, from its first key.
            index += 1;
            after = None;
            if let Some((t, a)) = apps.get(index) {
                sweep.at = Some((t.clone(), a.clone(), None));
            }
        }
    }
}

/// One node's remover: what it read of `nodes/` and of the records,
/// between rounds.
#[derive(Debug, Default)]
pub struct Remover {
    /// Each key read, with the last-modified time it was read at.
    seen: HashMap<String, (u64, Seen)>,
    /// Keys held back until then (this node's clock, ms): a record named
    /// their node, or the gate blocked ([`HOLD_BACK_MS`]).
    held: HashMap<String, u64>,
    /// Leases a sweep of the records found named by no record, at the
    /// version read before that sweep began. A record written since would
    /// name a process that rewrote the lease first, so the conditional
    /// removal fails for it: no sweep is needed again for that version.
    cleared: HashMap<String, Version>,
    /// Leases a sweep found named, at the version read before that sweep
    /// began, with the key of what named them (a record naming the node,
    /// or an object that is not a record). When the lease is due again at
    /// that version, that key alone is read: while it still names the
    /// node, the lease is held back again with no sweep (#600).
    blocked_by: HashMap<String, Blocked>,
    /// Turns given out to [`Blocked::turn`], one per key recorded or read.
    turns: u64,
    /// The sweep under way, if any.
    sweep: Option<Sweep>,
    /// Sweeps begun so far.
    sweeps: u64,
    /// What each record read named, by the hash of its key.
    judged: HashMap<u128, Judged>,
    /// No round before then (this node's clock, ms), after a failed one.
    paused_until: u64,
    /// Rounds in a row that failed, for the pause after the next.
    failures: u32,
    fault: Fault,
}

impl Remover {
    /// A remover that has read nothing yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// A remover with a deliberate fault: for a simulation's broken
    /// variant only.
    pub fn with_fault(fault: Fault) -> Self {
        Self {
            fault,
            ..Self::default()
        }
    }

    /// Where the sweep under way stands, if one is: the app (`tenant`,
    /// `app`) and the last key judged there.
    pub fn sweep_cursor(&self) -> Option<(String, String, Option<String>)> {
        self.sweep.as_ref().and_then(|s| s.at.clone())
    }

    /// Records whose judgment is kept.
    pub fn judgments(&self) -> usize {
        self.judged.len()
    }

    /// Notes a failed request: the round stops, and the due leases of the
    /// next rounds wait a round, then two, then four. The listing and the
    /// end of marks that stayed go on every round.
    fn failed(&mut self, round: &mut Round, why: String, now_ms: u64, settings: &Settings) {
        // At most four rounds: a mark a removal left keeps a node from
        // starting under that id, and a starting node gives up on it after
        // four times ttl plus grace.
        let every = round_every_ms(&settings.config);
        let pause = every
            .saturating_mul(1 << self.failures.min(2))
            .min(settings.hold_back_ms);
        self.failures = self.failures.saturating_add(1);
        self.paused_until = now_ms.saturating_add(pause);
        round.failed = Some(why);
    }

    /// Reads what named each lease of `due` at its last sweep, if that
    /// sweep answered for the lease's version, at most
    /// [`Scan::blocker_reads`] keys a round, [`Scan::parallel`] at once
    /// and while `in_time`; one read for the leases one key named. Returns
    /// the leases still named (what named them still names the node, or
    /// is still not a record), and those whose key was not read this
    /// round: neither goes to a sweep this round. A lease whose key no
    /// longer names its node, or is gone, is in neither and forgets the
    /// key: a sweep judges it again.
    ///
    /// # Errors
    /// A read failed: nothing was changed by this batch.
    async fn read_blockers<B: Bucket>(
        &mut self,
        bucket: &B,
        due: &[(u64, String, Version)],
        settings: &Settings,
        round: &mut Round,
        in_time: &impl Fn() -> bool,
    ) -> Result<(BTreeSet<String>, HashSet<String>), BucketError> {
        // By key: the longest unread turn of its leases, and the leases.
        type Leases = Vec<(String, Version)>;
        let mut by_key: BTreeMap<String, (u64, Leases)> = BTreeMap::new();
        for (_, lease, version) in due {
            let Some(blocked) = self.blocked_by.get(lease) else {
                continue;
            };
            if &blocked.version == version {
                let entry = by_key
                    .entry(blocked.by.clone())
                    .or_insert((blocked.turn, Vec::new()));
                entry.0 = entry.0.min(blocked.turn);
                entry.1.push((lease.clone(), version.clone()));
            } else {
                // Written since that sweep: judged by a sweep again.
                self.blocked_by.remove(lease);
            }
        }
        // The longest unread first: past the bound, the keys not read
        // this round are read first in the next ones (a lowest-key order
        // would leave the highest keys unread for good).
        let mut by_key: Vec<(String, (u64, Leases))> = by_key.into_iter().collect();
        by_key.sort_by(|a, b| (a.1.0, &a.0).cmp(&(b.1.0, &b.0)));
        let by_key: Vec<(String, Leases)> = by_key
            .into_iter()
            .map(|(key, (_, leases))| (key, leases))
            .collect();
        let mut kept = BTreeSet::new();
        let mut at = 0;
        while at < by_key.len() {
            let n = settings
                .scan
                .parallel
                .max(1)
                .min(
                    settings
                        .scan
                        .blocker_reads
                        .max(1)
                        .saturating_sub(round.blocker_reads),
                )
                .min(by_key.len() - at);
            if n == 0 || !in_time() {
                break;
            }
            let batch = &by_key[at..at + n];
            let answers =
                futures_util::future::join_all(batch.iter().map(|(by, _)| bucket.get(by))).await;
            round.blocker_reads += n;
            let mut bodies = Vec::with_capacity(n);
            for answer in answers {
                bodies.push(answer?.map(|(body, _)| body));
            }
            for ((_, leases), body) in batch.iter().zip(bodies) {
                // `None`: gone; `Some(None)`: not a record, it may name any
                // node.
                let names = body.as_deref().map(names_of);
                for (lease, version) in leases {
                    let node = lease.strip_prefix(NODES_PREFIX).unwrap_or(lease);
                    let still = self.fault == Fault::BlockerKept
                        || match &names {
                            None => false,
                            Some(None) => true,
                            Some(Some(names)) => names.iter().any(|n| n == node),
                        };
                    if still {
                        self.turns += 1;
                        if let Some(blocked) = self.blocked_by.get_mut(lease) {
                            blocked.turn = self.turns;
                        }
                        kept.insert(lease.clone());
                    } else {
                        self.blocked_by.remove(lease);
                        if self.fault == Fault::BlockerFreedClears {
                            self.cleared.insert(lease.clone(), version.clone());
                        }
                    }
                }
            }
            at += n;
        }
        let unread = by_key[at..]
            .iter()
            .flat_map(|(_, leases)| leases.iter().map(|(lease, _)| lease.clone()))
            .collect();
        Ok((kept, unread))
    }

    /// One round for the app `app` (`tenant/app`), this node being its
    /// remover, on this node's `clock`. `give_up` is the timer of a mark's
    /// delete ([`forget_delete_bound_ms`](crate::node_lease::forget_delete_bound_ms)
    /// of `settings`' lease timing), made anew for each removal before its
    /// first request. `go_on` is asked before each removal, fence or end of
    /// a mark and before each page and batch of reads of the sweep:
    /// `false` (this node no longer the remover, draining, its lease
    /// ended) stops the round there, as does its time budget (one round
    /// period).
    ///
    /// # Errors
    /// The listing of `nodes/` did not answer; nothing was written. A
    /// later failure stops the round and is in [`Round::failed`]; the next
    /// rounds then wait, longer after each failure in a row.
    pub async fn round<B, C, F>(
        &mut self,
        bucket: &B,
        clock: &C,
        app: &str,
        settings: &Settings,
        give_up: impl Fn() -> F,
        go_on: impl Fn() -> bool,
    ) -> Result<Round, BucketError>
    where
        B: Bucket + Keys + Directory + Store,
        C: Clock,
        F: std::future::Future<Output = ()>,
    {
        let listing = NodeListing::read(bucket, clock).await;
        self.round_from(
            listing,
            bucket,
            clock,
            app,
            settings,
            give_up,
            go_on,
            || Some(()),
        )
        .await
    }

    /// Continue [`Self::round`] from this round's listing, retaining its
    /// original start even if delivery was late. Hold the guard from
    /// `try_marks` only while ending stale marks. Without it, skip those marks.
    ///
    /// # Errors
    /// As for [`Self::round`], including its backoff on listing failure.
    #[allow(clippy::too_many_arguments, reason = "the round and its first request")]
    pub async fn round_from<B, C, F, G>(
        &mut self,
        listing: NodeListing,
        bucket: &B,
        clock: &C,
        app: &str,
        settings: &Settings,
        give_up: impl Fn() -> F,
        go_on: impl Fn() -> bool,
        try_marks: impl FnOnce() -> Option<G>,
    ) -> Result<Round, BucketError>
    where
        B: Bucket + Keys + Directory + Store,
        C: Clock,
        F: std::future::Future<Output = ()>,
    {
        let mut round = Round::default();
        let started = listing.started;
        let listed = match listing.keys {
            Ok(listed) => listed,
            Err(e) => {
                self.failed(
                    &mut round,
                    format!("listing nodes/: {e:?}"),
                    started,
                    settings,
                );
                return Err(e);
            }
        };
        let listed: Vec<(String, u64)> = listed
            .into_iter()
            .filter(|(key, _)| {
                key.strip_prefix(NODES_PREFIX)
                    .is_some_and(|id| !id.is_empty() && !id.contains('/'))
            })
            .collect();
        let keys: HashSet<&str> = listed.iter().map(|(k, _)| k.as_str()).collect();
        // The bucket's time, as near as the listing tells it: the latest
        // write under `nodes/` (this node's own lease among them). Never
        // this node's clock, which may have stepped ahead since its start.
        let bucket_now = listed.iter().map(|(_, m)| *m).max().unwrap_or(0);
        let listed_at: HashMap<&str, u64> = listed.iter().map(|(k, m)| (k.as_str(), *m)).collect();
        self.seen.retain(|key, _| keys.contains(key.as_str()));
        self.held
            .retain(|key, until| keys.contains(key.as_str()) && *until > started);
        self.cleared.retain(|key, _| keys.contains(key.as_str()));
        self.blocked_by.retain(|key, _| keys.contains(key.as_str()));
        let recent = stale_mark_ms(&settings.config);

        // The keys to read: not read at their listed time, and not written
        // lately (by the bucket's clock: a lease being renewed or a young
        // mark, read once older). The most recently written first, so a
        // mark is read before the old released leases of a first round.
        let mut unread: Vec<&(String, u64)> = listed
            .iter()
            .filter(|(key, modified)| {
                !self.seen.get(key).is_some_and(|(m, _)| m == modified)
                    && started.saturating_sub(*modified) >= recent
            })
            .collect();
        unread.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        for (key, modified) in unread.into_iter().take(READS_PER_ROUND) {
            self.seen.remove(key);
            match bucket.get(key).await {
                Ok(Some((body, version))) => {
                    self.seen
                        .insert(key.clone(), (*modified, judge(&body, version)));
                }
                Ok(None) => {}
                Err(e) => {
                    let now = clock.now_ms();
                    self.failed(&mut round, format!("reading {key}: {e:?}"), now, settings);
                    return Ok(round);
                }
            }
        }
        let id = |key: &str| key.strip_prefix(NODES_PREFIX).unwrap_or(key).to_owned();
        let budget = round_every_ms(&settings.config);
        let mut work = 0;
        let in_time = || clock.now_ms().saturating_sub(started) < budget && go_on();
        let may_go_on = |work: usize| work < MAX_PER_ROUND && in_time();

        // Marks that stayed: a removal that did not finish. Each the very
        // mark read, by its version.
        if self.fault != Fault::MarksKept
            && let Some(_guard) = try_marks()
        {
            let mut stale: Vec<(u64, String, Version)> = self
                .seen
                .iter()
                .filter_map(|(key, (_, seen))| match seen {
                    Seen::Mark { at_ms, version } if started.saturating_sub(*at_ms) > recent => {
                        Some((*at_ms, key.clone(), version.clone()))
                    }
                    _ => None,
                })
                .collect();
            stale.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
            for (_, key, version) in stale {
                if !may_go_on(work) {
                    return Ok(round);
                }
                work += 1;
                // Read again at its next listing, whatever happened.
                self.seen.remove(&key);
                let finished = if self.fault == Fault::NoDeadline {
                    forget_finish_mark(bucket, &key, Some(&version), std::future::pending()).await
                } else {
                    forget_finish_mark(bucket, &key, Some(&version), give_up()).await
                };
                match finished {
                    Ok(Forgot::Removed) => round.ended.push(id(&key)),
                    Ok(Forgot::Changed) => {}
                    Ok(Forgot::Unfinished) => round.unfinished.push(id(&key)),
                    Err(e) => {
                        let why = format!("ending the mark at {key}: {e:?}");
                        self.failed(&mut round, why, clock.now_ms(), settings);
                        return Ok(round);
                    }
                }
            }
        }

        let least = settings
            .after_ms
            .max(least_age_ms(&settings.config, settings.horizon_ms));

        // Live leases of this app not written for the removal period, by
        // the node's own date and, as listed now, by the bucket's against
        // its latest write (a clock of this node gone ahead fences no
        // live peer): fenced, as a takeover
        // fences, and removed once read again as fenced (#483).
        let mut stale_live: Vec<(u64, String, String)> = self
            .seen
            .iter()
            .filter_map(|(key, (_, seen))| match seen {
                Seen::Live {
                    app: of,
                    instance,
                    written_at_ms,
                } if of == app
                    && started.saturating_sub(*written_at_ms) > least
                    && listed_at
                        .get(key.as_str())
                        .is_some_and(|m| bucket_now.saturating_sub(*m) > least) =>
                {
                    Some((*written_at_ms, key.clone(), instance.clone()))
                }
                _ => None,
            })
            .collect();
        stale_live.sort();
        for (written_at_ms, key, instance) in stale_live {
            if !may_go_on(work) || clock.now_ms() < self.paused_until {
                break;
            }
            work += 1;
            // Read again at its next listing, whatever happened.
            self.seen.remove(&key);
            match fence(
                bucket,
                clock,
                &settings.config,
                &key,
                &instance,
                written_at_ms,
            )
            .await
            {
                Fence::Fenced => round.fenced.push(id(&key)),
                Fence::Alive | Fence::NotLive => round.changed.push(id(&key)),
                Fence::Unavailable => {
                    let why = format!("fencing {key}: no answer");
                    self.failed(&mut round, why, clock.now_ms(), settings);
                    return Ok(round);
                }
            }
        }

        // Released and fenced leases of this app, old enough, oldest
        // first.
        let mut due: Vec<(u64, String, Version)> = self
            .seen
            .iter()
            .filter(|(key, _)| !self.held.contains_key(key.as_str()))
            .filter_map(|(key, (_, seen))| match seen {
                Seen::Ended {
                    app: of,
                    written_at_ms,
                    version,
                } if of == app && *written_at_ms <= started && started - written_at_ms > least => {
                    Some((*written_at_ms, key.clone(), version.clone()))
                }
                _ => None,
            })
            .collect();
        // After a failure, the due leases wait (the gate and the records
        // are the costly reads); the listing and the marks do not.
        if due.is_empty() || !may_go_on(work) || clock.now_ms() < self.paused_until {
            return Ok(round);
        }
        due.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));

        // Leases a sweep found named, due again at the version it answered
        // for: what named them is read alone (#600). While it still names
        // the node, the lease is held back again and begins no sweep; gone
        // or naming it no longer, the lease goes to a sweep as any due
        // lease does. A read never clears a lease: another record may
        // name its node.
        let mut waiting: HashSet<String> = HashSet::new();
        if self.fault != Fault::RecordsUnchecked {
            match self
                .read_blockers(bucket, &due, settings, &mut round, &in_time)
                .await
            {
                Ok((kept, unread)) => {
                    // Held back from the end of the reads.
                    let until = clock.now_ms().saturating_add(settings.hold_back_ms);
                    for key in kept {
                        round.named.push(id(&key));
                        round.kept.push(id(&key));
                        self.held.insert(key.clone(), until);
                        waiting.insert(key);
                    }
                    waiting.extend(unread);
                }
                Err(e) => {
                    let why = format!("reading the records that kept leases: {e:?}");
                    self.failed(&mut round, why, clock.now_ms(), settings);
                    return Ok(round);
                }
            }
        }

        // The records, after the versions: a sweep for the due leases not
        // cleared at their version yet, begun when none is under way. A
        // record written since names a process that wrote its lease first,
        // which fails the condition.
        let unscanned: BTreeMap<String, Version> = due
            .iter()
            .filter(|(_, key, _)| !waiting.contains(key))
            .filter(|(_, key, version)| self.cleared.get(key) != Some(version))
            .map(|(_, key, version)| (key.clone(), version.clone()))
            .collect();
        if self.fault == Fault::RecordsUnchecked {
            for (key, version) in unscanned {
                self.cleared.insert(key, version);
            }
        } else if !unscanned.is_empty() || self.sweep.is_some() {
            let mut sweep = match self.sweep.take() {
                Some(mut sweep) => {
                    if self.fault == Fault::JoinsSweep {
                        for (key, version) in &unscanned {
                            sweep.nodes.insert(id(key));
                            sweep.targets.insert(key.clone(), version.clone());
                        }
                    }
                    sweep
                }
                None => {
                    self.sweeps += 1;
                    Sweep {
                        number: self.sweeps,
                        nodes: unscanned.keys().map(|k| id(k)).collect(),
                        targets: unscanned,
                        named: BTreeSet::new(),
                        any: false,
                        blockers: BTreeMap::new(),
                        unreadable: None,
                        at: None,
                    }
                }
            };
            let swept = sweep_on(
                bucket,
                &mut sweep,
                &mut self.judged,
                self.fault,
                &settings.scan,
                &mut round,
                &in_time,
            )
            .await;
            match swept {
                Ok(Swept::Paused) => {
                    self.sweep = Some(sweep);
                    self.failures = 0;
                    return Ok(round);
                }
                Ok(Swept::Done) => {}
                Err(e) => {
                    // The cursor stays: the next round goes on from it.
                    self.sweep = Some(sweep);
                    let why = format!("reading the ownership records: {e:?}");
                    self.failed(&mut round, why, clock.now_ms(), settings);
                    return Ok(round);
                }
            }
            round.swept = true;
            // Held back from the time the sweep ended, not from its start.
            let until = clock.now_ms().saturating_add(settings.hold_back_ms);
            for (key, version) in sweep.targets {
                let node = id(&key);
                if sweep.any || sweep.named.contains(&node) {
                    // What named it, read alone when it is due again.
                    match sweep.blockers.get(&node).or(sweep.unreadable.as_ref()) {
                        Some(by) => {
                            self.turns += 1;
                            let blocked = Blocked {
                                version,
                                by: by.clone(),
                                turn: self.turns,
                            };
                            self.blocked_by.insert(key.clone(), blocked);
                        }
                        None => {
                            self.blocked_by.remove(&key);
                        }
                    }
                    round.named.push(node);
                    self.held.insert(key, until);
                } else {
                    self.blocked_by.remove(&key);
                    self.cleared.insert(key, version);
                }
            }
            round.named.sort();
            // A record this sweep did not meet is gone, or was never kept:
            // forgotten.
            self.judged.retain(|_, j| j.sweep >= sweep.number);
        }
        self.failures = 0;

        let cleared: Vec<(String, Version)> = due
            .into_iter()
            .filter(|(_, key, version)| self.cleared.get(key) == Some(version))
            .map(|(_, key, version)| (key, version))
            .collect();
        for (key, version) in cleared {
            if !may_go_on(work) {
                round.left = round.left.saturating_add(1);
                continue;
            }
            work += 1;
            let node = id(&key);
            // Whatever the outcome, the key is read again at its next
            // listing.
            self.seen.remove(&key);
            self.cleared.remove(&key);
            let removed = if self.fault == Fault::Unmarked {
                delete_unmarked(bucket, &key, &version).await
            } else {
                forget_released(bucket, &key, &version, clock.now_ms(), give_up()).await
            };
            match removed {
                Ok(Forgot::Removed) => round.removed.push(node),
                Ok(Forgot::Changed) => round.changed.push(node),
                Ok(Forgot::Unfinished) => round.unfinished.push(node),
                Err(e) => {
                    let why = format!("removing {key}: {e:?}");
                    self.failed(&mut round, why, clock.now_ms(), settings);
                    return Ok(round);
                }
            }
        }
        Ok(round)
    }
}

#[cfg(test)]
#[cfg(feature = "object-store")]
mod tests;
