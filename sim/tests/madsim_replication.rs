//! The replication protocol of ADR 0007 under madsim: three nodes take turns
//! owning one actor through node leases and its ownership record, as the
//! server runs them since ADR 0020 (`wasmkeep_sim::node`, whose holds act by
//! the server's own rule, `wasmkeep_cluster::holds`), restore with the real
//! planner (`wasmkeep_cluster::replication`), and upload one segment per
//! transaction, under the same faults as the lease simulation (requests held
//! and delivered late, crashes and restarts as a new process, skewed clocks).
//! The bucket also applies some requests late (a slow PUT that still
//! succeeds), so uploads can complete after the uploader's hold ended.
//!
//! Snapshots record the positions they hold, and are taken as the server
//! takes them (every `SNAPSHOT_EVERY` segments, counted from the restore, so
//! possibly right after a restore at the previous owner's head; one whose
//! upload failed, a single attempt, is tried again once one more segment
//! is there and a minimum time has passed, then after eight times as many
//! segments, up to the interval, so a snapshot can land late before the
//! one that retried it). An owner here forgets that wait at every
//! restore, where a server node keeps it for an actor it restores again
//! itself: the simulation tries snapshots the server would hold back.
//! Two more differences: with an interval of 5 here, the wait after a
//! failure is 1 segment, then 5, for any growth factor of 5 or more, so
//! the simulation cannot tell the server's 8 from another such factor;
//! and a create refused as existing counts as "already there" at once,
//! where the server first looks for the object. With
//! collection on, owners delete history by ADR 0012's rule
//! (`collectable`) after their own acknowledged snapshots, through a client
//! whose deletes can time out and land late.
//!
//! With lease cuts on (ADR 0020, section 1, amended 2026-11-14), now and
//! then one node's lease writes are refused for a while, its other writes
//! landing, so its lease runs out before its lease task sees it; an event
//! that finds the hold no longer valid by the lease gives it up then, and
//! that release lands at once (answered a little later, within the
//! client's timeout, as the bucket answers one request in 25 only after
//! its client gave up). Releases are bounded as the server bounds them,
//! and uploads wait a second, so a late reply or a slow apply leaves a
//! segment that lands after its uploader gave it up, possibly after the
//! next owner restored.
//!
//! At the end the bucket is restored once more and checked: the plan exists,
//! every write acknowledged under the ADR's rule is in the restored
//! history (the snapshot the plan starts from, or the segments after it),
//! and the restored head is of the newest acknowledged write's generation
//! or a later one (no late segment of an older owner taken over a newer
//! owner's history).
//!
//! With deletes on (ADR 0028), owners also delete the actor as the server
//! does: a reset segment (the whole empty database, built on the head),
//! then a snapshot at it and the erase of everything before it by ADR
//! 0012's rule. Some deletes come right after an acquisition (a node that
//! takes the actor only to delete it, as an operator delete of an actor
//! nobody holds does, or a takeover), some from the owner in the middle of
//! its writes; owners park their hold instead of releasing it half the
//! time (ADR 0024) and wake it, a new generation, while others try to
//! acquire. Then an acknowledged write may be missing only if a delete on
//! the final chain removed it, and nothing an acknowledged delete removed
//! may be restored.
//!
//! With idle compaction on (ADR 0042), an owner that hibernates first
//! uploads an idle snapshot at its head if its hold wrote the head, then
//! releases; some wakes only read (restore, then hibernate at once). For
//! a while after a hibernation nobody wakes the actor, and the node that
//! hibernated it runs the idle pass after a delay of its own, so a pass
//! finds the record either unchanged or taken by a wake. The pass runs in
//! the actor's mailbox (the workload on its node waits for it), acquires
//! the record with `acquire_unchanged` on the version the release wrote,
//! lists, applies the shared rule (`idle_collectable` with the released
//! generation), and deletes through the client whose deletes land late.
//! Each pass is checked on its own listing: the plan's head and head
//! object are unchanged, the restore holds the same positions (also
//! against the listing without the idle snapshot, the history the
//! segments alone give), and the plan after it is a snapshot with every
//! segment after it. Then the final checks above.
//!
//! Some passes stop before deleting all they could, as the server's stops
//! at its deadline (`IDLE_PASS_CAPPED_PERCENT`, a few deletes each): such
//! a pass, once its release landed, queues a continuation on the record
//! that release wrote, for the writer's generation, a little later. The
//! continuation runs as a pass does (the version check, the rule for the
//! writer's generation), and a wake in between makes it find the record
//! changed.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::net::NetSim;
use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::lease::{Bucket, LeaseConfig};
use wasmkeep_cluster::node_lease::{AcquireError, OwnerRecord, Released};
use wasmkeep_cluster::replication::{
    EMPTY, Listing, Plan, Segment, SegmentId, collectable, idle_collectable, plan_restore,
    segment_key, snapshot_key,
};
use wasmkeep_sim::driver::Env;
use wasmkeep_sim::node::{Breaks, Held, LeaseNode, NodeBuckets, NodeSetup, take_fences};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{CutWrites, EpBucket, Faults, Store, bucket_node_with};

/// The actor's ownership record (ADR 0020).
const RECORD: &str = "owners/t/c/a";
/// Node lease objects.
const NODES: &str = "nodes/";
const PREFIX: &str = "actors/t/c/a/";
const EPOCH_MS: u64 = 1_000_000;
const SNAPSHOT_EVERY: u64 = 5;
/// Each failure in a row multiplies the segments a failed snapshot's next
/// try waits for by this (the server's `SNAPSHOT_RETRY_GROWTH`). Capped
/// at `SNAPSHOT_EVERY` (5), so any value of 5 or more gives the same
/// waits here: 1, then 5.
const SNAPSHOT_RETRY_GROWTH: u64 = 8;
/// The least time between a snapshot that failed and its next try (the
/// server's `SNAPSHOT_RETRY_MIN`, scaled as the interval is).
const SNAPSHOT_RETRY_MIN: Duration = Duration::from_secs(1);
/// How long a node waits for the bucket: longer than its slowest requests,
/// so a slow upload can succeed after the grant ran out.
const WAIT: Duration = Duration::from_secs(3);
/// How long collection's deletes wait: shorter than the slowest requests,
/// so a delete can time out and still land later, after the next owner
/// restored (an S3 client timing out and retrying).
const DELETE_WAIT: Duration = Duration::from_secs(1);

/// Whether nodes follow the acknowledgement rule (always, except to prove
/// the rule matters).
#[derive(Debug, Clone, Copy)]
struct Rules {
    /// Acknowledge only uploads that completed while the hold could act.
    ack_within_grant: bool,
    /// Unsafe, to prove the hold's own validity matters: acknowledge
    /// whenever the node lease is valid, even after a lapse ended the hold
    /// (and its release may have landed, and another node taken it).
    ack_on_lease_only: bool,
    /// Whether owners give the actor up by releasing the lease.
    releases: Releases,
    /// Whether owners collect history after their snapshots (ADR 0012).
    collect: Collect,
    /// Lease writes cut now and then, other writes landing; holds given
    /// up when an event finds them no longer valid by the lease; late
    /// replies; releases and uploads bounded (see the module's docs).
    lease_cuts: bool,
    /// Unsafe, to prove the order matters: a hold given up keeps acting,
    /// on its cell alone, until its release is answered
    /// (`Breaks::release_before_stop` and `Breaks::act_on_cell_only`).
    act_until_answered: bool,
    /// Whether owners delete the actor (ADR 0028).
    deletes: Deletes,
    /// Replace with a retained past state instead of deleting (ADR 0033).
    restores: bool,
    /// Whether idle actors' histories are compacted (ADR 0042).
    idle: Idle,
}

/// Compacting an idle actor's history (ADR 0042): an idle snapshot at
/// hibernation, then a pass under a fresh hold after a delay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Idle {
    /// Never.
    Off,
    /// As designed: the idle snapshot only when the hold wrote the head;
    /// the pass through `acquire_unchanged` and `idle_collectable` with
    /// the released generation.
    Safe,
    /// Unsafe: the pass compacts from any snapshot at the head, ignoring
    /// the released record's generation.
    AnySnapshotAtHead,
    /// Unsafe: the pass also deletes the segment at `P`.
    DropSegmentAtP,
    /// The version check dropped: the pass takes the record by a plain
    /// acquisition, whatever happened since the release. The generation
    /// guard still rejects a mismatch before collection.
    ChangedRecord,
    /// A mutation, for the no-gap oracle: the pass also deletes `S`.
    DropSnapshot,
    /// A mutation, for the restore oracles: the idle snapshot's body
    /// misses the head's own position.
    StaleSnapshot,
    /// As designed, with the retention window: `Safe`, the pass deleting
    /// only objects last modified at least `IDLE_WINDOW_MS` before it, on
    /// its node's clock (`Safe` deletes at once, ignoring the window).
    /// For the backup reader racing passes (`madsim_backup.rs`).
    Windowed,
    /// First passes discovered from bucket records by other nodes.
    Swept,
    /// The same with the backup reader's retention window.
    SweptWindowed,
    /// Mutation: use g with the version of a read-only wake's g+1 record.
    SweptWrongGeneration,
    /// The same discovery mutation, with the server generation guard removed.
    SweptWrongGenerationUnguarded,
}

impl Idle {
    fn swept(self) -> bool {
        matches!(
            self,
            Self::Swept
                | Self::SweptWindowed
                | Self::SweptWrongGeneration
                | Self::SweptWrongGenerationUnguarded
        )
    }
    fn windowed(self) -> bool {
        matches!(self, Self::Windowed | Self::SweptWindowed)
    }
}

/// The retention window of `Idle::Windowed`, in ms: above ADR 0033's
/// bound for the reader of `madsim_backup.rs` (twice its read deadline
/// plus the skew bound; see `IDLE_READER_DEADLINE_MS` there).
pub(crate) const IDLE_WINDOW_MS: u64 = 4_000;
/// The skew bound between the nodes' clocks and the bucket's, in ms.
pub(crate) const MAX_SKEW_MS: u64 = 300;

/// Deletes (ADR 0028): a reset, the snapshot at it, then the erase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Deletes {
    /// Never.
    Off,
    /// As the server does: the erase only after the snapshot at an
    /// acknowledged reset, by ADR 0012's rule.
    Safe,
    /// Unsafe, to prove it matters: everything but the reset erased as
    /// soon as it was sent, acknowledged or not.
    EraseBeforeAck,
}

/// Garbage collection (ADR 0012), after a periodic snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Collect {
    /// Never (the protocol of ADR 0007 alone).
    Off,
    /// By the rule: after an acknowledged snapshot of one's own generation,
    /// `collectable`.
    Safe,
    /// Unsafe, to prove it matters: also delete the segment at the
    /// snapshot's position, keeping only the snapshot.
    DropSegmentAtSnapshot,
}

/// How owners release the lease (production: when an actor hibernates, the
/// node shuts down, or an upload fails).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Releases {
    /// Never: leases only run out.
    Never,
    /// As production does: after the last upload finished (and was acked
    /// or not), and at once when an upload fails.
    AfterUploads,
    /// Unsafe, to prove the check matters: release, keep working for a
    /// moment, then still upload and acknowledge one more write.
    AckAfterRelease,
}

const SAFE: Rules = Rules {
    ack_within_grant: true,
    ack_on_lease_only: false,
    releases: Releases::Never,
    collect: Collect::Off,
    lease_cuts: false,
    act_until_answered: false,
    deletes: Deletes::Off,
    restores: false,
    idle: Idle::Off,
};

const SAFE_RELEASING: Rules = Rules {
    ack_within_grant: true,
    ack_on_lease_only: false,
    releases: Releases::AfterUploads,
    collect: Collect::Off,
    lease_cuts: false,
    act_until_answered: false,
    deletes: Deletes::Off,
    restores: false,
    idle: Idle::Off,
};

/// Lease cuts, and no hibernation: besides fences and restarts, the actor
/// changes hands only through releases after a lapse.
const SAFE_CUT: Rules = Rules {
    lease_cuts: true,
    ..SAFE
};

const SAFE_COLLECTING: Rules = Rules {
    ack_within_grant: true,
    ack_on_lease_only: false,
    releases: Releases::AfterUploads,
    collect: Collect::Safe,
    lease_cuts: false,
    act_until_answered: false,
    deletes: Deletes::Off,
    restores: false,
    idle: Idle::Off,
};

const SAFE_DELETING: Rules = Rules {
    deletes: Deletes::Safe,
    ..SAFE_RELEASING
};

const SAFE_DELETING_COLLECTING: Rules = Rules {
    deletes: Deletes::Safe,
    ..SAFE_COLLECTING
};

/// Idle compaction (ADR 0042) with releases, and no other collection: the
/// passes do the deleting.
const SAFE_IDLE: Rules = Rules {
    idle: Idle::Safe,
    ..SAFE_RELEASING
};

/// How long after a hibernation the pass runs (the retention window
/// plus the skew bound in the server), at least and up to.
const IDLE_PASS_AFTER_MS: (u64, u64) = (300, 3_000);
/// The share of passes (in percent) that stop after a few deletes, as
/// the server's at its deadline, and are continued.
const IDLE_PASS_CAPPED_PERCENT: u64 = 50;
/// How many deletes such a pass sends at most: 1 up to this.
const IDLE_PASS_CAP: u64 = 3;
/// How long after a stopped pass its continuation runs, at least and up
/// to (the server's `CONTINUE_AFTER` is fixed; drawn here, so a wake
/// comes before some and after others).
const IDLE_CONTINUE_AFTER_MS: (u64, u64) = (100, 1_500);
/// The share of passes stopped early (in percent) whose release lands
/// with its answer lost: left to the background, where its retry is
/// superseded by the write that landed.
const IDLE_RELEASE_ANSWER_LOST_PERCENT: u64 = 25;
/// Passes of one chain at most, in the model.
const IDLE_CHAIN_MAX: u32 = 30;
/// How often nobody wakes the actor until its pass is done (in percent);
/// otherwise a wake may come first, at a random time before the pass.
const IDLE_PAST_PASS_PERCENT: u64 = 80;
/// How long past the pass's start nobody wakes the actor then.
const IDLE_QUIET_AFTER_PASS_MS: u64 = 1_000;
/// The share of wakes that only read (in percent): restore, then
/// hibernate at once.
const READ_ONLY_WAKE_PERCENT: u64 = 10;

/// What the idle passes of one run did (ADR 0042): the non-vacuity counts.
#[derive(Debug, Clone, Copy, Default)]
struct IdleCounts {
    swept_other: u64,
    swept_other_deleted: u64,
    /// Generation mismatches refused under the acquired hold.
    generation_rejected: u64,
    /// Idle snapshots created at hibernation.
    snapshots: u64,
    /// Passes started (acquisitions tried).
    passes: u64,
    /// Passes skipped: the actor resident on its node, or another pass.
    skipped: u64,
    /// Passes that sent at least one delete.
    deleted: u64,
    /// Passes dropped because the record changed since the release.
    changed: u64,
    /// Passes that found no snapshot of the released generation.
    nothing: u64,
    /// Passes that took a record changed since the release (only without
    /// the version check) and sent deletes.
    took_changed: u64,
    /// Passes that compacted from a snapshot of another generation than
    /// the released one (only when any snapshot at the head is taken).
    foreign: u64,
    /// Deletes a pass sent that landed after its hold ended: keys it sent,
    /// still there when its hold ended, gone later. Another deleter of the
    /// same key (a later pass, or periodic collection) counts too.
    late_deletes: u64,
    /// Passes whose listing without its snapshot still planned, so the
    /// restore was compared against the segments' own history.
    compared_without_snapshot: u64,
    /// Passes stopped before deleting all they could.
    stopped: u64,
    /// Continuations started (acquisitions tried), of a stopped pass.
    continuations: u64,
    /// Continuations that sent at least one delete.
    continuations_deleted: u64,
    /// Continuations dropped because the record changed since the
    /// previous pass's release (a wake in between).
    continuations_changed: u64,
    /// Passes stopped early whose release did not land at once (left to
    /// the background).
    pending_releases: u64,
    /// Of those, continued once that release's retry ended, on the record
    /// read back.
    continued_after_pending: u64,
}

thread_local! {
    // Oracle-only provenance; discovery never uses it except to inject the mutation.
    static RELEASED_BY: std::cell::RefCell<std::collections::HashMap<u64, (String, u64)>> = Default::default();
}

fn count_idle(f: impl FnOnce(&mut IdleCounts)) {
    IDLE.with(|c| f(&mut c.borrow_mut()));
}

/// Whether nobody wakes the actor now (after a hibernation, idle mode).
fn quiet() -> bool {
    QUIET_UNTIL.with(|q| q.get().is_some_and(|until| Instant::now() < until))
}

/// The key of the object the planner takes as the head: the newest
/// segment of the highest generation, or the newest snapshot if there is
/// no segment. With the head's position, what the change feed compares
/// (ADR 0039, section 3).
fn head_key(listing: &Listing) -> Option<String> {
    match listing
        .segments
        .iter()
        .max_by_key(|s| (s.id.generation, s.id.txid))
    {
        Some(s) => Some(segment_key(s)),
        None => listing
            .snapshots
            .iter()
            .max_by_key(|s| (s.generation, s.txid))
            .map(|&s| snapshot_key(s)),
    }
}

/// The per-pass oracles (ADR 0042, Tests), on the pass's own listing
/// `objects` and the keys it sent (relative to the prefix), with its
/// snapshot `s`. Pure: a later live read could see a legal late commit
/// move the head. Each violation is named by its oracle.
fn pass_violations(objects: &[(String, String)], gone: &[String], s: SegmentId) -> Vec<String> {
    let mut found = Vec::new();
    let full: Vec<String> = gone.iter().map(|k| format!("{PREFIX}{k}")).collect();
    let after: Vec<(String, String)> = objects
        .iter()
        .filter(|(k, _)| !full.contains(k))
        .cloned()
        .collect();
    let listing_of = |o: &[(String, String)]| read_listing(o.iter().map(|(k, _)| k.as_str()));
    let (before_listing, after_listing) = (listing_of(objects), listing_of(&after));
    let Ok(before) = plan_restore(&before_listing) else {
        // Already broken before the pass: the final checks say so.
        return found;
    };
    let after_plan = plan_restore(&after_listing);
    // No gap: a snapshot, and every segment after it, listed.
    match &after_plan {
        Ok(plan) if plan.snapshot.is_some() => {}
        other => found.push(format!(
            "idle pass: gap after compacting from {s:?}: {other:?}"
        )),
    }
    let Ok(after_plan) = after_plan else {
        return found;
    };
    // Head unchanged: position and object.
    if before.head() != after_plan.head() || head_key(&before_listing) != head_key(&after_listing) {
        found.push(format!(
            "idle pass: head moved from {:?} ({:?}) to {:?} ({:?})",
            before.head(),
            head_key(&before_listing),
            after_plan.head(),
            head_key(&after_listing)
        ));
    }
    // Restore identical: the positions held before and after, and those
    // the segments give without the snapshot, where that still plans.
    let held_after = restored(&after_plan, &after);
    if restored(&before, objects) != held_after {
        found.push(format!(
            "idle pass: restore differs after compacting from {s:?}"
        ));
    }
    let snapshot = format!("{PREFIX}{}", snapshot_key(s));
    let without: Vec<(String, String)> = objects
        .iter()
        .filter(|(k, _)| *k != snapshot)
        .cloned()
        .collect();
    if let Ok(plan) = plan_restore(&listing_of(&without)) {
        count_idle(|c| c.compared_without_snapshot += 1);
        if restored(&plan, &without) != held_after {
            found.push(format!(
                "idle pass: restore differs from the history without the snapshot {s:?}"
            ));
        }
    }
    found
}

/// The body of a reset segment: the whole database replaced by an empty one.
const RESET: &[u8] = b"reset";

/// A delete an owner sent: its reset segment, what the deleting owner's
/// database held (what it removes), and whether it was acknowledged.
#[derive(Debug, Clone)]
struct Reset {
    /// Bucket request order and the carried restore marker, durable in state.
    request_order: u64,
    restore_marker: Option<u64>,
    id: SegmentId,
    removed: BTreeSet<SegmentId>,
    acked: bool,
}

/// Keys under the actor prefix, as a listing.
fn read_listing<'a>(keys: impl IntoIterator<Item = &'a str>) -> Listing {
    Listing::from_keys(keys.into_iter().filter_map(|k| k.strip_prefix(PREFIX)))
}

/// A snapshot's body: the positions of the history it holds.
fn encode_positions(positions: &BTreeSet<SegmentId>) -> Vec<u8> {
    positions
        .iter()
        .map(|p| format!("{}:{}", p.generation, p.txid))
        .collect::<Vec<_>>()
        .join(",")
        .into_bytes()
}

fn decode_positions(body: &str) -> BTreeSet<SegmentId> {
    body.split(',')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (g, t) = p.split_once(':').unwrap();
            SegmentId {
                generation: g.parse().unwrap(),
                txid: t.parse().unwrap(),
            }
        })
        .collect()
}

/// Every position a restore by `plan` holds: those in the snapshot it
/// starts from (its body), then the segments after it.
fn restored(plan: &Plan, objects: &[(String, String)]) -> Result<BTreeSet<SegmentId>, String> {
    let mut held = BTreeSet::new();
    if let Some(snapshot) = plan.snapshot {
        let key = format!("{PREFIX}{}", snapshot_key(snapshot));
        let body = objects
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, b)| b.as_str())
            .ok_or_else(|| format!("snapshot {snapshot:?} is not in the listing"))?;
        held = decode_positions(body);
    }
    for segment in &plan.segments {
        let key = format!("{PREFIX}{}", segment_key_of(*segment, objects));
        // A reset replaces everything before it.
        if objects
            .iter()
            .any(|(k, b)| *k == key && b.as_bytes() == RESET)
        {
            held.clear();
        }
        if let Some((_, body)) = objects.iter().find(|(k, _)| *k == key)
            && let Some(saved) = body.strip_prefix("restore ")
        {
            held = decode_positions(saved);
        }
        held.insert(*segment);
    }
    Ok(held)
}

/// The key of the segment at `id` in `objects` (its parent generation is
/// part of the name).
fn segment_key_of(id: SegmentId, objects: &[(String, String)]) -> String {
    let listing = read_listing(objects.iter().map(|(k, _)| k.as_str()));
    listing
        .segments
        .iter()
        .find(|s| s.id == id)
        .map(segment_key)
        .unwrap_or_default()
}

// Independent ledger captured from owners before uploads, never from the
// backup reader's GETs. Includes late tips; acknowledgements remain separate.
pub(crate) type BackupHistory = std::collections::BTreeMap<SegmentId, (BTreeSet<SegmentId>, bool)>;
fn record_backup_state(o: &Owner, id: SegmentId, reset: bool) {
    let mut positions = if reset {
        BTreeSet::new()
    } else {
        o.held_positions.clone()
    };
    positions.insert(id);
    BACKUP_HISTORY.with(|h| {
        h.borrow_mut().insert(id, (positions, reset));
    });
}
thread_local! {
    static RESTORE_COVERAGE: std::cell::Cell<[u64; 5]> = const { std::cell::Cell::new([0; 5]) };
    static BACKUP_HISTORY: std::cell::RefCell<BackupHistory> = const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
    /// Uploads in this run that succeeded after their hold ended. The
    /// simulation runs on one thread, so a thread-local counts one run.
    static LATE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Objects collected in this run.
    static COLLECTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Releases sent after a lapse the lease task had not seen, that
    /// landed, in this run.
    static EARLY: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Wakes of a parked hold in this run.
    static WAKES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Deletes acknowledged as found carried out (after the fence).
    static READ_ACKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// What the idle passes did in this run (ADR 0042).
    static IDLE: std::cell::RefCell<IdleCounts> = std::cell::RefCell::new(IdleCounts::default());
    /// What the per-pass oracles found in this run.
    static IDLE_PROBLEMS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    /// Until when nobody wakes the actor (idle mode, after a hibernation).
    static QUIET_UNTIL: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

fn count_restore(index: usize, n: u64) {
    RESTORE_COVERAGE.with(|c| {
        let mut counts = c.get();
        counts[index] += n;
        c.set(counts);
    });
}

fn count_collected(n: usize) {
    COLLECTED.with(|c| c.set(c.get() + u64::try_from(n).unwrap()));
}

fn trace(msg: &str) {
    if std::env::var_os("WASMKEEP_SIM_TRACE").is_some() {
        eprintln!("[{:?}] {}", madsim::time::Instant::now(), msg);
    }
}

/// What one owner knows: its hold, the database head it has, every
/// position its database holds, the segments since its last snapshot
/// (counted from the restore, as the server does), and when a snapshot
/// that failed is tried again (the server's `Replica::snapshot_due`).
struct Owner {
    held: Held,
    head: SegmentId,
    held_positions: BTreeSet<SegmentId>,
    since_snapshot: u64,
    snapshot_failures: u32,
    snapshot_retry_at: u64,
    snapshot_retry_after: Instant,
}

type Node = LeaseNode<CutWrites, NodeClock>;

/// A node's clock: global time shifted by its skew (`Copy`, as the node
/// driver needs).
#[derive(Clone, Copy)]
struct NodeClock {
    time: GlobalTime,
    skew_ms: i64,
}

impl wasmkeep_cluster::lease::Clock for NodeClock {
    fn now_ms(&self) -> u64 {
        self.time.now().saturating_add_signed(self.skew_ms)
    }
}

/// A periodic snapshot of the owner's database at its head, taken as the
/// server does once `SNAPSHOT_EVERY` segments were applied since the last
/// one (including segments restored, so possibly at the previous owner's
/// head); then garbage collection by `rules.collect`.
async fn snapshot_and_collect(
    node: &Node,
    bucket: &EpBucket,
    deletes: &EpBucket,
    rules: Rules,
    o: &mut Owner,
) {
    if o.since_snapshot < SNAPSHOT_EVERY.max(o.snapshot_retry_at)
        || (o.snapshot_failures > 0 && Instant::now() < o.snapshot_retry_after)
        || o.held_positions.is_empty()
    {
        return;
    }
    let started = Instant::now();
    let at = o.head;
    let key = format!("{PREFIX}{}", snapshot_key(at));
    // Created and acknowledged (ADR 0012, condition 1), or no collection.
    let created = bucket
        .create(&key, encode_positions(&o.held_positions))
        .await;
    match created {
        // There (already, for a conflict): the count starts again, as
        // the server's does.
        Ok(_) | Err(wasmkeep_cluster::lease::BucketError::Conflict) => {
            o.since_snapshot = 0;
            o.snapshot_failures = 0;
            o.snapshot_retry_at = 0;
        }
        // Failed, or unanswered and perhaps landing later: the count
        // stays, and the next try comes once one more segment is there,
        // then eight times as many, up to the interval, and never before
        // the minimum time since this try started.
        Err(_) => {
            let wait = SNAPSHOT_RETRY_GROWTH
                .checked_pow(o.snapshot_failures)
                .map_or(SNAPSHOT_EVERY, |w| w.min(SNAPSHOT_EVERY));
            o.snapshot_failures += 1;
            o.snapshot_retry_at = o.since_snapshot + wait;
            o.snapshot_retry_after = started + SNAPSHOT_RETRY_MIN;
        }
    }
    let created = created.is_ok();
    if !created || !node.may_act(&o.held) || rules.collect == Collect::Off {
        return;
    }
    // Condition 2 is in `collectable`: nothing after a snapshot at the
    // previous owner's head. (Dropping it breaks a restore only in an
    // interleaving this model does not reach within thousands of seeds;
    // `wasmkeep_cluster::replication`'s unit tests script it instead.)
    let owner_generation = o.held.generation;
    let Ok(objects) = bucket.list(PREFIX).await else {
        return;
    };
    let listing = read_listing(objects.iter().map(|(k, _)| k.as_str()));
    let mut gone = collectable(&listing, owner_generation, at);
    if rules.collect == Collect::DropSegmentAtSnapshot
        && !gone.is_empty()
        && let Some(s) = listing.segments.iter().find(|s| s.id == at)
    {
        gone.push(segment_key(s));
    }
    if !gone.is_empty() {
        count_collected(gone.len());
    }
    for key in gone {
        // Condition 3: the hold, before each delete (a batch of one here).
        if !node.may_act(&o.held) {
            return;
        }
        let _ = deletes.delete(&format!("{PREFIX}{key}")).await;
    }
}

/// The owner deletes the actor (ADR 0028), as the server's delete routine
/// does: a reset segment on its head, acknowledged by the same rule as a
/// write; then a snapshot of the empty database at it, and the erase of
/// everything before it (ADR 0012's rule). `false` if the upload failed:
/// the caller gives the actor up.
#[allow(clippy::too_many_arguments)]
async fn delete_actor(
    node: &Rc<Node>,
    bucket: &EpBucket,
    deletes: &EpBucket,
    rules: Rules,
    o: &mut Owner,
    acked: &Mutex<Vec<SegmentId>>,
    resets: &Mutex<Vec<Reset>>,
    rng: &mut Rng,
) -> bool {
    // A reset position in the replicated state represents its durable marker.
    // Snapshots carry that position; later resets replace it. Request indices
    // are immutable bucket order, so older requests cannot overwrite a marker.
    let latest = resets
        .lock()
        .unwrap()
        .iter()
        .enumerate()
        .filter(|(_, r)| o.held_positions.contains(&r.id))
        .max_by_key(|(_, r)| r.id.txid)
        .map(|(i, r)| (i, r.clone()));
    if rules.restores
        && let Some((index, marker)) = &latest
    {
        let carried = marker.restore_marker.map(|id| format!("{id} {id}"));
        let deleted = (marker.restore_marker != Some(marker.request_order))
            .then(|| format!("delete {} {}", marker.id.txid, marker.request_order));
        let request = if rng.chance(40) {
            marker.restore_marker
        } else {
            resets
                .lock()
                .unwrap()
                .iter()
                .filter_map(|r| r.restore_marker)
                .find(|id| *id < marker.request_order)
        };
        if let Some(request) = request {
            let outcome = wasmkeep_cluster::actor_restore::replay(
                carried.as_deref(),
                deleted.as_deref(),
                request,
                &request.to_string(),
            );
            if let Some(outcome) = outcome {
                let before = o.held_positions.clone();
                let ok = ack_by_read(node, bucket, o, acked, resets, *index).await;
                assert!(
                    before.is_subset(&o.held_positions),
                    "replayed or superseded request replaced state"
                );
                if ok {
                    count_restore(if outcome == "done" { 2 } else { 3 }, 1);
                }
                return ok;
            }
        }
    }
    let restoring = rules.restores && !rng.chance(20);
    let move_queued = restoring && rng.chance(35);
    let segment = Segment {
        id: SegmentId {
            generation: o.held.generation,
            txid: o.head.txid + 1,
        },
        parent_generation: o.head.generation,
    };
    let key = format!("{PREFIX}{}", segment_key(&segment));
    // The staged past state keeps the oldest event, replacing everything
    // written since. No history object is edited or erased for a restore.
    let saved: BTreeSet<_> = if restoring {
        o.held_positions.iter().take(1).copied().collect()
    } else {
        BTreeSet::new()
    };
    let at = resets.lock().unwrap().len();
    let request_order = at as u64 + 1;
    let restore_marker = if restoring {
        Some(request_order)
    } else {
        latest.as_ref().and_then(|(_, r)| r.restore_marker)
    };
    resets.lock().unwrap().push(Reset {
        request_order,
        restore_marker,
        id: segment.id,
        removed: o.held_positions.difference(&saved).copied().collect(),
        acked: false,
    });
    record_backup_state(o, segment.id, true);
    let body = if restoring {
        format!(
            "restore {}",
            String::from_utf8(encode_positions(&saved)).unwrap()
        )
        .into_bytes()
    } else {
        RESET.to_vec()
    };
    let uploaded = bucket.create(&key, body).await.is_ok();
    if rules.deletes == Deletes::EraseBeforeAck
        && let Ok(objects) = bucket.list(PREFIX).await
    {
        for (k, _) in objects {
            if k != key {
                count_collected(1);
                let _ = deletes.delete(&k).await;
            }
        }
    }
    if !uploaded {
        trace(&format!(
            "{} delete upload failed {:?}",
            node.id(),
            segment.id
        ));
        return false;
    }
    let may_ack = if rules.ack_on_lease_only {
        node.lease_valid()
    } else {
        node.may_act(&o.held)
    };
    if !rules.ack_within_grant || may_ack {
        trace(&format!("{} acked delete {:?}", node.id(), segment.id));
        acked.lock().unwrap().push(segment.id);
        resets.lock().unwrap()[at].acked = true;
    } else {
        LATE.with(|l| l.set(l.get() + 1));
    }
    o.head = segment.id;
    o.held_positions = saved;
    o.held_positions.insert(segment.id);
    o.since_snapshot = 0;
    o.snapshot_failures = 0;
    o.snapshot_retry_at = 0;
    // A move queued behind the reset releases only after its upload finishes.
    // It can invalidate the detached AfterRestore snapshot's collection grant.
    if move_queued && node.release(&o.held).await {
        count_restore(4, 1);
    }
    if !may_ack || rules.deletes != Deletes::Safe {
        return true;
    }
    if restoring {
        count_restore(0, 1);
    }
    let snapshot = format!("{PREFIX}{}", snapshot_key(segment.id));
    if bucket
        .create(&snapshot, encode_positions(&o.held_positions))
        .await
        .is_err()
        || !node.may_act(&o.held)
    {
        return true;
    }
    let Ok(objects) = bucket.list(PREFIX).await else {
        return true;
    };
    let listing = read_listing(objects.iter().map(|(k, _)| k.as_str()));
    let gone = collectable(&listing, o.held.generation, segment.id);
    if restoring {
        count_restore(1, gone.len() as u64);
    }
    count_collected(gone.len());
    for key in gone {
        if !node.may_act(&o.held) {
            return true;
        }
        let _ = deletes.delete(&format!("{PREFIX}{key}")).await;
    }
    true
}

/// A node that restored delete `resets[at]` acknowledges it as carried out
/// (ADR 0028, a request listed again): after the fence, a one-line upload
/// of this hold's that ends the history, acknowledged by the write rule.
/// `false` if the fence's upload failed: the caller gives the actor up.
async fn ack_by_read(
    node: &Node,
    bucket: &EpBucket,
    o: &mut Owner,
    acked: &Mutex<Vec<SegmentId>>,
    resets: &Mutex<Vec<Reset>>,
    at: usize,
) -> bool {
    let segment = Segment {
        id: SegmentId {
            generation: o.held.generation,
            txid: o.head.txid + 1,
        },
        parent_generation: o.head.generation,
    };
    let key = format!("{PREFIX}{}", segment_key(&segment));
    record_backup_state(o, segment.id, false);
    if bucket.create(&key, b"x".to_vec()).await.is_err() {
        return false;
    }
    o.head = segment.id;
    o.held_positions.insert(segment.id);
    o.since_snapshot += 1;
    if node.may_act(&o.held) {
        acked.lock().unwrap().push(segment.id);
        resets.lock().unwrap()[at].acked = true;
        READ_ACKS.with(|r| r.set(r.get() + 1));
    }
    true
}

/// What the workload and the idle passes of one process share: the
/// actor's mailbox, which runs one of them at a time.
#[derive(Debug, Default)]
struct Mailbox {
    /// The workload holds the actor, or is acquiring or restoring it.
    resident: std::cell::Cell<bool>,
    /// An idle pass runs: the workload waits.
    pass: std::cell::Cell<bool>,
}

/// The owner hibernates in idle mode (ADR 0042, section 2): an idle
/// snapshot at its head, one bounded attempt, if its hold wrote the head
/// and no snapshot is there; then the release. If the release landed, the
/// node runs the idle pass after a delay, on the record's version as the
/// release wrote it, and nobody wakes the actor for a while.
async fn hibernate(
    node: &Rc<Node>,
    bucket: &EpBucket,
    rules: Rules,
    o: &mut Owner,
    rng: &mut Rng,
    mailbox: &Rc<Mailbox>,
    store: &Store,
) {
    let delay_ms = IDLE_PASS_AFTER_MS.0 + rng.below(IDLE_PASS_AFTER_MS.1 - IDLE_PASS_AFTER_MS.0);
    // Mostly idle past the pass; now and then woken before it.
    let quiet_ms = if rng.chance(IDLE_PAST_PASS_PERCENT) {
        delay_ms + IDLE_QUIET_AFTER_PASS_MS
    } else {
        rng.below(delay_ms)
    };
    // `since_snapshot` is 0 when the last snapshot is at the head.
    if o.head.generation == o.held.generation && o.since_snapshot >= 1 && node.may_act(&o.held) {
        let mut body = o.held_positions.clone();
        if rules.idle == Idle::StaleSnapshot {
            body.remove(&o.head);
        }
        let key = format!("{PREFIX}{}", snapshot_key(o.head));
        match bucket.create(&key, encode_positions(&body)).await {
            Ok(_) => {
                count_idle(|c| c.snapshots += 1);
                o.since_snapshot = 0;
            }
            Err(wasmkeep_cluster::lease::BucketError::Conflict) => o.since_snapshot = 0,
            // Unanswered, perhaps landing later: harmless, it is the
            // database at an acknowledged head.
            Err(_) => {}
        }
    }
    let generation = o.held.generation;
    trace(&format!("{} hibernates gen {generation}", node.id()));
    let released = node.release(&o.held).await;
    mailbox.resident.set(false);
    if !released {
        return;
    }
    QUIET_UNTIL.with(|q| {
        let until = Instant::now() + Duration::from_millis(quiet_ms);
        q.set(Some(q.get().map_or(until, |u| u.max(until))));
    });
    RELEASED_BY.with(|p| {
        p.borrow_mut()
            .insert(generation, (node.id().to_owned(), o.head.generation));
    });
    if rules.idle.swept() {
        return;
    }
    // The version the release wrote. The server's release is to return it
    // (slice 5; `Owners::release` drops it today); here it is read back:
    // a record naming nobody at this generation is that write, since every
    // acquisition raises the generation.
    let Ok(Some((body, version))) = bucket.get(RECORD).await else {
        return;
    };
    if !OwnerRecord::decode(&body).is_some_and(|r| r.holder.is_none() && r.generation == generation)
    {
        return;
    }
    madsim::task::spawn_local(idle_pass(
        Rc::clone(node),
        rules,
        Chain {
            generation,
            snapshot_generation: generation,
            passes: 0,
            swept_other: false,
        },
        version.0,
        delay_ms,
        Rc::clone(mailbox),
        Arc::clone(store),
    ));
}

/// Discovery on every simulated node deliberately allows competing sweepers.
/// The single-actor model scales the schedule to 1 s and omits the extra
/// ten-minute holdback; it keeps the window and the exact GET's generation
/// and version. A restart loses this task and starts it afresh.
async fn sweep_records(node: Rc<Node>, rules: Rules, mailbox: Rc<Mailbox>, store: Store) {
    let bucket = EpBucket::connect_with_timeout(WAIT).await;
    let mut skipped = BTreeSet::new();
    loop {
        sleep(Duration::from_millis(1_000)).await;
        if node.lost() {
            return;
        }
        let Ok(records) = bucket.list_versions("owners/").await else {
            continue;
        };
        for (key, etag, _) in records {
            if key != RECORD || skipped.contains(&etag) {
                continue;
            }
            let Ok(Some((body, version))) = bucket.get(&key).await else {
                continue;
            };
            let Some(record) = OwnerRecord::decode(&body) else {
                continue;
            };
            if record.holder.is_some() {
                skipped.insert(etag);
                continue;
            }
            let mut generation = record.generation;
            if matches!(
                rules.idle,
                Idle::SweptWrongGeneration | Idle::SweptWrongGenerationUnguarded
            ) {
                let read_only_head = RELEASED_BY.with(|p| {
                    p.borrow()
                        .get(&record.generation)
                        .filter(|(_, head)| head.checked_add(1) == Some(record.generation))
                        .map(|(_, head)| *head)
                });
                if let Some(head) = read_only_head {
                    generation = head;
                }
            }
            let Ok(objects) = bucket.list(PREFIX).await else {
                continue;
            };
            let listing = read_listing(objects.iter().map(|(key, _)| key.as_str()));
            let gone =
                idle_collectable(&listing, generation).map_or_else(Vec::new, |(_, gone)| gone);
            if gone.is_empty() {
                skipped.insert(etag);
                continue;
            }
            if rules.idle.windowed() {
                let Ok(timed) = bucket.list_versions(PREFIX).await else {
                    continue;
                };
                let now =
                    wasmkeep_cluster::lease::Clock::now_ms(node.clock()).saturating_sub(EPOCH_MS);
                if timed.iter().any(|(key, _, modified)| {
                    key.strip_prefix(PREFIX)
                        .is_some_and(|key| gone.iter().any(|g| g == key))
                        && modified.saturating_add(IDLE_WINDOW_MS + MAX_SKEW_MS) >= now
                }) {
                    continue;
                }
            }
            let other = RELEASED_BY.with(|p| {
                p.borrow()
                    .get(&record.generation)
                    .is_some_and(|(writer, _)| writer != node.id())
            });
            if other {
                count_idle(|c| c.swept_other += 1);
            }
            idle_pass(
                Rc::clone(&node),
                rules,
                Chain {
                    generation,
                    snapshot_generation: generation,
                    passes: 0,
                    swept_other: other,
                },
                version.0,
                0,
                Rc::clone(&mailbox),
                Arc::clone(&store),
            )
            .await;
        }
    }
}

/// Which pass of a chain runs: the released record's generation, the
/// writer's generation it compacts for (the same for a first pass), and
/// the passes before it.
#[derive(Debug, Clone, Copy)]
struct Chain {
    generation: u64,
    snapshot_generation: u64,
    passes: u32,
    /// Discovery provenance, propagated to continuations; never used for selection.
    swept_other: bool,
}

/// The idle pass (ADR 0042, section 3), `delay_ms` after the release of
/// generation `chain.generation` wrote `version`: in the actor's mailbox,
/// a fresh hold taken only if the record is unchanged, the rule for the
/// writer's generation, the deletes, the release. Then it watches for its
/// deletes landing after the hold ended. A pass stopped early queues its
/// continuation once its release landed, on the record it wrote.
async fn idle_pass(
    node: Rc<Node>,
    rules: Rules,
    chain: Chain,
    version: String,
    delay_ms: u64,
    mailbox: Rc<Mailbox>,
    store: Store,
) {
    let generation = chain.generation;
    let continuation = chain.passes > 0;
    // Not drawn from the run's `rng`: existing seeds keep their faults.
    let mut rng = Rng::new(
        generation.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ u64::from(chain.passes) ^ 0x0042_c0de,
    );
    let cap = rng
        .chance(IDLE_PASS_CAPPED_PERCENT)
        .then(|| usize::try_from(1 + rng.below(IDLE_PASS_CAP)).unwrap());
    let bucket = EpBucket::connect_with_timeout(WAIT).await;
    let deletes = EpBucket::connect_with_timeout(DELETE_WAIT).await;
    sleep(Duration::from_millis(delay_ms)).await;
    // Step 1: not when the actor is resident here, nor beside another pass.
    if node.lost() || mailbox.resident.get() || mailbox.pass.get() {
        count_idle(|c| c.skipped += 1);
        return;
    }
    mailbox.pass.set(true);
    count_idle(|c| c.passes += 1);
    if continuation {
        count_idle(|c| c.continuations += 1);
    }
    // Step 2: the record, only if unchanged since the release.
    let taken = if rules.idle == Idle::ChangedRecord {
        node.acquire(RECORD, 1).await
    } else {
        node.acquire_unchanged(RECORD, &version).await
    };
    let hold = match taken {
        Ok(hold) => hold,
        Err(e) => {
            if e == AcquireError::Changed {
                count_idle(|c| c.changed += 1);
                if continuation {
                    count_idle(|c| c.continuations_changed += 1);
                }
            }
            trace(&format!(
                "{} idle pass of gen {generation}: {e:?}",
                node.id()
            ));
            mailbox.pass.set(false);
            return;
        }
    };
    // Match compact_under: an acquired version is not enough when its
    // predecessor generation differs from the queued entry's generation.
    if chain.generation.checked_add(1) != Some(hold.generation)
        && rules.idle != Idle::SweptWrongGenerationUnguarded
    {
        count_idle(|c| {
            c.changed += 1;
            c.generation_rejected += 1;
            if continuation {
                c.continuations_changed += 1;
            }
        });
        node.release(&hold).await;
        mailbox.pass.set(false);
        return;
    }
    let (sent, left) = compact(&node, &bucket, &deletes, rules, chain, &hold, cap).await;
    if continuation && !sent.is_empty() {
        count_idle(|c| c.continuations_deleted += 1);
    }
    // Step 6: the release. Deletes still in flight land after it.
    let mut in_flight: Vec<String> = {
        let s = store.lock().unwrap();
        sent.into_iter().filter(|k| s.contains_key(k)).collect()
    };
    // A stopped pass's release loses its answer on some passes, drawn
    // apart so the other draws of every seed stay as they were: from the
    // pass's generation, its place in the chain and the simulated clock
    // (which differs between seeds where generations do not).
    let answer_lost = left > 0 && {
        let now = madsim::time::TimeHandle::current()
            .now_time()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
        Rng::new(now ^ generation.wrapping_mul(0xD1B5_4A32_D192_ED03) ^ u64::from(chain.passes))
            .chance(IDLE_RELEASE_ANSWER_LOST_PERCENT)
    };
    let released = if answer_lost {
        node.release_answer_lost(&hold).await
    } else {
        node.release(&hold).await
    };
    mailbox.pass.set(false);
    // Not landed now (no answer in time, or one lost): left to the
    // background, as the server does, whose pass keeps its continuation
    // armed until that retry ends, a lapse clearing it (ADR 0042, "As
    // built: a release retried in the background"). Waited for here, then
    // read back like a release that landed: a landed retry, or this
    // release landed with its answer lost (the retry then superseded), is
    // a record naming nobody at the pass's generation.
    let mut retried = false;
    if left > 0 && !released && chain.passes + 1 < IDLE_CHAIN_MAX && !node.lost() {
        count_idle(|c| c.pending_releases += 1);
        let epoch = node.epoch();
        for _ in 0..100 {
            if !node.release_pending(RECORD, hold.generation)
                || node.lost()
                || node.epoch() != epoch
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        retried =
            !node.release_pending(RECORD, hold.generation) && !node.lost() && node.epoch() == epoch;
    }
    // Stopped early: the continuation, on the version this release wrote
    // (read back, as at hibernation: a record naming nobody at the pass's
    // generation is that write).
    if left > 0 && (released || retried) && chain.passes + 1 < IDLE_CHAIN_MAX && !node.lost() {
        count_idle(|c| c.stopped += 1);
        if let Ok(Some((body, version))) = bucket.get(RECORD).await
            && OwnerRecord::decode(&body)
                .is_some_and(|r| r.holder.is_none() && r.generation == hold.generation)
        {
            if retried {
                count_idle(|c| c.continued_after_pending += 1);
            }
            let after = IDLE_CONTINUE_AFTER_MS.0
                + rng.below(IDLE_CONTINUE_AFTER_MS.1 - IDLE_CONTINUE_AFTER_MS.0);
            trace(&format!(
                "{} idle pass of gen {generation} stopped ({left} left): continued as gen {}",
                node.id(),
                hold.generation
            ));
            madsim::task::spawn_local(Box::pin(idle_pass(
                Rc::clone(&node),
                rules,
                Chain {
                    generation: hold.generation,
                    snapshot_generation: chain.snapshot_generation,
                    passes: chain.passes + 1,
                    swept_other: chain.swept_other,
                },
                version.0,
                after,
                Rc::clone(&mailbox),
                Arc::clone(&store),
            )));
        }
    }
    for _ in 0..40 {
        if in_flight.is_empty() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
        let s = store.lock().unwrap();
        let before = in_flight.len();
        in_flight.retain(|k| s.contains_key(k));
        let landed = (before - in_flight.len()) as u64;
        count_idle(|c| c.late_deletes += landed);
    }
}

/// Steps 3 to 5 of the pass under `hold`: list, choose by the rule (or a
/// broken variant) for the chain's writer, check the pass's oracles on
/// its listing, delete while the hold may act, at most `cap` keys (the
/// last ones chosen). Returns the keys it sent deletes for, and how many
/// chosen keys the cap left.
async fn compact(
    node: &Node,
    bucket: &EpBucket,
    deletes: &EpBucket,
    rules: Rules,
    chain: Chain,
    hold: &Held,
    cap: Option<usize>,
) -> (Vec<String>, usize) {
    let generation = chain.snapshot_generation;
    let Ok(objects) = bucket.list(PREFIX).await else {
        return (Vec::new(), 0);
    };
    let listing = read_listing(objects.iter().map(|(k, _)| k.as_str()));
    let chosen = if rules.idle == Idle::AnySnapshotAtHead {
        plan_restore(&listing)
            .ok()
            .map(|p| p.head())
            .filter(|h| *h != EMPTY && listing.snapshots.contains(h))
            .map(|h| (h, collectable(&listing, h.generation, h)))
    } else {
        idle_collectable(&listing, generation)
    };
    trace(&format!(
        "{} idle pass of gen {generation} as gen {}: {:?}",
        node.id(),
        hold.generation,
        chosen.as_ref().map(|(s, gone)| (s, gone.len()))
    ));
    let Some((s, mut gone)) = chosen else {
        count_idle(|c| c.nothing += 1);
        return (Vec::new(), 0);
    };
    match rules.idle {
        Idle::DropSegmentAtP => {
            if let Some(seg) = listing.segments.iter().find(|x| x.id == s) {
                gone.push(segment_key(seg));
            }
        }
        Idle::DropSnapshot => gone.push(snapshot_key(s)),
        Idle::Windowed | Idle::SweptWindowed => {
            // The retention window (ADR 0012): only what was last modified
            // longer than `IDLE_WINDOW_MS` ago on this node's clock, from
            // a listing with times (one more LIST, as the server's
            // `Collector::list` reads `last_modified` from its listing).
            let Ok(timed) = bucket.list_versions(PREFIX).await else {
                return (Vec::new(), 0);
            };
            let now = wasmkeep_cluster::lease::Clock::now_ms(node.clock()).saturating_sub(EPOCH_MS);
            let old: BTreeSet<String> = timed
                .into_iter()
                .filter(|(_, _, modified)| modified.saturating_add(IDLE_WINDOW_MS) <= now)
                .filter_map(|(k, _, _)| k.strip_prefix(PREFIX).map(str::to_owned))
                .collect();
            gone.retain(|k| old.contains(k));
        }
        _ => {}
    }
    // Stopped early: the first keys chosen are left for a continuation
    // (the last ones, where a mutation's extra key is, are sent).
    let left = cap.map_or(0, |cap| gone.len().saturating_sub(cap));
    gone.drain(..left);
    let violations = pass_violations(&objects, &gone, s);
    IDLE_PROBLEMS.with(|p| p.borrow_mut().extend(violations));
    if s.generation != generation && !gone.is_empty() {
        count_idle(|c| c.foreign += 1);
    }
    let mut sent = Vec::new();
    for key in gone {
        // The fresh hold, before each delete (a batch of one here).
        if !node.may_act(hold) {
            break;
        }
        let key = format!("{PREFIX}{key}");
        let _ = deletes.delete(&key).await;
        sent.push(key);
    }
    if !sent.is_empty() {
        count_idle(|c| {
            c.deleted += 1;
            if chain.generation.checked_add(1) != Some(hold.generation) {
                c.took_changed += 1;
            }
            if chain.swept_other {
                c.swept_other_deleted += 1;
            }
        });
    }
    (sent, left)
}

/// One process's life on node leases: until its lease is lost (fenced, or
/// replaced by its own restart), then it exits.
#[allow(clippy::too_many_arguments)]
async fn run_node(
    node: &Rc<Node>,
    bucket: &EpBucket,
    deletes: &EpBucket,
    rules: Rules,
    rng: &mut Rng,
    acked: &Mutex<Vec<SegmentId>>,
    resets: &Mutex<Vec<Reset>>,
    problems: &Mutex<Vec<String>>,
    mailbox: &Rc<Mailbox>,
    store: &Store,
) {
    let deleting = rules.deletes != Deletes::Off;
    let idle = rules.idle != Idle::Off;
    let mut owner: Option<Owner> = None;
    // The generation of the hold given up last (once per hold, as the
    // server's dropped hold sends one release).
    let mut given: Option<u64> = None;
    loop {
        mailbox.resident.set(owner.is_some());
        sleep(Duration::from_millis(100)).await;
        if node.lost() {
            trace(&format!("{} lost the node lease: exits", node.id()));
            return;
        }
        let Some(o) = owner.as_mut() else {
            // Idle mode: nobody wakes the actor for a while after a
            // hibernation, and an event here waits for a pass running in
            // the actor's mailbox.
            if idle && (mailbox.pass.get() || quiet()) {
                continue;
            }
            mailbox.resident.set(true);
            // A parked hold is woken, a new generation (ADR 0024).
            let parked = deleting && node.is_parked(RECORD);
            let taken = if parked {
                node.wake(RECORD, 1).await
            } else {
                node.acquire(RECORD, 1).await
            };
            if parked && taken.is_ok() {
                WAKES.with(|w| w.set(w.get() + 1));
            }
            let held = match taken {
                Ok(held) => held,
                Err(e) => {
                    trace(&format!("{} acquire: {e:?}", node.id()));
                    continue;
                }
            };
            // Restore: list, plan, take the head.
            let Ok(objects) = bucket.list(PREFIX).await else {
                // Production gives the actor up: a later acquisition starts
                // a new generation.
                let _ = node.release(&held).await;
                continue;
            };
            let listing = read_listing(objects.iter().map(|(k, _)| k.as_str()));
            match plan_restore(&listing)
                .map_err(|e| e.to_string())
                .and_then(|plan| restored(&plan, &objects).map(|held| (plan, held)))
            {
                Ok((plan, positions)) => {
                    trace(&format!(
                        "{} gen {} (valid until {:?}) restored to {:?}",
                        node.id(),
                        held.generation,
                        node.valid_until_ms(),
                        plan.head()
                    ));
                    let mut o = Owner {
                        held,
                        head: plan.head(),
                        held_positions: positions,
                        since_snapshot: u64::try_from(plan.segments.len()).unwrap(),
                        snapshot_failures: 0,
                        snapshot_retry_at: 0,
                        snapshot_retry_after: Instant::now(),
                    };
                    // As after the server's first event: a snapshot is due
                    // if enough segments were restored, at the restored
                    // head, whoever wrote it.
                    snapshot_and_collect(node, bucket, deletes, rules, &mut o).await;
                    // Idle mode: a wake that only reads, then hibernates.
                    if idle && rng.chance(READ_ONLY_WAKE_PERCENT) {
                        hibernate(node, bucket, rules, &mut o, rng, mailbox, store).await;
                        continue;
                    }
                    // A delete found carried out by the restore (its
                    // request listed again) is acknowledged only once this
                    // hold's own upload ends the history (the server's
                    // fence). Acknowledging on the read alone is unsafe,
                    // but needs an interleaving this model does not reach
                    // within 20,000 seeds; `wasmkeep_cluster::replication`'s
                    // unit tests script it.
                    let restored_reset = resets.lock().unwrap().iter().position(|r| r.id == o.head);
                    if deleting
                        && let Some(at) = restored_reset
                        && rng.chance(50)
                        && !ack_by_read(node, bucket, &mut o, acked, resets, at).await
                    {
                        let _ = node.release(&o.held).await;
                        continue;
                    }
                    // Acquired (or woken) only to delete it, as an operator
                    // delete of an actor nobody holds, or of a parked room.
                    if deleting
                        && rng.chance(25)
                        && !delete_actor(node, bucket, deletes, rules, &mut o, acked, resets, rng)
                            .await
                    {
                        let _ = node.release(&o.held).await;
                        continue;
                    }
                    owner = Some(o);
                }
                Err(e) => problems
                    .lock()
                    .unwrap()
                    .push(format!("restore failed: {e}")),
            }
            continue;
        };

        // An event after a lapse the lease task has not seen yet: the
        // server's actor finds the hold no longer valid by the lease and
        // drops it, and the hold's release is sent at once, in the
        // background. The bucket applies it at once and answers it a while
        // later, within the client's timeout.
        if rules.lease_cuts
            && given != Some(o.held.generation)
            && node.still_held(&o.held)
            && !node.lease_valid()
        {
            given = Some(o.held.generation);
            trace(&format!(
                "{} gives gen {} up after a lapse",
                node.id(),
                o.held.generation
            ));
            bucket::late_reply_next("REPLACE", RECORD, 150 + rng.below(100));
            let (node, held) = (Rc::clone(node), o.held.clone());
            madsim::task::spawn_local(async move {
                if node.release_outcome(&held).await == Some(Released::Released) {
                    EARLY.with(|e| e.set(e.get() + 1));
                }
            });
            continue;
        }
        if !node.may_act(&o.held) {
            trace(&format!(
                "{} hold gen {} may not act: dropped",
                node.id(),
                o.held.generation
            ));
            owner = None;
            continue;
        }

        // Now and then the owner gives the actor up (hibernation, shutdown).
        // Its previous upload has finished, as in production, where an
        // actor's state (and hold) is dropped only after its last event.
        let mut released = false;
        if rules.releases != Releases::Never && rng.chance(if deleting || idle { 10 } else { 4 }) {
            trace(&format!("releases gen {}", o.held.generation));
            let held = o.held.clone();
            // Half the time it parks instead (a room hibernating with
            // sockets open, ADR 0024): its record keeps naming this node.
            if deleting && rng.chance(50) {
                let parked = node.park(&held).await;
                trace(&format!(
                    "{} parks gen {}: {parked}",
                    node.id(),
                    held.generation
                ));
            } else if idle {
                hibernate(node, bucket, rules, o, rng, mailbox, store).await;
            } else {
                let _ = node.release(&held).await;
            }
            if rules.releases == Releases::AfterUploads {
                owner = None;
                sleep(Duration::from_secs(1)).await;
                continue;
            }
            // AckAfterRelease: work that goes on after the release (an
            // event still running), then one more write, wrongly acked.
            sleep(Duration::from_millis(300)).await;
            released = true;
        }

        // Now and then the owner deletes the actor instead of writing.
        if deleting && !released && rng.chance(6) {
            if !delete_actor(node, bucket, deletes, rules, o, acked, resets, rng).await {
                let held = o.held.clone();
                let _ = node.release(&held).await;
                owner = None;
            }
            continue;
        }

        // One transaction, built on the current head.
        let segment = Segment {
            id: SegmentId {
                generation: o.held.generation,
                txid: o.head.txid + 1,
            },
            parent_generation: o.head.generation,
        };
        let key = format!("{PREFIX}{}", segment_key(&segment));
        record_backup_state(o, segment.id, false);
        if bucket.create(&key, b"x".to_vec()).await.is_err() {
            trace(&format!("{} upload failed {:?}", node.id(), segment.id));
            // Unknown whether it landed: stop, and restore again later.
            // Production gives the actor up and releases at once.
            if rules.releases != Releases::Never {
                let held = o.held.clone();
                let _ = node.release(&held).await;
            }
            owner = None;
            continue;
        }
        // The rule: acknowledge only while the hold may act. The broken
        // variants ask only the node lease: after the hold was released
        // (AckAfterRelease reaches here only then), or ended by a lapse.
        let may_ack = if released || rules.ack_on_lease_only {
            node.lease_valid()
        } else {
            node.may_act(&o.held)
        };
        if !rules.ack_within_grant || may_ack {
            trace(&format!(
                "{} acked {:?} on {:?}",
                node.id(),
                segment.id,
                o.head
            ));
            acked.lock().unwrap().push(segment.id);
        } else {
            trace(&format!(
                "{} landed late {:?} on {:?}",
                node.id(),
                segment.id,
                o.head
            ));
            LATE.with(|l| l.set(l.get() + 1));
        }
        o.head = segment.id;
        o.held_positions.insert(segment.id);
        o.since_snapshot += 1;
        if released {
            owner = None;
            continue;
        }
        // Best effort: a failed snapshot only costs restore time.
        snapshot_and_collect(node, bucket, deletes, rules, o).await;
    }
}

/// The simulation's services for a node.
#[derive(Clone, Copy)]
struct SimEnv(GlobalTime);

impl Env for SimEnv {
    fn global_ms(&self) -> u64 {
        self.0.now()
    }

    async fn sleep_ms(&self, ms: u64) {
        sleep(Duration::from_millis(ms)).await;
    }
}

#[derive(Clone, Copy)]
struct GlobalTime(Instant);

impl GlobalTime {
    fn now(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }
}

struct Outcome {
    restore_coverage: [u64; 5],
    acked: Vec<SegmentId>,
    /// Releases after a lapse the lease task had not seen, that landed.
    early: u64,
    /// Deletes sent (ADR 0028).
    resets: Vec<Reset>,
    /// Wakes of a parked hold.
    wakes: u64,
    /// Deletes acknowledged as found carried out.
    read_acks: u64,
    /// Uploads that succeeded after the uploader's hold ended.
    late: u64,
    /// Objects garbage collection deleted (or sent deletes for).
    collected: u64,
    /// Fences nodes wrote over peers cut off from the bucket.
    fences: u64,
    problems: Vec<String>,
    /// What the idle passes did (ADR 0042).
    idle: IdleCounts,
    /// What the per-pass oracles found.
    idle_problems: Vec<String>,
    exports: usize,
    export_retries: usize,
    store: Store,
}

fn simulate(seed: u64, rules: Rules, duration: Duration) -> Outcome {
    simulate_with_exports(seed, rules, duration, false)
}

fn simulate_with_exports(seed: u64, rules: Rules, duration: Duration, export: bool) -> Outcome {
    simulate_observed(seed, rules, duration, export, None)
}

type Observer = Box<dyn FnMut(&Store, &[SegmentId], &BackupHistory)>;
/// The bucket's contents as an observer sees them.
#[allow(dead_code)]
pub(crate) type ObservedStore = Store;
#[allow(dead_code)]
pub(crate) fn backup_simulation(seed: u64, observer: Observer) {
    simulate_observed(
        seed,
        SAFE_DELETING_COLLECTING,
        Duration::from_secs(90),
        false,
        Some(observer),
    );
}
/// What the idle passes of an observed run did, for `madsim_backup.rs`.
#[allow(dead_code)]
pub(crate) struct IdleObserved {
    pub(crate) swept_other: u64,
    pub(crate) swept_other_deleted: u64,
    /// Passes that sent at least one delete.
    pub(crate) passes_deleted: u64,
    /// Of those, continuations of a pass stopped early.
    pub(crate) continuations_deleted: u64,
    /// The first violation of the replication checks, per pass or final.
    pub(crate) problem: Option<String>,
}
/// Idle compaction (ADR 0042) and nothing else deleting, observed:
/// `windowed` passes delete only what the retention window allows
/// (`Idle::Windowed`), the others ignore it (`Idle::Safe`, which deletes
/// at once).
#[allow(dead_code)]
pub(crate) fn idle_backup_simulation(
    seed: u64,
    windowed: bool,
    duration: Duration,
    observer: Observer,
) -> IdleObserved {
    let rules = Rules {
        idle: if windowed { Idle::Windowed } else { Idle::Safe },
        ..SAFE_IDLE
    };
    let outcome = simulate_observed(seed, rules, duration, false, Some(observer));
    IdleObserved {
        swept_other: outcome.idle.swept_other,
        swept_other_deleted: outcome.idle.swept_other_deleted,
        passes_deleted: outcome.idle.deleted,
        continuations_deleted: outcome.idle.continuations_deleted,
        problem: check(&outcome).err(),
    }
}
/// Bucket-discovered first passes with the same backup reader and oracles.
#[allow(dead_code)]
pub(crate) fn idle_sweep_backup_simulation(seed: u64, observer: Observer) -> IdleObserved {
    let outcome = simulate_observed(
        seed,
        Rules {
            idle: Idle::SweptWindowed,
            ..SAFE_IDLE
        },
        Duration::from_secs(60),
        false,
        Some(observer),
    );
    IdleObserved {
        swept_other: outcome.idle.swept_other,
        swept_other_deleted: outcome.idle.swept_other_deleted,
        passes_deleted: outcome.idle.deleted,
        continuations_deleted: outcome.idle.continuations_deleted,
        problem: check(&outcome).err(),
    }
}

fn simulate_observed(
    seed: u64,
    rules: Rules,
    duration: Duration,
    export: bool,
    mut observer: Option<Observer>,
) -> Outcome {
    RESTORE_COVERAGE.with(|c| c.set([0; 5]));
    BACKUP_HISTORY.with(|h| h.borrow_mut().clear());
    bucket::clear_delays();
    EARLY.with(|e| e.set(0));
    LATE.with(|l| l.set(0));
    COLLECTED.with(|c| c.set(0));
    WAKES.with(|w| w.set(0));
    READ_ACKS.with(|r| r.set(0));
    IDLE.with(|c| *c.borrow_mut() = IdleCounts::default());
    IDLE_PROBLEMS.with(|p| p.borrow_mut().clear());
    RELEASED_BY.with(|p| p.borrow_mut().clear());
    QUIET_UNTIL.with(|q| q.set(None));
    let _ = take_fences();
    let config = LeaseConfig::new(1_000, 500, 200, 300).unwrap();
    let max_skew_ms = MAX_SKEW_MS;
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let acked = Arc::new(Mutex::new(Vec::new()));
    let resets = Arc::new(Mutex::new(Vec::new()));
    let problems = Arc::new(Mutex::new(Vec::new()));
    let store = Store::default();
    let (acked_out, resets_out, problems_out, store_out) = (
        Arc::clone(&acked),
        Arc::clone(&resets),
        Arc::clone(&problems),
        Arc::clone(&store),
    );
    let export_counts = Arc::new(Mutex::new((0usize, 0usize)));
    let export_counts_out = Arc::clone(&export_counts);
    rt.block_on(async move {
        let export_store = Arc::clone(&store);
        let node_store = Arc::clone(&store);
        let mut pending_export: Option<(Plan, Vec<SegmentId>, usize)> = None;
        // Listings with last-modified times, from the same instant as the
        // nodes' global clock, only for the window's passes.
        let _timestamps =
            (rules.idle.windowed() || rules.idle.swept()).then(bucket::reset_modified);
        let handle = Handle::current();
        let time = GlobalTime(Instant::now());
        let mut rng = Rng::new(seed ^ 0x5EED_0007);
        let bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(move || {
                bucket_node_with(
                    Arc::clone(&store),
                    Faults {
                        slow_one_in: 15,
                        late_reply_one_in: if rules.lease_cuts { 25 } else { 0 },
                    },
                )
            })
            .build();
        let mut nodes = Vec::new();
        let cuts: Vec<Arc<AtomicBool>> = (0..3).map(|_| Arc::default()).collect();
        for i in 1..=3u32 {
            let span = max_skew_ms * 2 + 1;
            let skew_ms =
                i64::try_from(rng.below(span)).unwrap() - i64::try_from(max_skew_ms).unwrap();
            let (acked, resets, problems, store) = (
                Arc::clone(&acked),
                Arc::clone(&resets),
                Arc::clone(&problems),
                Arc::clone(&node_store),
            );
            let cut = Arc::clone(&cuts[usize::try_from(i).unwrap() - 1]);
            // Not drawn from `rng`: existing seeds keep their fault schedules.
            let node_seed = seed ^ (u64::from(i) << 40) ^ 0x0E1E_A5E0;
            let node = handle
                .create_node()
                .name(format!("n{i}"))
                .ip(format!("10.0.1.{i}").parse().unwrap())
                .init(move || {
                    let (acked, resets, problems, store) = (
                        Arc::clone(&acked),
                        Arc::clone(&resets),
                        Arc::clone(&problems),
                        Arc::clone(&store),
                    );
                    let cut = Arc::clone(&cut);
                    async move {
                        // A new process each start (and restart): its own
                        // instance, through the start check.
                        let clock = NodeClock { time, skew_ms };
                        let (node, lease_task) = loop {
                            let instance = format!("{:08x}", madsim::rand::random::<u32>());
                            // Lease writes and peers' reads bounded as the
                            // server bounds a lease write (a third of ttl minus
                            // safety); records and uploads wait longer.
                            let attempt =
                                Duration::from_millis((config.ttl_ms() - config.safety_ms()) / 3);
                            let setup = NodeSetup {
                                id: format!("n{i}"),
                                peers: (1..=3u32)
                                    .filter(|&p| p != i)
                                    .map(|p| format!("n{p}"))
                                    .collect(),
                                nodes_prefix: NODES.to_owned(),
                                config,
                                attempt_ms: u64::try_from(attempt.as_millis()).unwrap(),
                                breaks: Breaks {
                                    release_before_stop: rules.act_until_answered,
                                    act_on_cell_only: rules.act_until_answered,
                                    ..Breaks::default()
                                },
                            };
                            // With lease cuts, the workload's records (its
                            // acquisitions and releases) wait a lease attempt,
                            // as the server's foreground releases do.
                            let records = if rules.lease_cuts { attempt } else { WAIT };
                            let buckets = NodeBuckets {
                                lease: CutWrites {
                                    inner: EpBucket::connect_with_timeout(attempt).await,
                                    cut: Arc::clone(&cut),
                                },
                                task_records: CutWrites::uncut(
                                    EpBucket::connect_with_timeout(WAIT).await,
                                ),
                                peers: CutWrites::uncut(
                                    EpBucket::connect_with_timeout(attempt).await,
                                ),
                                records: CutWrites::uncut(
                                    EpBucket::connect_with_timeout(records).await,
                                ),
                            };
                            match LeaseNode::try_start(
                                setup,
                                &instance,
                                clock,
                                buckets,
                                format!("n{i}\n").into_bytes(),
                                &SimEnv(time),
                            )
                            .await
                            {
                                Some(started) => break started,
                                // The start found this instance's own lease ended: the
                                // process exits, and the next one has a new instance.
                                None => madsim::time::sleep(Duration::from_millis(200)).await,
                            }
                        };
                        // The lease on a task of its own, as in the server:
                        // it dies with the node.
                        madsim::task::spawn_local(lease_task.run(SimEnv(time)));
                        let node = Rc::new(node);
                        // With lease cuts, uploads wait a second: a slow or
                        // late-answered one is given up and may land later.
                        let uploads = if rules.lease_cuts { DELETE_WAIT } else { WAIT };
                        let bucket = EpBucket::connect_with_timeout(uploads).await;
                        let deletes = EpBucket::connect_with_timeout(DELETE_WAIT).await;
                        let mut rng = Rng::new(node_seed);
                        let mailbox = Rc::new(Mailbox::default());
                        if rules.idle.swept() {
                            madsim::task::spawn_local(sweep_records(
                                Rc::clone(&node),
                                rules,
                                Rc::clone(&mailbox),
                                Arc::clone(&store),
                            ));
                        }
                        run_node(
                            &node, &bucket, &deletes, rules, &mut rng, &acked, &resets, &problems,
                            &mailbox, &store,
                        )
                        .await;
                    }
                })
                .build();
            nodes.push(node.id());
        }

        let net = NetSim::current();
        // Lease cuts on a schedule of their own: `rng`'s draws, and so the
        // other faults of a seed, are the same with or without them.
        let mut cut_rng = Rng::new(seed ^ 0x0C07_1EA5);
        let mut cut_until: [u64; 3] = [0; 3];
        let mut held: Vec<(usize, u64)> = Vec::new();
        let mut crashed: Vec<(usize, u64)> = Vec::new();
        let steps = u64::try_from(duration.as_millis()).unwrap() / 50;
        for step in 1..=steps {
            sleep(Duration::from_millis(50)).await;
            let at = step * 50;
            if let Some(observer) = &mut observer {
                BACKUP_HISTORY
                    .with(|h| observer(&export_store, &acked.lock().unwrap(), &h.borrow()));
            }
            // ADR 0033: an observer with no node lease or hold lists, then
            // fetches later while writers, kills and collection keep running.
            // The model checks positions; real LTX verification is covered
            // by the server's export fixtures and cluster tests.
            if export && step % 2 == 0 {
                let objects: Vec<(String, String)> = export_store
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(k, (body, _))| (k.clone(), String::from_utf8_lossy(body).into_owned()))
                    .collect();
                let mut attempts = 0;
                if let Some((plan, before, tried)) = pending_export.take() {
                    let complete = plan
                        .segments
                        .iter()
                        .all(|id| !segment_key_of(*id, &objects).is_empty());
                    if let Ok(found) = restored(&plan, &objects).and_then(|found| {
                        if complete {
                            Ok(found)
                        } else {
                            Err("collected segment".into())
                        }
                    }) {
                        if let Some(lost) = before.iter().find(|id| !found.contains(id)) {
                            problems
                                .lock()
                                .unwrap()
                                .push(format!("lease-free export lost acknowledged {lost:?}"));
                        }
                        export_counts.lock().unwrap().0 += 1;
                    } else {
                        attempts = tried + 1;
                        export_counts.lock().unwrap().1 += 1;
                    }
                }
                if attempts < 8 {
                    let listing = read_listing(objects.iter().map(|(key, _)| key.as_str()));
                    if let Ok(plan) = plan_restore(&listing) {
                        pending_export = Some((plan, acked.lock().unwrap().clone(), attempts));
                    }
                }
            }
            if rules.lease_cuts {
                // One node's lease writes refused for 0.3 to 1.6 s: past
                // 800 ms its lease runs out, and it is seldom fenced (ttl
                // plus grace is 1.5 s; a fenced process exits here, and
                // only a crash restarts its node).
                for (n, cut) in cuts.iter().enumerate() {
                    if cut.load(Ordering::SeqCst) && cut_until[n] <= at {
                        cut.store(false, Ordering::SeqCst);
                    }
                }
                if cut_rng.below(20) == 0 {
                    let n = usize::try_from(cut_rng.below(3)).unwrap();
                    if !cuts[n].load(Ordering::SeqCst) {
                        cuts[n].store(true, Ordering::SeqCst);
                        cut_until[n] = at + 300 + cut_rng.below(1_300);
                    }
                }
            }
            let i = usize::try_from(rng.below(3)).unwrap();
            // Faults at the node-lease simulation's rates, half the old
            // ones: a restarted process now spends ttl plus grace in its
            // start check before it may act, and a takeover waits for a
            // release, a restart or a fence (ADR 0020), so at the old rates
            // nodes would mostly be restarting or cut off.
            match rng.below(40) {
                // Hold the node's traffic to the bucket, deliver it late
                // (with lease cuts a fourth as often: the cuts take a
                // node's lease, and a node held off the bucket would mostly
                // miss the hand-overs they make).
                d @ 0..=3 if !rules.lease_cuts || d == 0 => {
                    net.clog_link(nodes[i], bucket.id());
                    net.clog_link(bucket.id(), nodes[i]);
                    // Up to 6 s, mostly longer than a lease's validity and
                    // the fence watch (a lease period plus a lease write's
                    // bound): a cut-off node is fenced and its actor taken
                    // while its own upload is still held (an upload held
                    // past the client's 3 s fails instead). With up to
                    // 2.5 s, as before ADR 0020, every variant is still
                    // caught, later (late uploads at seed 86, not 0).
                    held.push((i, at + 200 + rng.below(5_800)));
                }
                4 if !crashed.iter().any(|(n, _)| *n == i) => {
                    handle.kill(nodes[i]);
                    crashed.push((i, at + 300 + rng.below(1_500)));
                }
                _ => {}
            }
            held.retain(|(n, t)| {
                if *t <= at {
                    net.unclog_link(nodes[*n], bucket.id());
                    net.unclog_link(bucket.id(), nodes[*n]);
                    false
                } else {
                    true
                }
            });
            crashed.retain(|(n, t)| {
                if *t <= at {
                    handle.restart(nodes[*n]);
                    false
                } else {
                    true
                }
            });
        }
        // Let held traffic land: late uploads are the point.
        for (n, _) in held {
            net.unclog_link(nodes[n], bucket.id());
            net.unclog_link(bucket.id(), nodes[n]);
        }
        sleep(Duration::from_secs(3)).await;
    });
    let (exports, export_retries) = *export_counts_out.lock().unwrap();
    Outcome {
        restore_coverage: RESTORE_COVERAGE.with(std::cell::Cell::get),
        acked: acked_out.lock().unwrap().clone(),
        early: EARLY.with(std::cell::Cell::get),
        resets: resets_out.lock().unwrap().clone(),
        wakes: WAKES.with(std::cell::Cell::get),
        read_acks: READ_ACKS.with(std::cell::Cell::get),
        late: LATE.with(std::cell::Cell::get),
        collected: COLLECTED.with(std::cell::Cell::get),
        fences: take_fences(),
        problems: problems_out.lock().unwrap().clone(),
        idle: IDLE.with(|c| *c.borrow()),
        idle_problems: IDLE_PROBLEMS.with(|p| p.borrow().clone()),
        store: store_out,
        exports,
        export_retries,
    }
}

/// Restores the final bucket state and checks it; `Err` describes a
/// violation.
fn check(outcome: &Outcome) -> Result<usize, String> {
    if let Some(p) = outcome.problems.first() {
        return Err(p.clone());
    }
    if let Some(p) = outcome.idle_problems.first() {
        return Err(p.clone());
    }
    check_final(outcome)
}

/// The final checks alone: the bucket restored once more.
fn check_final(outcome: &Outcome) -> Result<usize, String> {
    let store = outcome.store.lock().unwrap();
    let objects: Vec<(String, String)> = store
        .iter()
        .map(|(k, (b, _))| (k.clone(), String::from_utf8_lossy(b).into_owned()))
        .collect();
    let listing = read_listing(objects.iter().map(|(k, _)| k.as_str()));
    let plan = plan_restore(&listing).map_err(|e| format!("final restore: {e}"))?;
    let restored = restored(&plan, &objects)?;
    // The deletes on the final chain: those restored, then those an
    // earlier one on it removed (ADR 0028). What they removed may be
    // missing; nothing else acknowledged may.
    let mut on_chain: BTreeSet<SegmentId> = outcome
        .resets
        .iter()
        .filter(|r| restored.contains(&r.id))
        .map(|r| r.id)
        .collect();
    loop {
        let more: Vec<SegmentId> = outcome
            .resets
            .iter()
            .filter(|r| on_chain.contains(&r.id))
            .flat_map(|r| {
                outcome
                    .resets
                    .iter()
                    .filter(|d| r.removed.contains(&d.id) && !on_chain.contains(&d.id))
                    .map(|d| d.id)
            })
            .collect();
        if more.is_empty() {
            break;
        }
        on_chain.extend(more);
    }
    let gone: BTreeSet<SegmentId> = outcome
        .resets
        .iter()
        .filter(|r| on_chain.contains(&r.id))
        .flat_map(|r| r.removed.iter().copied())
        .collect();
    // Never resurrected: nothing an acknowledged delete removed is back.
    for r in outcome.resets.iter().filter(|r| r.acked) {
        if let Some(back) = r.removed.iter().find(|p| restored.contains(p)) {
            return Err(format!(
                "deleted data came back: {back:?}, removed by the acknowledged delete {:?} \
                 (restored to {:?})",
                r.id,
                plan.head()
            ));
        }
    }
    for id in &outcome.acked {
        if !restored.contains(id) && !gone.contains(id) {
            let what = if outcome.resets.iter().any(|r| r.id == *id) {
                "delete (what it removed may be back)"
            } else {
                "write"
            };
            return Err(format!(
                "acknowledged {what} {id:?} lost (restored to {:?})",
                plan.head()
            ));
        }
    }
    if let Some(newest) = outcome.acked.iter().map(|id| id.generation).max()
        && plan.head().generation < newest
    {
        return Err(format!(
            "restored to {:?}, older than generation {newest}'s acknowledged writes",
            plan.head()
        ));
    }
    Ok(outcome.acked.len())
}

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

#[test]
fn acknowledged_writes_survive_every_handover() {
    let (mut acked, mut generations, mut late, mut fences) = (0, 0, 0, 0);
    let only: Option<u64> = std::env::var("WASMKEEP_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok());
    let seeds_run = if only.is_some() { 1 } else { seeds() };
    for seed in only.map_or(0..seeds(), |s| s..s + 1) {
        let outcome = simulate(seed, SAFE, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        late += outcome.late;
        fences += outcome.fences;
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
    }
    // Guard against a vacuous pass: the runs must contain the cases the
    // rule is about (ownership changing hands, uploads landing late).
    assert!(
        acked > seeds_run * 10,
        "too few writes to mean anything ({acked})"
    );
    assert!(
        generations > seeds_run * 3,
        "ownership rarely changed ({generations})"
    );
    assert!(
        only.is_some() || late > seeds_run / 10,
        "uploads rarely landed after their hold ended ({late})"
    );
    // Takeovers by fence happened, not only releases and restarts.
    assert!(
        only.is_some() || fences > seeds_run,
        "nodes rarely fenced a cut-off peer ({fences})"
    );
    eprintln!(
        "replication: {seeds_run} seeds x 30 s: {acked} acknowledged writes, all restored; \
         {generations} generations; {late} uploads landed after their hold ended; \
         {fences} fences"
    );
}

/// Each safety rule is necessary: drop it and some seed loses data.
fn caught(rules: Rules) -> u64 {
    let seed = (0..seeds())
        .find(|&s| check(&simulate(s, rules, Duration::from_secs(30))).is_err())
        .unwrap_or_else(|| panic!("{rules:?}: no violation within the seed budget"));
    let a = check(&simulate(seed, rules, Duration::from_secs(30)));
    let b = check(&simulate(seed, rules, Duration::from_secs(30)));
    assert_eq!(a, b, "seed {seed} did not reproduce");
    seed
}

#[test]
fn acknowledging_late_uploads_is_caught() {
    let seed = caught(Rules {
        ack_within_grant: false,
        ..SAFE
    });
    eprintln!("replication: acking late uploads caught at seed {seed}");
}

#[test]
fn acknowledged_writes_survive_releases() {
    // Owners also release the lease (hibernation, shutdown, failed
    // uploads), so the next owner may take over long before the lease would
    // have run out.
    let mut acked = 0;
    for seed in 0..seeds() {
        let outcome = simulate(seed, SAFE_RELEASING, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
    }
    assert!(
        acked > seeds() * 10,
        "too few writes to mean anything ({acked})"
    );
    eprintln!(
        "replication with releases: {} seeds x 30 s: {acked} acknowledged writes, all restored",
        seeds()
    );
}

/// ADR 0020, section 1 (amended 2026-11-14): lease writes cut, other
/// writes landing. A hold an event gives up after a lapse the lease task
/// has not seen is released at once, and the next owner restores without
/// a fence, while the old owner's uploads, slow or answered late, may
/// still land: no acknowledged write is lost, and no late segment of an
/// older owner is restored over a newer owner's history.
#[test]
fn acknowledged_writes_survive_lease_write_cuts() {
    let (mut acked, mut early, mut late, mut generations) = (0, 0, 0, 0);
    for seed in 0..seeds() {
        let outcome = simulate(seed, SAFE_CUT, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        early += outcome.early;
        late += outcome.late;
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
    }
    eprintln!(
        "replication with lease cuts: {} seeds x 30 s: {acked} acknowledged writes, all \
         restored; {early} releases after a lapse landed; {late} uploads landed after their \
         hold ended; {generations} generations",
        seeds()
    );
    assert!(
        acked > seeds() * 10,
        "too few writes to mean anything ({acked})"
    );
    assert!(
        early >= (seeds() / 2).max(1),
        "releases after a lapse rarely landed ({early})"
    );
    assert!(
        late > seeds() / 10,
        "uploads rarely landed after their hold ended ({late})"
    );
}

/// With lease cuts, a hold that keeps acting on its cell alone until its
/// release is answered acknowledges writes the next owner, which took the
/// record once the release landed, never restored: caught on a fortieth
/// of the seeds at least. About a tenth with renewals a third of the ttl
/// after each send (202 of 2,000, 30 of 200); since renewals follow the
/// last acknowledged write and a failed one is tried again soon (ADR 0020,
/// amendment of 2026-11-27), fewer cuts end in a lapse: 109 of 2,000, 7 of
/// 200.
#[test]
fn acting_until_a_release_after_a_lapse_is_answered_is_caught() {
    let rules = Rules {
        act_until_answered: true,
        ..SAFE_CUT
    };
    let (mut caught, mut first) = (0u64, None);
    for seed in 0..seeds() {
        if check(&simulate(seed, rules, Duration::from_secs(30))).is_err() {
            caught += 1;
            first.get_or_insert(seed);
        }
    }
    eprintln!(
        "replication: acting until a release after a lapse is answered caught on {} of {} \
         seeds, first {:?}",
        caught,
        seeds(),
        first
    );
    let floor = (seeds() / 40).max(1);
    assert!(caught >= floor, "caught on {caught} seeds, want {floor}");
}

#[test]
fn acknowledging_after_releasing_is_caught() {
    let seed = caught(Rules {
        releases: Releases::AckAfterRelease,
        ..SAFE
    });
    eprintln!("replication: acking after a release caught at seed {seed}");
}

#[test]
fn acknowledging_after_a_lapse_ended_the_hold_is_caught() {
    // ADR 0020: a lapse of the node lease ends every hold, into the pending
    // releases; once one lands another node may take the actor. A node that
    // goes on acknowledging because its lease is valid again, ignoring that
    // its hold ended, acknowledges writes the next owner never sees.
    let seed = caught(Rules {
        ack_on_lease_only: true,
        releases: Releases::AfterUploads,
        ..SAFE
    });
    eprintln!("replication: acking after a lapse ended the hold caught at seed {seed}");
}

#[test]
fn acknowledged_writes_survive_garbage_collection() {
    // ADR 0012: owners collect history after their snapshots, with
    // releases, late uploads and late deletes.
    let (mut acked, mut collected) = (0, 0);
    for seed in 0..seeds() {
        let outcome = simulate(seed, SAFE_COLLECTING, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        collected += outcome.collected;
    }
    assert!(
        acked > seeds() * 10,
        "too few writes to mean anything ({acked})"
    );
    assert!(
        collected > seeds() * 10,
        "collection rarely deleted anything ({collected})"
    );
    eprintln!(
        "replication with collection: {} seeds x 30 s: {acked} acknowledged writes, all \
         restored; {collected} objects collected",
        seeds()
    );
}

#[test]
fn collecting_the_segment_under_the_snapshot_is_caught() {
    let seed = caught(Rules {
        collect: Collect::DropSegmentAtSnapshot,
        ..SAFE_COLLECTING
    });
    eprintln!("replication: collecting the segment at the snapshot caught at seed {seed}");
}

/// Deletes (ADR 0028) among takeovers, restores, releases and parked holds
/// woken by their node: acknowledged writes survive unless a delete on the
/// final chain removed them, and nothing an acknowledged delete removed
/// comes back.
fn deletes_hold(rules: Rules, what: &str) {
    let (mut acked, mut deletes, mut wakes, mut generations, mut read_acks) = (0, 0, 0, 0, 0);
    for seed in 0..seeds() {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        deletes += u64::try_from(outcome.resets.iter().filter(|r| r.acked).count()).unwrap();
        wakes += outcome.wakes;
        read_acks += outcome.read_acks;
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
    }
    assert!(acked > seeds() * 10, "too few writes ({acked})");
    assert!(
        deletes > seeds(),
        "too few acknowledged deletes ({deletes})"
    );
    assert!(wakes > seeds() / 4, "parked holds rarely woken ({wakes})");
    assert!(
        read_acks > seeds() / 4,
        "deletes rarely acknowledged on a restore ({read_acks})"
    );
    assert!(
        generations > seeds() * 3,
        "ownership rarely changed ({generations})"
    );
    eprintln!(
        "replication {what}: {} seeds x 30 s: {acked} acknowledged writes and {deletes} \
         acknowledged deletes ({read_acks} found carried out by a restore), none lost, \
         nothing deleted back; {wakes} wakes",
        seeds()
    );
}

#[test]
fn deletes_never_bring_data_back() {
    deletes_hold(SAFE_DELETING, "with deletes");
}

#[test]
fn deletes_with_collection_never_bring_data_back() {
    deletes_hold(SAFE_DELETING_COLLECTING, "with deletes and collection");
}

#[test]
fn a_delete_acked_after_its_hold_ended_can_bring_data_back() {
    // A delete acknowledged because the node lease is valid, though a lapse
    // ended the hold: another node may have taken the actor without it.
    let rules = Rules {
        ack_on_lease_only: true,
        ..SAFE_DELETING
    };
    let seed = (0..seeds())
        .find(|&s| {
            check(&simulate(s, rules, Duration::from_secs(30)))
                .is_err_and(|e| e.contains("deleted data came back"))
        })
        .unwrap_or_else(|| panic!("no resurrection within the seed budget"));
    let again = check(&simulate(seed, rules, Duration::from_secs(30)));
    assert!(again.is_err(), "seed {seed} did not reproduce");
    eprintln!("replication: a delete acked after its hold ended came back at seed {seed}");
}

#[test]
fn erasing_before_the_delete_is_acked_loses_writes() {
    let seed = caught(Rules {
        deletes: Deletes::EraseBeforeAck,
        ..SAFE_DELETING
    });
    eprintln!("replication: erasing before the delete is acked caught at seed {seed}");
}

/// A read-only observer has no ownership machinery. Its delayed reads either
/// replan on collection or contain all writes acknowledged before its listing.
#[test]
fn lease_free_exports_during_writes_kills_and_collection_keep_acknowledged_positions() {
    let (mut exports, mut retries) = (0, 0);
    for seed in 0..seeds() {
        let outcome = simulate_with_exports(seed, SAFE_COLLECTING, Duration::from_secs(30), true);
        if let Err(error) = check(&outcome) {
            panic!("seed {seed}: {error}");
        }
        exports += outcome.exports;
        retries += outcome.export_retries;
    }
    assert!(
        exports > seeds() as usize * 10,
        "too few exports: {exports}"
    );
    assert!(retries > 0, "collection never invalidated an export");
    eprintln!(
        "lease-free exports: {exports} verified, {retries} collection retries across {} seeds",
        seeds()
    );
}

#[test]
fn actor_restore_is_a_new_write_and_never_resurrects_replaced_events() {
    deletes_hold(
        Rules {
            restores: true,
            ..SAFE_DELETING_COLLECTING
        },
        "with historical replacements",
    );
}

fn restore_coverage() -> [u64; 5] {
    let mut counts = [0; 5];
    for seed in 0..seeds() {
        let out = simulate(
            seed,
            Rules {
                restores: true,
                ..SAFE_DELETING_COLLECTING
            },
            Duration::from_secs(30),
        );
        check(&out).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for (total, n) in counts.iter_mut().zip(out.restore_coverage) {
            *total += n;
        }
    }
    counts
}

#[test]
fn actor_restore_after_restore_snapshot_and_collection_are_exercised() {
    let c = restore_coverage();
    assert!(
        c[0] > seeds() / 2 && c[1] > seeds() / 2,
        "no AfterRestore snapshot/collection: {c:?}"
    );
}

#[test]
fn actor_restore_marker_replay_and_supersession_are_exercised() {
    let c = restore_coverage();
    assert!(
        c[2] > seeds() / 4 && c[3] > seeds() / 4,
        "no marker replay/supersession: {c:?}"
    );
}

#[test]
fn actor_restore_racing_a_move_is_exercised() {
    let c = restore_coverage();
    assert!(c[4] > seeds() / 4, "no restore/move races: {c:?}");
}

/// Whether this file runs as its own test binary: `madsim_backup.rs`
/// includes it as a module, which runs its tests there too. The idle
/// compaction tests (ADR 0042) run here only.
fn own_binary() -> bool {
    module_path!() == "madsim_replication"
}

/// Idle compaction among takeovers, late uploads and late deletes: every
/// seed passes every check, per pass and final. Returns the counts.
fn idle_holds(rules: Rules, what: &str) -> IdleCounts {
    let (mut acked, mut generations, mut t) = (0, 0, IdleCounts::default());
    for seed in 0..seeds() {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        match check(&outcome) {
            Ok(n) => acked += u64::try_from(n).unwrap(),
            Err(v) => panic!("seed {seed}: {v}"),
        }
        generations += outcome
            .acked
            .iter()
            .map(|id| id.generation)
            .max()
            .unwrap_or(0);
        let c = outcome.idle;
        t.swept_other += c.swept_other;
        t.swept_other_deleted += c.swept_other_deleted;
        t.generation_rejected += c.generation_rejected;
        t.snapshots += c.snapshots;
        t.passes += c.passes;
        t.skipped += c.skipped;
        t.deleted += c.deleted;
        t.changed += c.changed;
        t.nothing += c.nothing;
        t.took_changed += c.took_changed;
        t.late_deletes += c.late_deletes;
        t.compared_without_snapshot += c.compared_without_snapshot;
        t.stopped += c.stopped;
        t.continuations += c.continuations;
        t.continuations_deleted += c.continuations_deleted;
        t.continuations_changed += c.continuations_changed;
        t.pending_releases += c.pending_releases;
        t.continued_after_pending += c.continued_after_pending;
    }
    eprintln!(
        "replication {what}: {} seeds x 30 s: {acked} acknowledged writes, all restored; \
         {generations} generations; {} idle snapshots; {} passes ({} more skipped): {} deleted, {} dropped for a \
         changed record, {} found nothing, {} took a changed record and deleted; {} deletes \
         landed after their hold ended; {} restores compared without the snapshot; {} passes \
         stopped early: {} continuations, {} deleted, {} dropped for a changed record; {} \
         releases of a stopped pass left to the background, {} continued after their retry",
        seeds(),
        t.snapshots,
        t.passes,
        t.skipped,
        t.deleted,
        t.changed,
        t.nothing,
        t.took_changed,
        t.late_deletes,
        t.compared_without_snapshot,
        t.stopped,
        t.continuations,
        t.continuations_deleted,
        t.continuations_changed,
        t.pending_releases,
        t.continued_after_pending
    );
    assert!(acked > seeds() * 10, "too few writes ({acked})");
    assert!(
        generations > seeds() * 3,
        "ownership rarely changed ({generations})"
    );
    t
}

/// ADR 0042: owners that hibernate take an idle snapshot, and the passes
/// compact under a fresh hold. Non-vacuous: idle snapshots were taken,
/// passes deleted, passes were dropped for a changed record, and deletes
/// landed after their pass's hold ended.
#[test]
fn idle_compaction_keeps_every_acknowledged_write() {
    if !own_binary() {
        return;
    }
    let c = idle_holds(SAFE_IDLE, "with idle compaction");
    assert!(c.snapshots > 0, "no idle snapshot: {c:?}");
    assert!(c.deleted > 0, "no pass deleted anything: {c:?}");
    assert!(c.changed > 0, "no pass found the record changed: {c:?}");
    assert!(c.late_deletes > 0, "no delete landed after its hold: {c:?}");
    assert!(
        c.compared_without_snapshot > 0,
        "the restore was never compared without the snapshot: {c:?}"
    );
    // Passes stopped early and continued: some continuations deleted,
    // some found the record changed by a wake in between.
    assert!(
        c.continuations_deleted > 0,
        "no continuation deleted: {c:?}"
    );
    assert!(
        c.continuations_changed > 0,
        "no continuation found the record changed: {c:?}"
    );
    // Releases whose answer was lost, retried in the background, and the
    // chain continued from the record read back.
    assert!(
        c.continued_after_pending > 0,
        "no chain continued after a release left to the background: {c:?}"
    );
}

/// The same beside ADR 0012's collection after periodic snapshots.
#[test]
fn idle_compaction_beside_collection_keeps_every_acknowledged_write() {
    if !own_binary() {
        return;
    }
    let c = idle_holds(
        Rules {
            collect: Collect::Safe,
            ..SAFE_IDLE
        },
        "with idle compaction and collection",
    );
    assert!(c.deleted > 0, "no pass deleted anything: {c:?}");
}

/// The first seed within the budget whose run `fails`, run twice to show
/// it reproduces.
fn first_seed(rules: Rules, fails: impl Fn(&Outcome) -> bool) -> Option<u64> {
    first_seed_within(seeds(), rules, fails)
}

/// [`first_seed`] within `budget` seeds.
fn first_seed_within(budget: u64, rules: Rules, fails: impl Fn(&Outcome) -> bool) -> Option<u64> {
    let seed = (0..budget).find(|&s| fails(&simulate(s, rules, Duration::from_secs(30))))?;
    assert!(
        fails(&simulate(seed, rules, Duration::from_secs(30))),
        "seed {seed} did not reproduce"
    );
    Some(seed)
}

fn idle_problem(outcome: &Outcome, oracle: &str) -> bool {
    outcome.idle_problems.iter().any(|p| p.contains(oracle))
}

fn final_failure(outcome: &Outcome, what: &str) -> bool {
    check_final(outcome).is_err_and(|e| e.contains(what))
}

/// Each oracle catches a mutation: dropping the segment at `P` moves the
/// head object; deleting `S` leaves a gap, and the final re-plan fails
/// with `Missing`; an idle snapshot missing its head's position changes
/// the restore, and an acknowledged write is lost.
#[test]
fn each_idle_oracle_catches_a_mutation() {
    if !own_binary() {
        return;
    }
    type Fails<'a> = &'a dyn Fn(&Outcome) -> bool;
    let with = |idle| Rules { idle, ..SAFE_IDLE };
    let cases: [(&str, Idle, Fails); 5] = [
        ("head unchanged", Idle::DropSegmentAtP, &|o| {
            idle_problem(o, "head moved")
        }),
        ("no gap", Idle::DropSnapshot, &|o| {
            idle_problem(o, "gap after")
        }),
        ("final re-plan never Missing", Idle::DropSnapshot, &|o| {
            final_failure(o, "is missing")
        }),
        ("restore identical", Idle::StaleSnapshot, &|o| {
            idle_problem(o, "restore differs")
        }),
        (
            "every acknowledged write restored",
            Idle::StaleSnapshot,
            &|o| final_failure(o, "lost"),
        ),
    ];
    for (oracle, idle, fails) in cases {
        let seed = first_seed(with(idle), fails)
            .unwrap_or_else(|| panic!("{oracle}: {idle:?} not caught within the seed budget"));
        eprintln!("replication idle: oracle '{oracle}' caught {idle:?} at seed {seed}");
    }
}

/// Deleting the segment at `P` too: the head object moves at every pass
/// that deletes (the per-pass oracle), and a late segment of an earlier
/// generation can then become a head whose parent is gone.
#[test]
fn an_idle_pass_deleting_the_segment_at_p_is_caught() {
    if !own_binary() {
        return;
    }
    let rules = Rules {
        idle: Idle::DropSegmentAtP,
        ..SAFE_IDLE
    };
    let seed = first_seed(rules, |o| check(o).is_err())
        .unwrap_or_else(|| panic!("no violation within the seed budget"));
    eprintln!("replication idle: deleting the segment at P caught at seed {seed}");
}

/// Deleting the segment at `P` too breaks a restore, not only the per-pass
/// oracle: a late segment of an earlier generation becomes a head whose
/// parent is gone.
#[test]
fn an_idle_pass_deleting_the_segment_at_p_breaks_a_restore() {
    if !own_binary() {
        return;
    }
    let rules = Rules {
        idle: Idle::DropSegmentAtP,
        ..SAFE_IDLE
    };
    // Rarer (14 seeds in 2,000 when this was written): at least 1,000
    // seeds, however small the budget; it stops at the first.
    let seed = first_seed_within(seeds().max(1_000), rules, |o| {
        final_failure(o, "is missing")
    })
    .unwrap_or_else(|| panic!("no Missing within the seed budget"));
    eprintln!("replication idle: deleting the segment at P fails a restore at seed {seed}");
}

/// Compacting from any snapshot at the head, ignoring the released
/// generation, takes a snapshot of another generation on some passes
/// (one a read-only wake uploaded at a previous owner's head). Breaking
/// a restore then needs ADR 0012's condition-2 interleaving, two held
/// uploads around a restore, after the pass: not reached within 2,000
/// seeds when this was written, so it is scripted in
/// `wasmkeep_cluster::replication`'s unit tests
/// (`an_idle_pass_from_any_snapshot_at_the_head_would_break_a_restore`).
/// Here: the variant is reached, and whether a seed caught it is printed.
#[test]
fn an_idle_pass_from_any_snapshot_at_the_head_is_reached() {
    if !own_binary() {
        return;
    }
    let rules = Rules {
        idle: Idle::AnySnapshotAtHead,
        ..SAFE_IDLE
    };
    let (mut foreign, mut caught) = (0, Vec::new());
    for seed in 0..seeds() {
        let outcome = simulate(seed, rules, Duration::from_secs(30));
        foreign += outcome.idle.foreign;
        if check(&outcome).is_err() {
            caught.push(seed);
        }
    }
    eprintln!(
        "replication idle: any snapshot at the head: {foreign} passes compacted from another \
         generation's snapshot in {} seeds; caught at seeds {caught:?}",
        seeds()
    );
    assert!(
        foreign > 0,
        "no pass compacted from another generation's snapshot"
    );
}

/// A plain acquisition can take a changed record, but the server's
/// generation guard still refuses collection before any delete.
#[test]
fn an_idle_pass_without_the_version_check_is_rejected_by_the_generation_guard() {
    if !own_binary() {
        return;
    }
    let c = idle_holds(
        Rules {
            idle: Idle::ChangedRecord,
            ..SAFE_IDLE
        },
        "without the version check",
    );
    assert_eq!(c.took_changed, 0, "a changed generation must not delete");
    assert!(c.generation_rejected > 0);
}

#[test]
fn idle_sweeps_on_other_nodes_keep_every_acknowledged_write() {
    if !own_binary() {
        return;
    }
    let c = idle_holds(
        Rules {
            idle: Idle::Swept,
            ..SAFE_IDLE
        },
        "with bucket-discovered passes",
    );
    assert!(c.swept_other > 0, "no pass queued on another node");
    assert!(
        c.swept_other_deleted > 0,
        "no pass queued on another node deleted"
    );
    eprintln!(
        "idle sweep: {} passes queued on another node, {} of those sent deletes",
        c.swept_other, c.swept_other_deleted
    );
}

/// A wrong discovery generation must be rejected by the server's guard,
/// before collection. No mutation-specific oracle is needed for safety.
#[test]
fn a_sweep_using_g_on_a_read_only_wakes_g_plus_one_record_is_rejected() {
    if !own_binary() {
        return;
    }
    let mut changed = 0;
    for seed in 0..seeds() {
        let o = simulate(
            seed,
            Rules {
                idle: Idle::SweptWrongGeneration,
                ..SAFE_IDLE
            },
            Duration::from_secs(30),
        );
        assert!(check(&o).is_ok(), "seed {seed}: {:?}", check(&o));
        assert_eq!(
            o.idle.took_changed, 0,
            "a generation mismatch must not delete"
        );
        changed += o.idle.generation_rejected;
    }
    assert!(changed > 0);
    eprintln!(
        "idle sweep: {changed} generation mismatches rejected in {} seeds",
        seeds()
    );
}

/// Remove the server's generation guard as well as injecting a stale
/// discovery generation. Count delete requests on mismatched acquisitions,
/// then report the existing restore/acknowledgment and per-pass oracles.
/// A reached mutation is not proof that a data oracle detects it. At 200
/// seeds no existing data oracle caught this mutation; this test reports
/// that limitation rather than adding a detector for the mutation itself.
#[test]
fn an_unguarded_sweep_generation_mutation_reports_existing_oracles() {
    if !own_binary() {
        return;
    }
    let (mut deleted, mut data_caught, mut pass_caught) = (0, Vec::new(), Vec::new());
    for seed in 0..seeds() {
        let o = simulate(
            seed,
            Rules {
                idle: Idle::SweptWrongGenerationUnguarded,
                ..SAFE_IDLE
            },
            Duration::from_secs(30),
        );
        deleted += o.idle.took_changed;
        if !o.problems.is_empty() || check_final(&o).is_err() {
            data_caught.push(seed);
        }
        if !o.idle_problems.is_empty() {
            pass_caught.push(seed);
        }
    }
    assert!(deleted > 0, "no mismatched-generation pass deleted");
    eprintln!(
        "idle sweep without generation guard: {} seeds, {deleted} mismatched passes sent deletes; existing data oracles caught seeds {data_caught:?}; existing per-pass oracles caught seeds {pass_caught:?}",
        seeds()
    );
}
