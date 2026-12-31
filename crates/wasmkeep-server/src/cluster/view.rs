//! The heartbeat loop and this node's view of the cluster: live peers,
//! drain state, the operator's intents, and apps sharing a prefix.

use wasmkeep_cluster::node_lease::{Fence, NodeState, fence};

use super::*;

/// A node the listing found due for a fence.
#[derive(Debug, Clone)]
pub(super) struct FenceDue {
    /// Its id.
    node: String,
    /// The instance and `written_at` it was watched with.
    instance: String,
    written_at_ms: u64,
    /// This node's lease epoch when it was found due: a lapse since (the
    /// epoch moved) restarts the watch's wait, and its fence is dropped.
    epoch: u64,
}

use super::periodic::{Drains, Tick};
use super::process::Heartbeats;
use wasmkeep_cluster::lease::BucketError;
use wasmkeep_cluster::node_lease::fence_turn_ms;

/// The nodes as one refresh saw them: id, instance, lease state, live.
pub(super) type ViewShape = Vec<(String, Option<String>, Option<NodeState>, bool)>;

/// Fences a fence task tries at once.
const FENCE_CONCURRENCY: usize = 8;

/// Fences the nodes the listing finds due, on a task of its own, so a slow
/// bucket during a fence never holds up the listing (review finding B3).
///
/// And those whose lease and grace end between two listings, at that moment and not at
/// the next listing (ADR 0020, amendment of 2026-12-28): the fence reads the lease
/// itself, so this costs no read.
pub(super) async fn fence_loop(
    cluster: std::sync::Weak<Cluster>,
    mut due: tokio::sync::mpsc::UnboundedReceiver<Vec<FenceDue>>,
) {
    loop {
        let Some(c) = cluster.upgrade() else {
            return;
        };
        let ripe = c.next_ripe_in();
        drop(c);
        let first = tokio::select! {
            batch = due.recv() => match batch {
                Some(batch) => batch,
                None => return,
            },
            () = tokio::time::sleep(ripe) => Vec::new(),
        };
        // Batches that queued while a fence was slow, merged: one fence per
        // node, as last found due.
        let mut merged: HashMap<String, FenceDue> = HashMap::new();
        let mut take = |batch: Vec<FenceDue>| {
            for d in batch {
                merged.insert(d.node.clone(), d);
            }
        };
        take(first);
        while let Ok(batch) = due.try_recv() {
            take(batch);
        }
        let Some(c) = cluster.upgrade() else {
            return;
        };
        if c.identity_taken() {
            return;
        }
        for d in c.fences_ripe() {
            merged.insert(d.node.clone(), d);
        }
        if !merged.is_empty() {
            c.fence_due(merged.into_values().collect()).await;
        }
    }
}

/// Loads the cluster secret every heartbeat period, once the node lease's
/// first write landed, and keeps this runtime's peer list (the node lease
/// itself is written by its own task, `node_lease_loop`; the operator's
/// intents are read by theirs, [`control_loop`]; listings of `nodes/` by
/// theirs, [`listing_loop`]).
///
/// The peer list (ADR 0020, amendments of 2026-11-14, 2026-11-20 and
/// 2026-12-18): this runtime's first round is its own, a listing of
/// `nodes/` within two read attempts (or, in a process that already read
/// the nodes, one read of each by key). It then joins the process's
/// rounds ([`round_loop`]): one task of the process reads each node that
/// may still write once a period for every runtime of the process, and
/// each read is applied to every runtime as it lands. A peer whose read
/// fails or times out stays as last read. A peer whose trust would end
/// before the process's next round could land is read again early, once
/// per heartbeat of it for the whole process
/// ([`wasmkeep_cluster::membership::early_reads`]). Should the process's
/// rounds go quiet for more than a period and a quarter (their task
/// ended), it reads every node itself each period, as it did alone,
/// until they resume. Discovery (new node
/// ids, nodes whose object is gone, and the stopped nodes' objects) is the
/// listing task's: a slow LIST never holds up a round.
///
/// Once its rounds find a peer, the node says hello to the peers it found,
/// so that they read it at once and see it within a period; again the
/// next two periods if a peer did not take it.
pub(super) async fn heartbeat_loop(cluster: std::sync::Weak<Cluster>, every: Duration) {
    if !identity_unique(cluster.clone()).await {
        return;
    }
    // Rounds of hellos left: the first once a round found a peer, and
    // again the next periods while a peer did not take it (lost, or
    // refused because its cluster secret was not loaded yet).
    let mut hellos_left = HELLO_ROUNDS;
    // Whether the first round over TLS was begun.
    let mut known = false;
    let hello_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // The peers read early, each with the `written_at` it was read early
    // for: at most one early read per heartbeat of a peer.
    let mut read_early: HashMap<String, u64> = HashMap::new();
    // This runtime's place in the process's rounds, from its second
    // period on; it leaves them when this loop ends.
    let mut joined: Option<InRounds> = None;
    // The process's rounds landing, once joined: the early reads are
    // planned again from the trust each one renewed, as they were right
    // after this runtime's own round.
    let mut landed: Option<tokio::sync::watch::Receiver<u64>> = None;
    // The process's early reads ending, once joined, and the peers due
    // an early read that another runtime was making: planned again once
    // it ended (it landed, or this runtime reads them).
    let mut early_ended: Option<tokio::sync::watch::Receiver<u64>> = None;
    let mut pending: Vec<String> = Vec::new();
    // The process's rounds were quiet past this runtime's period: it
    // reads the nodes itself.
    let mut alone = false;
    let mut joined_at = tokio::time::Instant::now();
    let every_ms = u64::try_from(every.as_millis()).unwrap_or(u64::MAX);
    loop {
        // From the top: the period does not stretch by the bucket's latency.
        let next = tokio::time::Instant::now() + every;
        let Some(c) = cluster.upgrade() else {
            return;
        };
        // Another process found running as this node: no more reads.
        if c.identity_taken() {
            return;
        }
        // Until loaded, calls from other nodes are refused; retried here,
        // within two read attempts so that a slow bucket does not hold up
        // the view.
        if c.secret.get().is_none() {
            let limit = c.heartbeat_read_attempt * 2;
            let loading = Arc::clone(&c);
            let _ = tokio::time::timeout(limit, async move { loading.load_secret().await }).await;
        }
        let ok = if joined.is_none() {
            let held = c.transport.heard_writers();
            let ok = if held.iter().any(|id| *id != c.node_id) {
                // The process already read the nodes (another app, or a
                // runtime restarted in place): they are read by key at
                // once, and the listing task lists. A slow LIST then holds
                // up neither this view nor the early reads.
                c.want_listing();
                c.refresh_first(held).await
            } else {
                // The first period lists, to find the peers; one that
                // fails or runs out leaves it to the listing task, asked
                // at once.
                let listed = c.refresh_view(true).await;
                if !listed {
                    c.want_listing();
                }
                listed || c.refresh_view(false).await
            };
            if c.identity_taken() {
                return;
            }
            // From now on the process's rounds read for this runtime.
            landed = Some(c.transport.rounds_landed());
            early_ended = Some(c.transport.early_reads_watch());
            joined = Some(InRounds::join(&c, &cluster, every));
            joined_at = tokio::time::Instant::now();
            ok
        } else if c.transport.rounds.rounds_stalled(
            {
                // Quiet since the last progress, or since this runtime joined.
                let joined_ms = u64::try_from(joined_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                Some(
                    c.transport
                        .rounds_quiet_ms()
                        .map_or(joined_ms, |q| q.min(joined_ms)),
                )
            },
            every_ms,
        ) {
            // No progress for more than a period: the task
            // of the rounds ended (a panic in it) or is stuck. This
            // runtime reads every node itself, as it did alone, each
            // period until the rounds make progress again.
            if !alone {
                tracing::warn!(
                    node = %c.node_id,
                    "the process's rounds of heartbeat reads stopped; this runtime reads the nodes itself each period"
                );
            }
            alone = true;
            c.refresh_view(false).await
        } else {
            if alone {
                tracing::info!(node = %c.node_id, "the process's rounds of heartbeat reads resumed");
            }
            alone = false;
            c.transport.last_round_ok()
        };
        if c.identity_taken() {
            return;
        }
        let found_peers = c.found_peers();
        let retry = hellos_left < HELLO_ROUNDS
            && hello_failed.swap(false, std::sync::atomic::Ordering::AcqRel);
        if !known && c.transport.tls.is_some() && ok && c.secret.get().is_some() {
            // Over TLS the first round goes on until each peer took one: the
            // node is ready as soon as all have. A view that no listing gave
            // (another app of the process had read the nodes) needs one.
            known = true;
            if found_peers {
                hellos_left -= 1;
            }
            tokio::spawn(Cluster::hello_until_known(
                Arc::downgrade(&c),
                Arc::clone(&hello_failed),
            ));
        } else if ((hellos_left == HELLO_ROUNDS && found_peers) || retry)
            && hellos_left > 0
            && ok
            && c.secret.get().is_some()
        {
            hellos_left -= 1;
            c.say_hello(Arc::clone(&hello_failed));
        }
        c.forget_early_reads(&mut read_early);
        drop(c);
        loop {
            let Some(c) = cluster.upgrade() else {
                return;
            };
            // Planned against the process's next round, which is what
            // renews the trust next (this runtime's own, read alone).
            let round = if alone {
                next
            } else {
                c.transport.next_round().unwrap_or(next)
            };
            let due = c.early_reads_due(round, &read_early);
            drop(c);
            let early_at = due.as_ref().map_or(next, |(at, _)| *at);
            // The early read itself is awaited outside the `select!`: the
            // period's end must not cancel it halfway, since it is what
            // renews the trust before that period's round could.
            let early = tokio::select! {
                biased;
                () = tokio::time::sleep_until(next) => Planned::Tick,
                () = watch_changed(&mut landed) => Planned::Again,
                () = watch_changed(&mut early_ended), if !pending.is_empty() => {
                    // Read again by this runtime unless that read landed.
                    for id in pending.drain(..) {
                        read_early.remove(&id);
                    }
                    Planned::Again
                }
                () = tokio::time::sleep_until(early_at), if due.is_some() => {
                    due.map_or(Planned::Tick, |(_, ids)| Planned::Read(ids))
                }
            };
            let ids = match early {
                Planned::Tick => {
                    // Still waiting for another runtime's early read at the
                    // period's end: planned again next period, read by this
                    // runtime unless that read has landed by then.
                    for id in pending.drain(..) {
                        read_early.remove(&id);
                    }
                    break;
                }
                Planned::Again => continue,
                Planned::Read(ids) => ids,
            };
            let Some(c) = cluster.upgrade() else {
                return;
            };
            // Seen before asking: another runtime's read that ends from
            // here on wakes this one.
            if let Some(rx) = early_ended.as_mut() {
                rx.borrow_and_update();
            }
            pending.extend(c.read_early(&ids, &mut read_early).await);
        }
    }
}

/// Ends the process's early reads of `read` when dropped
/// ([`super::process::Transport::early_reads_ended`]): those in `failed`
/// failed, and every one of them if the read never finished (cancelled,
/// or a panic).
struct EarlyReadsEnd<'a> {
    transport: &'a super::process::Transport,
    read: &'a [String],
    failed: Option<Vec<String>>,
}

impl Drop for EarlyReadsEnd<'_> {
    fn drop(&mut self) {
        let failed = self.failed.as_deref().unwrap_or(self.read);
        self.transport.early_reads_ended(self.read, failed);
    }
}

/// What a runtime's wait between two periods ended with.
enum Planned {
    /// The period's end.
    Tick,
    /// A round of the process landed: plan the early reads again.
    Again,
    /// Early reads due now.
    Read(Vec<String>),
}

/// Resolves when `watched` (a count of the process's rounds landed, or of
/// its early reads ended) changes; never before this runtime joined the
/// rounds.
async fn watch_changed(watched: &mut Option<tokio::sync::watch::Receiver<u64>>) {
    match watched {
        Some(rx) => {
            if rx.changed().await.is_err() {
                // The transport is gone: nothing lands any more.
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending().await,
    }
}

/// A runtime's place in its process's rounds of heartbeat reads; it
/// leaves them when dropped.
struct InRounds {
    transport: Arc<super::process::Transport>,
    token: u64,
}

impl InRounds {
    fn join(c: &Arc<Cluster>, weak: &std::sync::Weak<Cluster>, every: Duration) -> Self {
        let period_ms = u64::try_from(every.as_millis()).unwrap_or(u64::MAX);
        let token = c.transport.rounds.join(&c.node_id, period_ms, weak.clone());
        c.transport.round_joined.notify_one();
        Self {
            transport: Arc::clone(&c.transport),
            token,
        }
    }
}

impl Drop for InRounds {
    fn drop(&mut self) {
        self.transport.rounds.leave(self.token);
    }
}

/// How old each peer's heartbeat just read (`fresh`) was at `now`, by
/// this node's clock, leaving out the node ids in `own`.
pub(super) fn heartbeat_ages(
    all: &[NodeInfo],
    fresh: &[String],
    own: &[&str],
    now: u64,
) -> Vec<u64> {
    all.iter()
        .filter(|n| !own.contains(&n.id.as_str()) && fresh.contains(&n.id))
        .map(|n| now.saturating_sub(n.written_at_ms))
        .collect()
}

/// Whether the process's reads still apply to runtime `c`: it is in the
/// process (not stopped) and no other process runs as its node.
fn reads_apply(c: &std::sync::Weak<Cluster>) -> bool {
    c.upgrade()
        .is_some_and(|c| c.joined.current() && !c.identity_taken())
}

/// The process's rounds of heartbeat reads (ADR 0020, amendment of
/// 2026-12-18), on a task of the process's transport, held by no runtime:
/// each period (the shortest of its runtimes'), one read of each node that
/// may still write and of each runtime's own object, all at once, each
/// within one read attempt, every read applied to every runtime joined as
/// it lands ([`Cluster::apply_heartbeats`]), each round timed
/// (`wasmkeep_listing_seconds`). A runtime with a shorter period that
/// joins between two rounds brings the next one forward. A runtime that
/// stops leaves the rounds, which go on for the others; with no runtime
/// joined they wait for one (a task that waits so holds no reference to
/// the transport). Ends with the transport. Should it end otherwise (a
/// panic), each runtime finds the rounds quiet and reads the nodes itself
/// ([`heartbeat_loop`]).
pub(super) async fn round_loop(transport: std::sync::Weak<super::process::Transport>) {
    use wasmkeep_cluster::membership::Next;
    loop {
        let Some(t) = transport.upgrade() else {
            return;
        };
        let round = match t.rounds.round(t.heard_writers(), reads_apply) {
            Next::Read(round) => round,
            Next::Ended => return,
            Next::Idle => {
                let joined = Arc::clone(&t.round_joined);
                drop(t);
                joined.notified().await;
                continue;
            }
        };
        let issued = tokio::time::Instant::now();
        let mut next = issued + Duration::from_millis(round.period_ms);
        t.round_issued(next);
        let runtimes: Vec<Arc<Cluster>> = round
            .runtimes
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .collect();
        let Some(attempt) = runtimes.iter().map(|c| c.heartbeat_read_attempt).min() else {
            continue;
        };
        let (failed, slowest) = runtimes[0]
            .read_and_apply(&round.ids, attempt, || t.round_progress())
            .await;
        crate::metrics::METRICS
            .listing_seconds
            .observe(issued.elapsed());
        let slowest = u64::try_from(slowest.as_millis()).unwrap_or(u64::MAX);
        for c in &runtimes {
            c.slowest_read_ms
                .store(slowest, std::sync::atomic::Ordering::Relaxed);
        }
        t.round_landed(failed.is_empty());
        let joins = Arc::clone(&t.round_joined);
        drop((t, runtimes));
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(next) => break,
                () = joins.notified() => {
                    // A runtime joined: its period may be shorter.
                    let Some(t) = transport.upgrade() else {
                        return;
                    };
                    if let Some(period_ms) = t.rounds.period_ms() {
                        let sooner = issued + Duration::from_millis(period_ms);
                        if sooner < next {
                            next = sooner;
                            t.round_moved(next);
                        }
                    }
                }
            }
        }
    }
}

/// Lists `nodes/` on a task of its own, for discovery (ADR 0020,
/// amendment of 2026-11-20): new node ids, the nodes whose object is gone,
/// and the objects of stopped nodes, which the rounds do not read. Every
/// [`wasmkeep_cluster::membership::FULL_LISTING_EVERY`] periods after the first period's
/// listing (made by [`heartbeat_loop`]), and when a listing is asked for
/// (a hello, a record naming a node this node does not know, an unknown
/// pin knocking, a first listing that failed): at once, at most one
/// listing a period, so strangers knocking with a pin cannot make it list
/// more. An ask that arrives during a listing is kept for the next one.
/// Each listing within [`Cluster::listing_limit`]; one that fails or runs
/// out is tried again after one period, then two, four, and so on, at most
/// the scheduled interval. Nothing here is cancelled at a period's end.
pub(super) async fn listing_loop(cluster: std::sync::Weak<Cluster>, every: Duration) {
    // Held apart from the cluster, so waiting does not keep it alive.
    let tls = cluster.upgrade().and_then(|c| c.transport.tls.clone());
    if let Some(t) = &tls {
        // An unlisted sender's hop waits for this task's next listing.
        t.pins().listed_every(every);
    }
    let Some(asked) = cluster.upgrade().map(|c| Arc::clone(&c.listing_asked)) else {
        return;
    };
    if !identity_unique(cluster.clone()).await {
        return;
    }
    let scheduled = every.saturating_mul(wasmkeep_cluster::membership::FULL_LISTING_EVERY);
    let Some(mut tick) = cluster
        .upgrade()
        .map(|c| c.transport.polls.view.next(scheduled))
    else {
        return;
    };
    let mut next = tick.start;
    let mut last: Option<tokio::time::Instant> = None;
    let mut failures: u32 = 0;
    loop {
        let wanted = {
            let Some(c) = cluster.upgrade() else {
                return;
            };
            c.listing_wanted.load(std::sync::atomic::Ordering::Acquire)
        };
        let at = if wanted {
            last.map_or_else(tokio::time::Instant::now, |l| l + every)
                .min(next)
        } else {
            next
        };
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(at) => {}
            () = listing_asked(&tls, &asked) => {
                if let Some(c) = cluster.upgrade() {
                    c.listing_wanted.store(true, std::sync::atomic::Ordering::Release);
                }
                continue;
            }
        }
        let Some(c) = cluster.upgrade() else {
            return;
        };
        if c.identity_taken() || !c.joined.current() {
            return;
        }
        // An explicit ask needs a listing begun after the ask. Retries
        // also run independently, on this app's own backoff.
        let asked = c.take_listing_wanted();
        let started = tokio::time::Instant::now();
        let listed = if !asked && failures == 0 && at == tick.start {
            c.scheduled_discovery(tick).await
        } else {
            c.list_heartbeats(c.listing_limit()).await
        };
        tick = c.transport.polls.view.next(scheduled);
        drop(c);
        // Counted from when it ended: a listing that hung until its limit
        // is not followed by another at once.
        let ended = tokio::time::Instant::now();
        last = Some(ended);
        if listed {
            failures = 0;
            // A long listing can cross the next tick. Keep the old
            // upper bound and the throttle after an early ask.
            next = tick.start.min(started + scheduled);
            if next < ended + every && next < started + scheduled {
                next = (ended + every).min(started + scheduled);
            }
        } else {
            failures = failures.saturating_add(1);
            let periods = 2u32
                .saturating_pow(failures.saturating_sub(1))
                .min(wasmkeep_cluster::membership::FULL_LISTING_EVERY);
            next = ended + every.saturating_mul(periods);
        }
    }
}

/// Reads by key, at once and on a task of their own, the heartbeats of
/// nodes a signed call named that this node holds no live heartbeat of (a
/// hello, a hop: a node that just joined), so that it is seen without
/// waiting for a listing (ADR 0020, amendment of 2026-11-20). Each id at
/// most once a period.
pub(super) async fn join_read_loop(
    cluster: std::sync::Weak<Cluster>,
    mut wanted: tokio::sync::mpsc::UnboundedReceiver<String>,
) {
    // Held apart from the cluster, so waiting does not keep it alive.
    let tls = cluster.upgrade().and_then(|c| c.transport.tls.clone());
    if !identity_unique(cluster.clone()).await {
        return;
    }
    // When each id was last read for a signed call (a hello, a hop, this
    // node looking for it), and apart, for a certificate's name: anyone
    // can present a certificate naming a node, and such a read must not
    // take the slot a genuine call of that node would use.
    let mut read_at: HashMap<String, tokio::time::Instant> = HashMap::new();
    let mut name_read_at: HashMap<String, tokio::time::Instant> = HashMap::new();
    loop {
        // Over TLS, a node that just joined is refused at the handshake
        // until its pin is listed: the name on its certificate (a few a
        // period, `PinSet::note_unknown_name`) is read by key too, so it
        // need not wait for the listing. Whether or not it is in the view:
        // a node restarted under its id has a new key, which its object
        // names. A process's name is no node id when it serves several
        // apps: that read finds nothing.
        let mut ids = tokio::select! {
            first = wanted.recv() => match first {
                Some(first) => vec![first],
                None => return,
            },
            () = unknown_names(&tls) => Vec::new(),
        };
        while let Ok(id) = wanted.try_recv() {
            ids.push(id);
        }
        let mut names = tls
            .as_ref()
            .map(|t| t.pins().take_unknown_names())
            .unwrap_or_default();
        let Some(c) = cluster.upgrade() else {
            return;
        };
        let now = tokio::time::Instant::now();
        let every = c.heartbeat_every;
        read_at.retain(|_, at| now.saturating_duration_since(*at) < every);
        name_read_at.retain(|_, at| now.saturating_duration_since(*at) < every);
        ids.sort_unstable();
        ids.dedup();
        ids.retain(|id| *id != c.node_id && !read_at.contains_key(id));
        names.retain(|n| *n != c.node_id && !ids.contains(n) && !name_read_at.contains_key(n));
        for id in &ids {
            read_at.insert(id.clone(), now);
        }
        for name in &names {
            name_read_at.insert(name.clone(), now);
        }
        ids.extend(names);
        if ids.is_empty() {
            continue;
        }
        tracing::debug!(nodes = ?ids, "reading the heartbeats of nodes that called before they were seen");
        c.read_joined(&ids).await;
    }
}

/// Resolves when a certificate whose pin was not known left its name to
/// read ([`crate::cluster_tls::pinning::PinSet::note_unknown_name`]); never
/// without TLS.
async fn unknown_names(tls: &Option<Arc<ClusterTls>>) {
    match tls {
        Some(t) => t.pins().unknown_name_seen().await,
        None => std::future::pending().await,
    }
}

/// Resolves once the start check passed and the first lease write landed:
/// true then, false if another process runs with this id (or the cluster
/// is gone).
async fn identity_unique(cluster: std::sync::Weak<Cluster>) -> bool {
    let Some(c) = cluster.upgrade() else {
        return false;
    };
    let mut seen = c.identity.subscribe();
    drop(c);
    seen.wait_for(|s| *s != Identity::Checking)
        .await
        .is_ok_and(|s| *s == Identity::Unique)
}

/// Reads the operator's intents every heartbeat period
/// ([`Cluster::poll_control`]), on a task of its own (ADR
/// 0020, amendment of 2026-11-20): before, it ran after the view's refresh
/// in [`heartbeat_loop`], and a read of `control/` that hung held up the
/// heartbeats' reads, and the trust in every peer lapsed a horizon later.
/// Each bucket operation of a refresh is bounded by one heartbeat read
/// attempt ([`Bounded`]), not the whole refresh: a slow bucket that answers
/// still has the intents applied, late; one operation that does not answer
/// fails the refresh, which keeps the last intents read (ADR 0014).
pub(super) async fn control_loop(cluster: std::sync::Weak<Cluster>, every: Duration) {
    if !identity_unique(cluster.clone()).await {
        return;
    }
    let mut watch = control::ControlWatch::new();
    let mut asked_with = None;
    let mut format_with = None;
    let mut tick = None;
    loop {
        let Some(c) = cluster.upgrade() else {
            return;
        };
        if c.identity_taken() || !c.joined.current() {
            return;
        }
        let next = c.transport.polls.view.next(every);
        let marker = c.poll_control(&mut watch, tick).await;
        // Only the marker is shared. Each app follows its own setting
        // even when its intents needed no listing or the listing failed.
        c.follow_format(marker.as_ref(), &mut format_with).await;
        c.list_asks_if_changed(marker, &mut asked_with).await;
        drop(c);
        tick = Some(next);
        tokio::time::sleep_until(next.start).await;
    }
}

/// The bucket's `control/` and intents, each operation within `attempt`
/// (one that runs out is a failure, as the bucket not answering).
pub(super) struct Bounded<'a> {
    keys: &'a ObjectStoreBucket,
    attempt: Duration,
    drains: Option<(&'a Drains, Tick)>,
}

impl Bounded<'_> {
    async fn within<T>(
        &self,
        op: impl std::future::Future<Output = Result<T, BucketError>>,
    ) -> Result<T, BucketError> {
        tokio::time::timeout(self.attempt, op)
            .await
            .unwrap_or_else(|_| {
                Err(BucketError::Unavailable(format!(
                    "no answer within {:?}",
                    self.attempt
                )))
            })
    }
}

impl control::Keys for Bounded<'_> {
    async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
        let read = self.within(self.keys.list_keys(prefix));
        if prefix == control::DRAIN
            && let Some((drains, tick)) = self.drains
        {
            return drains.read(tick, read, Result::is_ok).await.0;
        }
        read.await
    }

    async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
        self.within(self.keys.put_empty(key)).await
    }

    async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.within(self.keys.put_body(key, body)).await
    }

    async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
        self.within(self.keys.get_body(key)).await
    }

    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        self.within(self.keys.delete(key)).await
    }
}

impl Cluster {
    /// `control/` and the intents, each operation within one heartbeat
    /// read attempt.
    pub(super) fn bounded_control(&self) -> Bounded<'_> {
        Bounded {
            drains: None,
            keys: &self.control_keys,
            attempt: self.heartbeat_read_attempt,
        }
    }
}

/// Rounds of hellos a node sends at most after it starts.
const HELLO_ROUNDS: u32 = 3;

/// Resolves when a listing is asked for: an unknown pin knocked (TLS), or
/// a hello or a failed early listing asked ([`Cluster::want_listing`]).
async fn listing_asked(tls: &Option<Arc<ClusterTls>>, asked: &tokio::sync::Notify) {
    match tls {
        Some(t) => tokio::select! {
            () = t.pins().unknown_seen() => {}
            () = asked.notified() => {}
        },
        None => asked.notified().await,
    }
}

impl Cluster {
    /// Once a period: reads `control/changed` (one GET) and, when
    /// [`control::ControlWatch`] says so, lists the intents
    /// ([`Self::refresh_control`]): when it changed since the last listing,
    /// and every [`control::LISTING_FALLBACK_EVERY`] periods anyway (ADR
    /// 0014, amendment of 2026-11-14).
    /// What the marker read, `None` if the read failed.
    pub(super) async fn poll_control(
        &self,
        watch: &mut control::ControlWatch,
        tick: Option<Tick>,
    ) -> Option<Option<Vec<u8>>> {
        use control::Keys as _;
        let keys = self.bounded_control();
        // Give each GET its own slot. A second GET cannot reuse a LIST
        // begun after the first GET but before the second.
        let read = async {
            (
                keys.get_body(control::CHANGED).await,
                Arc::<Drains>::default(),
            )
        };
        let ((marker, drains), shared) = match tick {
            Some(tick) => {
                self.transport
                    .polls
                    .marker
                    .read(tick, read, |(marker, _)| marker.is_ok())
                    .await
            }
            None => (read.await, false),
        };
        if let Err(e) = &marker {
            tracing::debug!(error = %e, "reading control/changed failed");
        }
        let read = marker.as_ref().map(Option::as_deref).map_err(|_| ());
        // A drain listing may only follow the very same successful GET.
        // Each app still lists its own intents before advancing its watch.
        // Align the minute fallback for late joiners. A failed app's
        // own watch can still ask sooner, independently of this phase.
        let fallback = tick.is_some_and(|t| {
            t.number
                .is_multiple_of(u128::from(control::LISTING_FALLBACK_EVERY))
        });
        if (watch.should_list(read) || fallback)
            && self
                .refresh_control(tick.filter(|_| shared).map(|t| (drains.as_ref(), t)))
                .await
        {
            watch.listed(marker.as_ref().ok().cloned());
        }
        marker.ok()
    }

    /// Lists what commands ask ([`crate::asks`]) if `control/changed` reads otherwise
    /// than before the last listing of it, `asked_with`: no request to the bucket while
    /// nobody writes there. A listing that fails is tried again the next period.
    pub(super) async fn list_asks_if_changed(
        &self,
        marker: Option<Option<Vec<u8>>>,
        asked_with: &mut Option<Option<Vec<u8>>>,
    ) {
        use control::Keys as _;
        use std::sync::atomic::Ordering::AcqRel;
        // A failed marker read cannot service a pending command retry.
        // Keep it for the next successful read, even if the marker is unchanged.
        if marker.is_none() {
            return;
        }
        let again = self.asks_again.swap(false, AcqRel);
        if marker == *asked_with && !again {
            return;
        }
        let keys = self.bounded_control();
        let listed = match keys.list_keys(&crate::asks::folder(&self.root)).await {
            Ok(listed) => listed,
            Err(e) => {
                tracing::debug!(error = %e, "listing what commands ask failed; tried again");
                self.asks_again.fetch_or(again, AcqRel);
                return;
            }
        };
        *asked_with = marker;
        let (due, old) = crate::asks::due(&self.root, &listed, &self.node_id, now_ms());
        *self.asks.lock().unwrap_or_else(|p| p.into_inner()) = due;
        for key in old {
            let _ = keys.delete(&key).await;
        }
    }

    /// The requests that this node has yet to answer, once each.
    pub(crate) fn take_asks(&self) -> Vec<String> {
        std::mem::take(&mut *self.asks.lock().unwrap_or_else(|p| p.into_inner()))
    }

    pub(crate) fn look_for_asks_again(&self) {
        self.asks_again
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Takes the call of the request `key` upon this node; `false`: another has it. An
    /// error may have been a claim: nobody makes the call then, and the command asks
    /// again.
    pub(crate) async fn claim_ask(&self, key: &str) -> Result<bool, String> {
        use wasmkeep_cluster::lease::Bucket as _;
        // Leave the claim for a ready peer, or for a later pass on this
        // node. An error is retried without writing a terminal answer.
        if let Some(why) = self.not_ready() {
            return Err(why.to_owned());
        }
        let key = crate::asks::claim_key(key);
        let claim = (self.control_keys).create(&key, format!("{}\n", self.node_id).into_bytes());
        match tokio::time::timeout(self.heartbeat_read_attempt, claim).await {
            Ok(Ok(_)) => Ok(true),
            Ok(Err(BucketError::Conflict)) => Ok(false),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("no answer to the claim".into()),
        }
    }

    /// Whether this node's claim of the request `key` came in time ([`crate::asks::in_time`]);
    /// not if the request is gone.
    pub(crate) async fn claimed_in_time(&self, key: &str, within_ms: u64) -> Result<bool, String> {
        use control::Keys as _;
        let folder = crate::asks::folder(&self.root);
        let listed = self.bounded_control().list_keys(&folder).await;
        let listed = listed.map_err(|e| e.to_string())?;
        Ok(crate::asks::in_time(key, within_ms, &listed).unwrap_or(false))
    }

    /// When the bucket has the request `key` from; `None`: it is gone.
    pub(crate) async fn asked_at(&self, key: &str) -> Result<Option<u64>, String> {
        use control::Keys as _;
        let folder = crate::asks::folder(&self.root);
        let listed = self.bounded_control().list_keys(&folder).await;
        let listed = listed.map_err(|e| e.to_string())?;
        Ok(listed.into_iter().find(|(k, _)| k == key).map(|(_, at)| at))
    }

    /// What this node's answer to the request `key` is sealed as.
    pub(crate) fn answer_name(&self, key: &str) -> crate::sealed::ObjectName {
        let id = crate::asks::id_of(key);
        crate::sealed::ObjectName::answered(&self.root, id, &self.node_id)
    }

    /// Writes this node's answer to the request `key`: the first one stands. A request
    /// that a listing from before it brings again finds the call taken, and would say
    /// that none was made.
    pub(crate) async fn write_answer(&self, key: &str, body: Vec<u8>) -> Result<(), String> {
        use wasmkeep_cluster::lease::Bucket as _;
        let key = crate::asks::answer_key(key, &self.node_id);
        let written = self.control_keys.create(&key, body);
        match tokio::time::timeout(self.heartbeat_read_attempt, written).await {
            Ok(Ok(_) | Err(BucketError::Conflict)) => Ok(()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("no answer to the write".into()),
        }
    }

    /// Reads the operator's intents (drains under `control/drain/`, this
    /// app's moves under its root) and publishes whether
    /// this node is asked to drain. A failed listing keeps the last intents
    /// read (ADR 0014); false then.
    pub(super) async fn refresh_control(&self, drains: Option<(&Drains, Tick)>) -> bool {
        let mut keys = self.bounded_control();
        keys.drains = drains;
        let started = std::time::Instant::now();
        match control::read(&keys, Some(&self.root), now_ms()).await {
            Ok(read) => {
                let asked = read.draining.contains(&self.node_id);
                let was = {
                    let mut deleted = self.deleted_moves.lock().unwrap_or_else(|p| p.into_inner());
                    // A strongly consistent listing begun after the delete
                    // proves this key was rewritten, even in the same second.
                    deleted.retain(|(intent, at)| {
                        started <= *at || !read.moves.iter().any(|m| m.key() == intent.key())
                    });
                    std::mem::replace(
                        &mut *self.control.write().unwrap_or_else(|p| p.into_inner()),
                        read,
                    )
                    .draining
                    .contains(&self.node_id)
                };
                if asked != was {
                    tracing::info!(draining = asked, "drain intent changed (ADR 0014)");
                }
                // A node that refuses the app (its secrets do not open, ADR
                // 0016; its state is encrypted, ADR 0051) drains too: each logs
                // its change.
                // A stopping node keeps saying so too.
                let draining = asked || self.refuses_app() || self.stopping();
                // Draining, drained and stuck are set by the hand-over;
                // here only whether the node is asked to drain at all.
                let state = self.membership.drain_state();
                match (draining, state) {
                    (true, DrainState::Serving) => {
                        self.membership.set_drain_state(DrainState::Draining);
                    }
                    (false, s) if s != DrainState::Serving => {
                        self.membership.set_drain_state(DrainState::Serving);
                    }
                    _ => {}
                }
                true
            }
            Err(e) => {
                tracing::warn!(error = %e, "reading control/ failed; keeping the last intents");
                false
            }
        }
    }

    /// How often heartbeats are written (and `control/` read).
    pub(crate) fn heartbeat_period(&self) -> Duration {
        self.heartbeat_every
    }

    /// What this node's next heartbeats say on line 9 (ADR 0014), if it
    /// still takes no actor (an undrain read meanwhile wins).
    pub(crate) fn set_drain_state(&self, state: DrainState) {
        if self.takes_actors() {
            return;
        }
        if self.membership.drain_state() != state {
            tracing::info!(state = state.as_str(), "drain state");
        }
        self.membership.set_drain_state(state);
    }

    pub(crate) fn set_jobs_source(&self, source: wasmkeep_cluster::membership::JobsSource) {
        self.membership.set_jobs_source(source);
    }

    /// Where this node's heartbeats read payload line 10, as each is built.
    pub(crate) fn set_load_source(&self, source: wasmkeep_cluster::membership::LoadSource) {
        self.membership.set_load_source(source);
        self.membership
            .set_https_ends_source(crate::https::first_end);
    }

    /// Whether the operator asked this node to drain, as last read.
    /// A node that cannot open the app's secrets drains too (ADR 0016), as
    /// one that cannot read or write its encrypted state does (ADR 0051): it
    /// hands its actors over and takes none.
    pub(crate) fn draining(&self) -> bool {
        self.refuses_app()
            || self
                .control
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .draining
                .contains(&self.node_id)
    }

    /// Whether this node takes actors: false while it drains (asked to,
    /// or unable to open the app's secrets) and from its stop signal on
    /// ([`Self::begin_stop`]). What the gates that hand this node an
    /// actor read: a peer's take, a placed wake-up, and a claim of its
    /// own (issue #484). Its heartbeats say `draining` while it is false,
    /// so peers stop choosing it.
    pub(crate) fn takes_actors(&self) -> bool {
        !self.draining() && !self.stopping()
    }

    /// Whether this node's stop signal has arrived ([`Self::begin_stop`]).
    pub(crate) fn stopping(&self) -> bool {
        self.stopping.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The node is stopping (its shutdown signal arrived): it takes no
    /// actor from now on, and its next heartbeats say `draining` on line 9
    /// so peers stop choosing it. Not a drain: it hands nothing over (its
    /// stop releases what it holds), and its drain state is never
    /// `drained`.
    pub(crate) fn begin_stop(&self) {
        self.stopping
            .store(true, std::sync::atomic::Ordering::Release);
        if self.membership.drain_state() == DrainState::Serving {
            tracing::info!(
                state = DrainState::Draining.as_str(),
                "drain state (stopping)"
            );
            self.membership.set_drain_state(DrainState::Draining);
        }
    }

    /// Whether this draining node has actors left and no node to hand
    /// them to (it keeps serving).
    pub(crate) fn drain_stuck(&self) -> bool {
        self.membership.drain_state() == DrainState::Stuck
    }

    /// This node cannot open the app's current secrets (ADR 0016): it
    /// drains, and refuses events rather than claim when no peer can take
    /// them.
    pub(crate) fn secrets_blocked(&self) -> bool {
        self.secrets_blocked
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Whether this node runs none of the app's events, whatever its peers do:
    /// [`Self::secrets_blocked`], or the app's state is encrypted and this node
    /// is not to touch it (ADR 0051).
    pub(crate) fn refuses_app(&self) -> bool {
        self.secrets_blocked() || self.sealing.blocked()
    }

    /// Sets [`Self::secrets_blocked`].
    pub(crate) fn set_secrets_blocked(&self, blocked: bool) {
        self.secrets_blocked
            .store(blocked, std::sync::atomic::Ordering::Release);
    }

    /// The node to send `address`'s actor to instead of claiming it, while
    /// this node drains (ADR 0014): among the live peers that serve the
    /// same app, report `serving` on heartbeat line 9 (so know draining),
    /// are not asked to drain, and can be reached the way node calls reach
    /// them, the rendezvous choice for the actor. `None`: no eligible peer.
    pub(crate) fn chosen_peer(&self, address: &ActorAddress) -> Option<String> {
        let eligible = self.eligible_peers();
        wasmkeep_cluster::placement::best(
            &encode_address(address),
            eligible.iter().map(String::as_str),
        )
        .map(str::to_owned)
    }

    /// Where a wake-up of `address`, kept apart from companions (ADR 0041,
    /// amendment of 2026-11-22), goes instead of here: `companion_here`
    /// says whether this node holds one of them now. Among the peers
    /// [`Self::chosen_peer`] chooses from, by the same rendezvous. `None`:
    /// wake here, as without the rule (no companion here, or no peer).
    pub(crate) fn apart_peer(
        &self,
        address: &ActorAddress,
        companion_here: bool,
    ) -> Option<String> {
        let eligible = self.eligible_peers();
        let eligible: Vec<&str> = eligible.iter().map(String::as_str).collect();
        wasmkeep_cluster::placement::apart(companion_here, &eligible, &encode_address(address))
            .map(str::to_owned)
    }

    /// Where a wake-up of a spread actor (ADR 0040, amendment of 2026-11-22)
    /// goes instead of here: the rendezvous choice for `address` over this
    /// node and the peers [`Self::chosen_peer`] chooses from. `None`: wake
    /// here (this node is the choice, or no peer can take it). A peer in
    /// placement's backoff is left out: a placed hop it refused runs on
    /// the ordinary path, which must not send it straight back.
    pub(crate) fn spread_peer(&self, address: &ActorAddress) -> Option<String> {
        let eligible = self.eligible_peers();
        let backed_off = self.placement_backed_off();
        let eligible: Vec<&str> = eligible
            .iter()
            .filter(|p| !backed_off.contains(p))
            .map(String::as_str)
            .collect();
        wasmkeep_cluster::placement::spread(&self.node_id, &eligible, &encode_address(address))
            .map(str::to_owned)
    }

    /// [`Self::chosen_peer`] for an actor kept apart from companions that
    /// the nodes `avoid` hold: another eligible peer if there is one.
    pub(crate) fn chosen_peer_apart(
        &self,
        address: &ActorAddress,
        avoid: &[String],
    ) -> Option<String> {
        let eligible = self.eligible_peers();
        let eligible: Vec<&str> = eligible.iter().map(String::as_str).collect();
        let avoid: Vec<&str> = avoid.iter().map(String::as_str).collect();
        wasmkeep_cluster::placement::peer_apart(&eligible, &encode_address(address), &avoid)
            .map(str::to_owned)
    }

    /// Whether any peer could take an actor now (eligibility does not
    /// depend on the actor).
    pub(crate) fn has_eligible_peer(&self) -> bool {
        !self.eligible_peers().is_empty()
    }

    /// Whether this node runs the idle-expiry passes (ADR 0028, section
    /// 4): its lease valid, not draining, and the lowest id among itself
    /// and the live peers of its app that serve (heartbeat line 9), are not
    /// asked to drain and are not suspected. Another node
    /// takes over once this one stops heartbeating. The same node removes the
    /// records of ended actors (ADR 0054, section 5); two that each take
    /// themselves for it are safe: each removal holds its actor.
    pub(crate) fn collects_expiry(&self) -> bool {
        self.collects(|_| true)
    }

    /// Whether this node runs the sweep of deleted actors' files (ADR
    /// 0030, section 5): the one that idle expiry chooses.
    pub(crate) fn collects_blob_sweeps(&self) -> bool {
        self.collects_expiry()
    }

    /// Whether this node removes its app's released node leases (ADR 0020,
    /// amendment of 2026-11-27): the lowest-id live node of the app, as
    /// idle expiry chooses, among the peers that run the removal (this
    /// node's minor version or a later one). Two nodes that each take
    /// themselves for it are safe: every removal is a conditional write.
    pub(crate) fn removes_released_leases(&self) -> bool {
        use wasmkeep_cluster::app_format::floor::Minor;
        let Some(own) = Minor::of_node_version(&self.own_version) else {
            return false;
        };
        self.collects(|peer| Minor::of_node_version(&peer.version).is_some_and(|v| v >= own))
    }

    /// Lowest live id among the nodes of this minor version or a later one:
    /// an older peer cannot suppress discovery (ADR 0042 amendment).
    pub(crate) fn sweeps_idle(&self) -> bool {
        self.removes_released_leases()
    }

    /// Whether the process `instance` of `node`, which a record names, may still live, by
    /// this node's view. What it says of one that is gone is no proof of that: who takes the
    /// actor asks for it.
    pub(crate) fn may_live(&self, node: &str, instance: &str) -> bool {
        if node == self.node_id {
            return instance == self.instance;
        }
        let now = now_ms();
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        peers.get(node).is_some_and(|peer| {
            peer.believed_until_ms > now && peer.instance.as_deref().is_none_or(|i| i == instance)
        })
    }

    /// Whether this node seals the old history of actors that nobody holds again, under
    /// data key `number` (ADR 0051, section 7): the lowest-id live node of the app
    /// that seals under it, serves the app, and was not told to leave that alone.
    /// Two nodes that each take themselves for it are safe: each job holds its actor.
    pub(crate) fn reseals(&self, number: u64) -> bool {
        self.sealing.config().reseals
            && self.collects(|peer| {
                peer.sealed_state.as_ref().is_some_and(|said| {
                    said.seals.is_some_and(|seals| seals >= number)
                        && said.refused.is_none()
                        && said.pass != Some(wasmkeep_cluster::sealed_state::Pass::Off)
                })
            })
    }

    fn collects(&self, also: impl Fn(&Peer) -> bool) -> bool {
        if self.draining() || !self.lease_valid_now() {
            return false;
        }
        let draining = self
            .control
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .draining
            .clone();
        let now = now_ms();
        let suspects: Vec<String> = {
            let mut s = self.suspects.lock().unwrap_or_else(|p| p.into_inner());
            s.retain(|_, (until, _)| *until > now);
            s.keys().cloned().collect()
        };
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let others = peers.iter().filter(|(id, peer)| {
            **id != self.node_id
                && peer.app == self.serves
                && peer.drain == Some(DrainState::Serving)
                && also(peer)
                && !draining.contains(*id)
                && !suspects.contains(*id)
        });
        wasmkeep_cluster::expiry::collects(&self.node_id, others.map(|(id, _)| id.as_str()))
    }

    /// A window of the ownership records of class `class` (ADR 0028; ADR
    /// 0054, section 6): at most `pages` pages of `owners/<class>/` from
    /// just after the record `after` (from the first, `None`), each with
    /// its key after that folder, its last-modified time and its `ETag`,
    /// in the store's order. With them, the last name listed if the
    /// listing stopped before the class's end, `None` if it reached it.
    pub(crate) async fn list_owner_window(
        &self,
        class: &str,
        after: Option<&str>,
        pages: usize,
    ) -> Result<(Vec<wasmkeep_cluster::expiry::Listed>, Option<String>), String> {
        use wasmkeep_cluster::store::Store as _;
        let folder = format!("{}/", self.root.key(Family::Owners, class));
        let mut from = after.map(|name| format!("{folder}{name}"));
        let mut out = Vec::new();
        for _ in 0..pages {
            let page = self
                .control_keys
                .list_page(&folder, from.as_deref(), wasmkeep_cluster::store::PAGE)
                .await
                .map_err(|e| e.to_string())?;
            out.extend(page.objects.into_iter().filter_map(|m| {
                let name = m.key.strip_prefix(&folder)?;
                (!name.is_empty() && !name.contains('/')).then(|| {
                    wasmkeep_cluster::expiry::Listed {
                        name: name.to_owned(),
                        modified_ms: m.modified_ms,
                        version: m.etag.unwrap_or_default(),
                        idle_since_ms: None,
                    }
                })
            }));
            match page.next {
                Some(next) => from = Some(next),
                None => return Ok((out, None)),
            }
        }
        let to = from.and_then(|key| key.strip_prefix(&folder).map(str::to_owned));
        Ok((out, to))
    }

    /// The first record segment of `class` after `after` (`""`: its first),
    /// or `None`: one listing of one key, within the lease attempt. For
    /// where a fresh collector starts a class (#599).
    pub(crate) async fn first_owner_after(
        &self,
        class: &str,
        after: &str,
    ) -> Result<Option<String>, String> {
        use wasmkeep_cluster::store::Store as _;
        let folder = format!("{}/", self.root.key(Family::Owners, class));
        let from = (!after.is_empty()).then(|| format!("{folder}{after}"));
        let page = tokio::time::timeout(
            self.lease_attempt,
            self.control_keys.list_page(&folder, from.as_deref(), 1),
        )
        .await
        .map_err(|_| "listing the ownership records: no answer".to_owned())?
        .map_err(|e| e.to_string())?;
        Ok(page
            .objects
            .into_iter()
            .next()
            .and_then(|m| m.key.strip_prefix(&folder).map(str::to_owned)))
    }

    /// The ownership records of this app that name this node as their
    /// witness, or as the witness of an earlier tenure (ADR 0046): one
    /// listing of `owners/` and one read per record.
    pub(crate) async fn records_naming_this_witness(
        &self,
    ) -> Result<wasmkeep_cluster::takeover::Naming, String> {
        let owners = self.root.key(Family::Owners, "");
        wasmkeep_cluster::takeover::records_naming(&self.control_keys, &owners, &self.node_id)
            .await
            .map_err(|e| e.to_string())
    }

    /// One actor's ownership record as a listing would show it (version,
    /// last-modified time, carried idle origin) and what it says, or `None`
    /// without one.
    pub(crate) async fn owner_record_listed(
        &self,
        address: &ActorAddress,
    ) -> Result<
        Option<(
            wasmkeep_cluster::expiry::Listed,
            Option<wasmkeep_cluster::node_lease::OwnerRecord>,
        )>,
        String,
    > {
        use object_store::ObjectStoreExt as _;
        let key = self.location(&self.owner_key(address));
        let r = match self.store.get(&key).await {
            Ok(r) => r,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        let meta = r.meta.clone();
        let body = r.bytes().await.map_err(|e| e.to_string())?;
        let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body);
        let listed = wasmkeep_cluster::expiry::Listed {
            name: String::new(),
            modified_ms: u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0),
            version: meta.e_tag.unwrap_or_default(),
            idle_since_ms: record
                .as_ref()
                .and_then(|r| r.recorded.as_ref())
                .and_then(|r| r.idle_since_ms),
        };
        Ok(Some((listed, record)))
    }

    /// The actors with an entry in at most `pages` pages of this root's
    /// alarm index (ADR 0028), listed after `after` (a key after the
    /// index's folder; `None`: from its start), as `(class, name encoded as
    /// record keys are)`, and the last key listed if the index goes on
    /// (`None`: its end was reached). Idle expiry reads it a part a pass
    /// (#479, #473): the index is keyed by due time first, so one actor's
    /// entry cannot be read alone.
    pub(crate) async fn alarmed_actors(
        &self,
        after: Option<&str>,
        pages: usize,
    ) -> Result<(std::collections::BTreeSet<(String, String)>, Option<String>), String> {
        use wasmkeep_cluster::store::Store as _;
        let folder = format!("{}/", self.root.base(Family::Alarms));
        let mut from = after.map(|key| format!("{folder}{key}"));
        let mut found = std::collections::BTreeSet::new();
        for _ in 0..pages {
            let page = tokio::time::timeout(
                self.lease_attempt.saturating_mul(2),
                self.control_keys.list_page(
                    &folder,
                    from.as_deref(),
                    wasmkeep_cluster::store::PAGE,
                ),
            )
            .await
            .map_err(|_| "listing the alarm index: no answer".to_owned())?
            .map_err(|e| e.to_string())?;
            found.extend(page.objects.iter().filter_map(|m| {
                let entry =
                    wasmkeep_cluster::alarm_index::parse_listed(m.key.strip_prefix(&folder)?)?;
                Some((
                    entry.class.to_owned(),
                    wasmkeep_storage::encode_segment(&entry.name),
                ))
            }));
            match page.next {
                Some(next) => from = Some(next),
                None => return Ok((found, None)),
            }
        }
        let to = from.and_then(|key| key.strip_prefix(&folder).map(str::to_owned));
        Ok((found, to))
    }

    /// The peers that may receive this node's actors (see `chosen_peer`).
    pub(super) fn eligible_peers(&self) -> Vec<String> {
        let draining = self
            .control
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .draining
            .clone();
        let now = now_ms();
        let suspects: Vec<String> = {
            let mut s = self.suspects.lock().unwrap_or_else(|p| p.into_inner());
            s.retain(|_, (until, _)| *until > now);
            s.keys().cloned().collect()
        };
        let eligible: Vec<String> = self
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(id, peer)| {
                **id != self.node_id
                    && peer.app == self.serves
                    && peer.drain == Some(DrainState::Serving)
                    && !draining.contains(*id)
                    && !suspects.contains(*id)
            })
            .map(|(id, _)| id.clone())
            .collect();
        eligible
            .into_iter()
            .filter(|id| self.address_of(id).is_some())
            .collect()
    }

    /// Tests: `peer` as it is now failed to take an event.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn suspect(&self, peer: &str) {
        self.suspect_for(peer, self.heartbeat_horizon_ms);
    }

    /// Tests: [`Self::suspect`], for `ms`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn suspect_for(&self, peer: &str, ms: u64) {
        self.suspect_instance(peer, self.peer_instance(peer), ms);
    }

    /// Whether this node would send to `peer` now and does not suspect it.
    pub(crate) fn trusts(&self, peer: &str) -> bool {
        let now = now_ms();
        let suspected = self
            .suspects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(peer)
            .is_some_and(|(until, _)| now < *until);
        !suspected && self.reaches(peer)
    }

    /// How long a peer that fires no alarms is left out of alarm hand-offs
    /// before it is asked again.
    const NO_ALARMS_FOR_MS: u64 = 60_000;

    /// What a failed alarm hand-off to `peer` says of it. A peer that fires
    /// no alarms is left out of alarm hand-offs for a while (the process
    /// that said so: a restart without the setting is asked again), and
    /// stays a peer for everything else; any other failure suspects it.
    /// `asked` is the process asked ([`Self::peer_instance`] before the call).
    pub(crate) fn alarm_refused(
        &self,
        peer: &str,
        asked: Option<String>,
        why: &super::HandOffError,
    ) {
        if !matches!(why, super::HandOffError::NoAlarms(_)) {
            self.suspect_asked(peer, asked);
            return;
        }
        if self.replaced_since(peer, asked.as_deref()) {
            return;
        }
        let until = now_ms().saturating_add(Self::NO_ALARMS_FOR_MS);
        let instance = asked.or_else(|| self.peer_instance(peer));
        self.no_alarm_peers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(peer.to_owned(), (until, instance));
    }

    /// The peers to leave out of an alarm hand-off: they fire none.
    pub(crate) fn no_alarm_peers(&self) -> Vec<String> {
        let now = now_ms();
        let mut peers = self
            .no_alarm_peers
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        peers.retain(|peer, (until, instance)| {
            *until > now && *instance == self.peer_instance(peer)
        });
        peers.keys().cloned().collect()
    }

    /// The peer to hand `address`'s alarm to, given the one `chosen` for
    /// the actor: that one, unless it fires no alarms; then the choice
    /// among the others, if any.
    pub(crate) fn alarm_peer(&self, address: &ActorAddress, chosen: &str) -> Option<String> {
        let none = self.no_alarm_peers();
        if none.iter().any(|p| p == chosen) {
            self.chosen_peer_apart(address, &none)
        } else {
            Some(chosen.to_owned())
        }
    }

    /// A chosen peer failed to take an event: skip it for a heartbeat
    /// horizon, by which a dead node has left the peer list and a draining
    /// one shows it on line 9 (ADR 0014). The event that failed got its
    /// error; the next ones go to another peer, or are claimed here.
    ///
    /// `asked` is the process asked ([`Self::peer_instance`] before the
    /// call). Nothing if another one took its place since: a call can fail
    /// long after its peer restarted, and a suspicion concerns the instance
    /// that failed (ADR 0040, section 14).
    pub(crate) fn suspect_asked(&self, peer: &str, asked: Option<String>) {
        if self.replaced_since(peer, asked.as_deref()) {
            return;
        }
        let instance = asked.or_else(|| self.peer_instance(peer));
        self.suspect_instance(peer, instance, self.heartbeat_horizon_ms);
    }

    fn suspect_instance(&self, peer: &str, instance: Option<String>, ms: u64) {
        let until = now_ms().saturating_add(ms);
        tracing::info!(%peer, "chosen peer did not take an event; not choosing it for a while");
        self.suspects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(peer.to_owned(), (until, instance));
    }

    /// Whether `peer`'s heartbeat names another process than `asked`. Not
    /// if either is unknown: a peer out of the view may come back the same.
    pub(crate) fn replaced_since(&self, peer: &str, asked: Option<&str>) -> bool {
        let now = self.peer_instance(peer);
        matches!((now.as_deref(), asked), (Some(now), Some(asked)) if now != asked)
    }

    /// Reads the nodes' heartbeats, by a listing of `nodes/` (`full`) or
    /// one read of each node the last refresh found, and refreshes from
    /// them where to reach each live node (the peer list) and, with TLS,
    /// the pins this node trusts. False if the bucket did not answer every
    /// read (what did answer is applied; the others stay as last read) or
    /// the listing failed (the view is kept).
    pub(super) async fn refresh_view(&self, full: bool) -> bool {
        // Timed (`wasmkeep_listing_seconds`): past the heartbeat horizon,
        // peers' pins would expire before this renews them.
        let started = std::time::Instant::now();
        let ok = self.list_and_refresh(full).await;
        crate::metrics::METRICS
            .listing_seconds
            .observe(started.elapsed());
        ok
    }

    async fn list_and_refresh(&self, full: bool) -> bool {
        if full {
            // In a round (the first period's): two attempts.
            return self.list_heartbeats(self.heartbeat_read_attempt * 2).await;
        }
        let stopped = self
            .stopped_nodes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let mut ids: Vec<String> = self
            .known_nodes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|id| !stopped.contains(*id))
            .cloned()
            .collect();
        // This node's own object too: the twin check reads it (the alarm
        // shards count this node whatever its object shows).
        if !ids.contains(&self.node_id) {
            ids.push(self.node_id.clone());
        }
        self.read_heartbeats(&ids).await
    }

    /// The first round of a runtime whose process already holds
    /// heartbeats: one read by key of each node in `held` (as
    /// [`super::process::Transport::heard_writers`] gives them) and of this
    /// node's own object, timed as a refresh.
    async fn refresh_first(&self, mut held: Vec<String>) -> bool {
        let started = std::time::Instant::now();
        if !held.contains(&self.node_id) {
            held.push(self.node_id.clone());
        }
        let ok = self.read_heartbeats(&held).await;
        crate::metrics::METRICS
            .listing_seconds
            .observe(started.elapsed());
        ok
    }

    /// How long a listing of the listing task may take: it is off the
    /// read path, so a slow LIST still finds new nodes, late. Two read
    /// attempts, the scheduled interval, or 30 s, whichever is longest.
    pub(super) fn listing_limit(&self) -> Duration {
        (self.heartbeat_read_attempt * 2)
            .max(
                self.heartbeat_every
                    .saturating_mul(wasmkeep_cluster::membership::FULL_LISTING_EVERY),
            )
            .max(Duration::from_secs(30))
    }

    /// The issuing app applies the listing once, to the whole process
    /// with its actual issue time. Share only proof of which publications
    /// preceded it. A newly joined or replaced app needs its own proof.
    async fn scheduled_discovery(self: &Arc<Self>, tick: Tick) -> bool {
        let mut issued_here = false;
        let discover = async {
            issued_here = true;
            let mut before = Vec::new();
            for weak in self.transport.rounds.runtimes(reads_apply) {
                if let Some(app) = weak.upgrade() {
                    before.push((weak, app.publication()));
                }
            }
            self.list_heartbeats(self.listing_limit())
                .await
                .then(|| before.into())
        };
        let (listed, _) = self
            .transport
            .polls
            .discovery
            .read(tick, discover, Option::is_some)
            .await;
        let Some(before) = listed else { return false };
        if issued_here {
            return true;
        }
        let me = Arc::downgrade(self);
        if let Some((_, publication)) = before
            .iter()
            .find(|(app, p)| app.ptr_eq(&me) && *p == self.publication())
        {
            self.listed_after(*publication);
            true
        } else {
            self.list_heartbeats(self.listing_limit()).await
        }
    }

    /// Lists `nodes/` and reads what it lists, within `limit`, and applies
    /// it. False if the bucket did not answer in time (nothing applied).
    pub(super) async fn list_heartbeats(&self, limit: Duration) -> bool {
        let issued = std::time::Instant::now();
        let publication = self.publication();
        let transport = Arc::clone(&self.transport);
        match tokio::time::timeout(limit, async move { transport.list_nodes().await }).await {
            Ok(Ok(all)) => {
                self.apply_heartbeats(Heartbeats::Listed(all), issued);
                self.listed_after(publication);
                true
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "reading the nodes' heartbeats failed");
                false
            }
            Err(_) => {
                tracing::warn!("listing the nodes' heartbeats took longer than {limit:?}");
                false
            }
        }
    }

    /// Reads the heartbeats of `ids`, all at once, each within one
    /// attempt, and applies what came back as it lands (whatever answered
    /// together, each batch stamped with its earliest read's send time): a
    /// read that hangs holds up the renewal of no other node, and a node
    /// whose read failed stays as last read. A round: its slowest read
    /// plans the early reads. True if every read answered.
    pub(super) async fn read_heartbeats(&self, ids: &[String]) -> bool {
        self.read_planning(ids).await.is_empty()
    }

    /// [`Self::read_heartbeats`]: the ids whose read failed or timed out.
    async fn read_planning(&self, ids: &[String]) -> Vec<String> {
        let (failed, slowest) = self
            .read_and_apply(ids, self.heartbeat_read_attempt, || {})
            .await;
        // The reads went out at once: the round took its slowest one (a
        // timed-out read at the attempt). This runtime's only: it plans
        // the lead of its own early reads, and the process's rounds set
        // every runtime's from theirs, which are most of the reads.
        self.slowest_read_ms.store(
            u64::try_from(slowest.as_millis()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        failed
    }

    /// [`Self::read_heartbeats`] for join reads (a hello, a hop, the name
    /// on an unknown certificate): they do not plan the early reads, since
    /// anyone reaching the cluster port can cause one.
    pub(super) async fn read_joined(&self, ids: &[String]) -> bool {
        self.read_and_apply(ids, self.heartbeat_read_attempt, || {})
            .await
            .0
            .is_empty()
    }

    /// Reads `ids`, each within `attempt`, applying what lands to every
    /// runtime of the process ([`Self::apply_heartbeats`]): the ids whose
    /// read failed or timed out, and the slowest read.
    pub(super) async fn read_and_apply(
        &self,
        ids: &[String],
        attempt: Duration,
        on_batch: impl Fn(),
    ) -> (Vec<String>, Duration) {
        use futures_util::StreamExt as _;
        let mut landed = self
            .transport
            .read_stream(ids, attempt)
            .ready_chunks(super::process::HEARTBEAT_READ_CONCURRENCY);
        let (mut failed, mut failed_ids, mut slowest) = (Vec::new(), Vec::new(), Duration::ZERO);
        while let Some(batch) = landed.next().await {
            on_batch();
            let Some(issued) = batch.iter().map(|l| l.sent).min() else {
                continue;
            };
            let mut reads = Vec::with_capacity(batch.len());
            for l in batch {
                slowest = slowest.max(l.took);
                match l.read {
                    super::process::HeartbeatRead::Failed(e) => {
                        failed.push(format!("{}: {e}", l.id));
                        failed_ids.push(l.id);
                    }
                    read => reads.push((l.id, read)),
                }
            }
            if !reads.is_empty() {
                self.apply_heartbeats(Heartbeats::Read(reads), issued);
            }
        }
        if !failed.is_empty() {
            crate::metrics::METRICS.heartbeat_read_failures.fetch_add(
                u64::try_from(failed.len()).unwrap_or(u64::MAX),
                std::sync::atomic::Ordering::Relaxed,
            );
            tracing::warn!(
                failed = %failed.join("; "),
                "reading some nodes' heartbeats failed; each stays as last read, until its own horizon"
            );
        }
        (failed_ids, slowest)
    }

    /// Reads `ids` before the next round ([`Self::early_reads_due`]),
    /// noting the heartbeat each was read early for.
    /// Once per heartbeat for the whole process: a node another runtime
    /// already read early for the same heartbeat is not read again, its
    /// read having been applied to this runtime too as it landed. Those
    /// another runtime is reading now are returned: wait for that read
    /// to end, then plan again (read them unless it landed).
    pub(super) async fn read_early(
        &self,
        ids: &[String],
        read_early: &mut HashMap<String, u64>,
    ) -> Vec<String> {
        let mut unheld = Vec::new();
        let mut due = Vec::new();
        {
            let held = self.trust_ends.lock().unwrap_or_else(|p| p.into_inner());
            for id in ids {
                if let Some((written_at, _)) = held.get(id) {
                    read_early.insert(id.clone(), *written_at);
                    due.push((id.clone(), *written_at));
                } else {
                    unheld.push(id.clone());
                }
            }
        }
        let early = self.transport.rounds.read_early(due);
        let mut ids = early.read.clone();
        ids.extend(unheld);
        if ids.is_empty() {
            return early.pending;
        }
        crate::metrics::METRICS.heartbeat_early_reads.fetch_add(
            u64::try_from(ids.len()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        tracing::debug!(peers = ?ids, "reading heartbeats early: their trust would end before the next round lands");
        // Ended whatever happens: a read cancelled or that panicked
        // counts as failed, so no heartbeat stays marked under way.
        let mut ended = EarlyReadsEnd {
            transport: &self.transport,
            read: &early.read,
            failed: None,
        };
        // Applied by now: a runtime that waited for them plans again.
        ended.failed = Some(self.read_planning(&ids).await);
        drop(ended);
        early.pending
    }

    /// Drops from `read_early` the peers whose heartbeat changed since
    /// (or that left): they may be read early again.
    pub(super) fn forget_early_reads(&self, read_early: &mut HashMap<String, u64>) {
        let held = self.trust_ends.lock().unwrap_or_else(|p| p.into_inner());
        read_early.retain(|id, w| held.get(id).is_some_and(|(now, _)| now == w));
    }

    /// The early reads due before the round at `next`
    /// ([`wasmkeep_cluster::membership::early_reads`]): when, and which
    /// peers, leaving out those already read early for their current
    /// heartbeat. Planned `lead` ahead: twice the slowest read of the last
    /// round plus 50 ms, at most one attempt.
    pub(super) fn early_reads_due(
        &self,
        next: tokio::time::Instant,
        read_early: &HashMap<String, u64>,
    ) -> Option<(tokio::time::Instant, Vec<String>)> {
        let now = now_ms();
        let at_now = tokio::time::Instant::now();
        let to_ms = |i: tokio::time::Instant| {
            now.saturating_add(
                u64::try_from(i.saturating_duration_since(at_now).as_millis()).unwrap_or(u64::MAX),
            )
        };
        let attempt = u64::try_from(self.heartbeat_read_attempt.as_millis()).unwrap_or(u64::MAX);
        let slowest = self
            .slowest_read_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        let lead = slowest.saturating_mul(2).saturating_add(50).min(attempt);
        let held = self.trust_ends.lock().unwrap_or_else(|p| p.into_inner());
        let claims = held
            .iter()
            .filter(|(id, (written_at, _))| read_early.get(*id) != Some(written_at))
            .map(|(id, (_, ends))| (id.as_str(), *ends));
        let (at, ids) = wasmkeep_cluster::membership::early_reads(claims, now, to_ms(next), lead)?;
        let at = at_now + Duration::from_millis(at.saturating_sub(now));
        Some((at, ids.into_iter().map(str::to_owned).collect()))
    }

    /// Applies heartbeats just read by a listing or reads issued at
    /// `issued` ([`super::process::Transport::note_heartbeats`]: a node
    /// found gone is dropped, one whose read failed stays as last read, and
    /// a read issued earlier than the one held, by this app or another of
    /// the process, changes nothing). Then refreshes, from every node as
    /// last read, the view, the trust and the watches.
    ///
    /// Applied to this runtime and to every other runtime in the process's
    /// rounds, under the same lock (ADR 0020, amendment of 2026-12-18):
    /// a read of the process is news to each of its runtimes as it lands,
    /// whichever runtime or task issued it, and none applies a view older
    /// than one another applied before.
    pub(super) fn apply_heartbeats(&self, read: Heartbeats, issued: std::time::Instant) {
        let transport = Arc::clone(&self.transport);
        // Taken before the lock, and let go after it: a runtime whose last
        // reference this is ends outside it.
        let others: Vec<Arc<Cluster>> = transport
            .rounds
            .runtimes(reads_apply)
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .filter(|c| !std::ptr::eq(Arc::as_ptr(c), self))
            .collect();
        transport.note_heartbeats(read, issued, &self.lease_config, |all, judged, fresh| {
            // Once for the process, not once per runtime, and its own node
            // ids left out, whichever runtime issued the read.
            let own: Vec<&str> = std::iter::once(self.node_id.as_str())
                .chain(others.iter().map(|c| c.node_id.as_str()))
                .collect();
            for age in heartbeat_ages(all, fresh, &own, now_ms()) {
                crate::metrics::METRICS.heartbeat_age_ms.observe_ms(age);
            }
            self.apply_view(all, judged, fresh);
            for c in &others {
                c.apply_view(all, judged, fresh);
            }
        });
        drop(others);
    }

    /// [`Self::apply_heartbeats`]'s second half, under the process's lock
    /// of the heartbeats as last read: every node as last read (`all`),
    /// the same judged by their first read (`judged`), and those just read
    /// (`fresh`).
    pub(super) fn apply_view(&self, all: &[NodeInfo], judged: &[NodeInfo], fresh: &[String]) {
        let now = now_ms();
        *self.known_nodes.lock().unwrap_or_else(|p| p.into_inner()) =
            all.iter().map(|n| n.id.clone()).collect();
        // Against every heartbeat, live or not: a twin whose clock lags
        // may look stale.
        self.check_twin(all);
        let mine = self.membership.process().unwrap_or(&self.node_id);
        self.clocks.compare(all, mine);
        self.note_future_leases(all);
        // The view and the trust judge each heartbeat by its `written_at`,
        // or by when the process first read it if that is earlier (a clock
        // ahead): never by when a read finished, and never later than its
        // own date.
        *self.stopped_nodes.lock().unwrap_or_else(|p| p.into_inner()) = all
            .iter()
            .filter(|n| matches!(n.lease, Some(NodeState::Released | NodeState::Fenced)))
            .map(|n| n.id.clone())
            .collect();
        let nodes = self.membership.live(judged.to_vec());
        // Listed, of this app, but not live: stopped (released or fenced)
        // or gone quiet. The rebalance waits for them a while; a key
        // removed (`cluster forget`, the removal of released leases) is
        // not listed, so it no longer counts. Published with the peers,
        // below.
        // Judged by the first read too: a released or fenced lease dated
        // ahead (a clock that ran fast) pauses the pass for the away bound
        // from when this process first read it, not for the skew as well.
        let away: Vec<(String, u64)> = judged
            .iter()
            .filter(|n| n.id != self.node_id && n.app == self.serves)
            .filter(|n| !nodes.iter().any(|l| l.id == n.id))
            .map(|n| (n.id.clone(), n.written_at_ms))
            .collect();
        {
            let raw = |id: &str| all.iter().find(|n| n.id == id).map(|n| n.written_at_ms);
            *self.trust_ends.lock().unwrap_or_else(|p| p.into_inner()) = nodes
                .iter()
                .filter(|n| n.id != self.node_id)
                .filter_map(|n| {
                    let ends = n.written_at_ms.saturating_add(self.heartbeat_horizon_ms);
                    Some((n.id.clone(), (raw(&n.id)?, ends)))
                })
                .collect();
        }
        let mixed = older_nodes(&self.node_id, &nodes);
        let period = u64::try_from(self.heartbeat_every.as_millis()).unwrap_or(u64::MAX);
        let logged = self
            .conflict_logged_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if !mixed.is_empty() && now.saturating_sub(logged) >= period {
            self.conflict_logged_ms
                .store(now, std::sync::atomic::Ordering::Relaxed);
            tracing::error!(serves = %self.serves, "{}", older_nodes_advice(&mixed));
        }
        // The process's trust table; when an address changed hands (or its
        // node left), every pooled connection is dropped. A node kept as
        // last read has the same pins there: nothing is dropped for it.
        self.transport
            .refresh_trust(&nodes, all, self.heartbeat_horizon_ms);
        if self.refuse_plaintext {
            self.note_plain_peers(&nodes, now);
        }
        // Plain `http://` bases and `https://` cluster listeners only:
        // calls between nodes carry signatures, and the forwarding clients
        // speak HTTP, over TLS or not.
        let mut peers: HashMap<String, Peer> = nodes
            .iter()
            .filter_map(|n| Some((n.id.clone(), Peer::of(n, self.heartbeat_horizon_ms)?)))
            .collect();
        #[cfg(test)]
        {
            let jobs = self
                .scheduler_fixture_peers
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for (id, peer) in &mut peers {
                if jobs.contains(id) {
                    peer.can_run_jobs = true;
                }
            }
        }
        // A suspicion concerns the instance that failed: a node whose
        // heartbeat shows another one (it restarted) is chosen again at once
        // (ADR 0040, section 14, amendment of 2026-12-05).
        self.suspects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|id, (_, instance)| {
                keep_suspicion(peers.get(id).map(|p| p.instance.as_deref()), instance)
            });
        #[cfg(feature = "test-hooks")]
        {
            let before = self
                .away_nodes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            self.view_gap.run_if_back(&before, &away);
        }
        // The live peers and the nodes listed but not live, published
        // together under the view's lock, which the rebalance pass reads
        // both under ([`Self::rebalance_view`]): a node coming back or
        // going away is never in neither, which would pause nothing (ADR
        // 0040, section 14, amendment of 2026-11-28).
        {
            let mut view = self.peers.write().unwrap_or_else(|p| p.into_inner());
            carry_first_seen(&view, &mut peers);
            // A test's peer has no heartbeat to be read.
            #[cfg(test)]
            for (id, peer) in view.iter().filter(|(_, p)| p.believed_until_ms == u64::MAX) {
                peers.entry(id.clone()).or_insert_with(|| peer.clone());
            }
            *view = peers;
            *self.away_nodes.lock().unwrap_or_else(|p| p.into_inner()) = away;
        }
        let note = self.transport.notes();
        self.viewed
            .store(note, std::sync::atomic::Ordering::Release);
        if self.sealing.on() {
            self.sealing.hears(&self.said_by_peers().seen);
        }
        // The same bodies, for the requests kept until a dead node's
        // actors are free: no bucket request. Only those just read and
        // not older than a body of that lease the process already read
        // are news: a body kept after a failed read, or an earlier one a
        // replica served late, leaves the watch's entry as it was. A body
        // another app of the process read since is news here too, unless
        // it is older.
        let kept = |id: &str| {
            use wasmkeep_cluster::failover::Shown;
            let older = all.iter().find(|n| n.id == id).is_some_and(|n| {
                n.lease.is_some_and(|state| {
                    let body = wasmkeep_cluster::node_lease::NodeLeaseObject {
                        state,
                        instance: n.instance.clone(),
                        written_at_ms: n.written_at_ms,
                    };
                    self.transport.lease_reads.newest(id).is_some_and(|newest| {
                        wasmkeep_cluster::node_lease::older_than(
                            &body,
                            &newest,
                            wasmkeep_cluster::node_lease::fence_window_ms(&self.lease_config),
                        )
                    })
                })
            });
            if older {
                Shown::Older
            } else if fresh.iter().any(|f| f == id) {
                Shown::Read
            } else {
                Shown::Kept
            }
        };
        self.failover.observe_read(all, kept, now);
        // Last, and handed to the fence task: a fence awaits the bucket,
        // and neither this view nor the next listing may wait for it. Only
        // the heartbeats just read are watched as seen again: one kept as
        // last read is not evidence that its node stopped writing.
        let due = self.fences_due(all, fresh);
        if !due.is_empty() {
            let _ = self.fences_due.send(due);
        }
        self.note_view_shape(&nodes, all);
    }

    /// Wakes the alarm sweep when the nodes it shares the index with
    /// changed: a node joined, left, went stale, was fenced or released,
    /// or restarted (ADR 0009, amendment of 2026-11-14). Not on the first
    /// refresh: the sweep runs anyway then.
    fn note_view_shape(&self, live: &[NodeInfo], all: &[NodeInfo]) {
        let mut shape: ViewShape = all
            .iter()
            .map(|n| {
                (
                    n.id.clone(),
                    n.instance.clone(),
                    n.lease,
                    live.iter().any(|l| l.id == n.id),
                )
            })
            .collect();
        shape.sort_by(|a, b| a.0.cmp(&b.0));
        let mut last = self.view_shape.lock().unwrap_or_else(|p| p.into_inner());
        let changed = last.as_ref().is_some_and(|l| *l != shape);
        *last = Some(shape);
        drop(last);
        if changed {
            self.view_changed.notify_one();
        }
    }

    /// Reads node `id`'s heartbeat by key soon, on a task of its own
    /// ([`join_read_loop`]), unless it is in this node's view and not
    /// stopped: a signed call named it, or this node looks for it, so it
    /// may have just joined, or restarted under its id after a clean stop
    /// (its heartbeat as last read `released`, which the rounds no longer
    /// read; the process's table of live senders may still hold the
    /// stopped instance's last live heartbeat until its horizon, so it is
    /// not what decides).
    pub(crate) fn read_soon(&self, id: &str) {
        if id == self.node_id {
            return;
        }
        let in_view = self
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(id);
        let stopped = self
            .stopped_nodes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(id);
        if in_view && !stopped {
            return;
        }
        let _ = self.reads_wanted.send(id.to_owned());
    }

    /// Whether node `id` is among the nodes as last read (no read asked).
    pub(crate) fn knows(&self, id: &str) -> bool {
        self.known_nodes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .any(|n| n == id)
    }

    /// Whether the last refresh found a peer to say hello to: a live node
    /// of this app in the view, as [`Self::say_hello`] chooses them. A
    /// stopped node, or a node of another app, gets no hello, so it must
    /// not use up the first round of hellos, which is then kept for the
    /// first peer that shows up.
    pub(super) fn found_peers(&self) -> bool {
        self.peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .any(|(id, peer)| *id != self.node_id && peer.app == self.serves)
    }

    /// Asks for a listing of `nodes/` at once (at most one early listing a
    /// period; otherwise at the next period).
    pub(crate) fn want_listing(&self) {
        self.listing_wanted
            .store(true, std::sync::atomic::Ordering::Release);
        self.listing_asked.notify_one();
    }

    /// Whether a listing was asked for, and no longer.
    fn take_listing_wanted(&self) -> bool {
        self.listing_wanted
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }
}

impl Cluster {
    /// Watches the other nodes' leases in the listing's bodies and fences
    /// each one that kept the same instance and `written_at` for a lease
    /// period plus an attempt timeout, counted also from this node's own
    /// lease being valid again after a lapse (ADR 0020, section 2). The
    /// fence itself is decided on one fresh read, conditional on it, and
    /// only once that node's `written_at + ttl + grace` has passed here:
    /// a node that is merely slow renews in time and is never fenced.
    /// Only while this node's own lease is valid. Old formats are never
    /// fenced (an old binary would not see it).
    #[cfg(test)]
    pub(super) async fn fence_stale_nodes(&self, all: &[NodeInfo]) {
        let read: Vec<String> = all.iter().map(|n| n.id.clone()).collect();
        let due = self.fences_due(all, &read);
        self.fence_due(due).await;
    }

    /// The listing's side of [`Self::fence_stale_nodes`]: watches the
    /// lease of every node `all` holds (as last read) that `read` names
    /// (read just now) and returns those due for a fence; a node only kept
    /// as last read is neither seen again nor forgotten. No bucket
    /// request.
    pub(super) fn fences_due(&self, all: &[NodeInfo], read: &[String]) -> Vec<FenceDue> {
        let now = now();
        // One read: the validity the watch counts from and the epoch each
        // fence is checked against are the same.
        let validity = self.validity.get();
        {
            let mut watch = self.fence_watch.lock().unwrap_or_else(|p| p.into_inner());
            watch.own_lease(validity.until, now);
            watch.retain(|node| all.iter().any(|n| n.id == node));
            let mut due = Vec::new();
            for n in all
                .iter()
                .filter(|n| n.id != self.node_id && read.contains(&n.id))
            {
                match (&n.lease, &n.instance) {
                    (Some(NodeState::Live), Some(instance)) => {
                        if watch.observe(&n.id, instance, n.written_at_ms, now) {
                            due.push(FenceDue {
                                node: n.id.clone(),
                                instance: instance.clone(),
                                written_at_ms: n.written_at_ms,
                                epoch: validity.epoch,
                            });
                        }
                    }
                    _ => watch.forget(&n.id),
                }
            }
            due
        }
    }

    /// How long until [`Self::fences_ripe`] is worth asking.
    fn next_ripe_in(&self) -> Duration {
        let now = now();
        let watch = self.fence_watch.lock().unwrap_or_else(|p| p.into_inner());
        let turn = |node: &str| fence_turn_ms(&self.node_id, node, watch.watched());
        // Without a valid lease there is nothing to wait for but the lease.
        let wait = watch.next_ripe_in(now, turn).unwrap_or(1_000);
        // At once is after the round that found it due and took it up already.
        Duration::from_millis(wait.clamp(1, 1_000))
    }

    /// The nodes whose lease and grace ended since they were last read, watched long
    /// enough: due for a fence by this node's clock, between two listings. No bucket
    /// request: the fence's own read tells whether the node wrote meanwhile.
    fn fences_ripe(&self) -> Vec<FenceDue> {
        let now = now();
        let validity = self.validity.get();
        let mut watch = self.fence_watch.lock().unwrap_or_else(|p| p.into_inner());
        watch.own_lease(validity.until, now);
        let watched = watch.watched();
        let turn = |node: &str| fence_turn_ms(&self.node_id, node, watched);
        let ripe = watch.take_ripe(now, turn).into_iter();
        ripe.map(|(node, instance, written_at_ms)| FenceDue {
            node,
            instance,
            written_at_ms,
            epoch: validity.epoch,
        })
        .collect()
    }

    /// The fence task's side: fences the nodes found due, up to
    /// [`FENCE_CONCURRENCY`] at once. Each is asked right before it starts:
    /// a twin found since, a lapse since it was found due (the epoch moved:
    /// the watch's wait restarts, and the next listings bring it back), or
    /// too little validity left for the whole fence (its reads and its
    /// write, bounded by one attempt) to be sent while this node's lease is
    /// valid.
    ///
    /// One that is dropped here stays watched, like one whose fence got no
    /// answer: the next reading that shows its lease unchanged finds it due
    /// again, and it passes these checks again then. After a lapse that is a
    /// whole watch after this node's lease came back.
    pub(super) async fn fence_due(&self, due: Vec<FenceDue>) {
        use futures_util::StreamExt as _;
        let attempt = u64::try_from(self.lease_attempt.as_millis()).unwrap_or(u64::MAX);
        futures_util::stream::iter(due)
            .for_each_concurrent(FENCE_CONCURRENCY, |due| async move {
                // The apps of this process find it due together, and one of them
                // fences it: the others need no read then.
                let turn = self.transport.fence_turn(&due.node);
                let mut ended = turn.lock().await;
                let (instance, written) = (due.instance.clone(), due.written_at_ms);
                if let Some(own) = &*ended
                    && own.still_ends(&instance, written)
                {
                    self.failover.nudge(&due.node);
                    return;
                }
                let room = self.validity.left_ms() >= attempt;
                if self.identity_taken() || self.validity.epoch() != due.epoch || !room {
                    return;
                }
                if self.fence_one(due).await {
                    *ended = Some(super::process::OwnFence::landed(instance, written));
                }
            })
            .await;
    }

    /// One fence, decided on a fresh read and conditional on it: whether it landed. Only
    /// that proves that this lease ended. A read that shows another end may be an old one,
    /// of an instance before this one, and is no reason not to look again.
    ///
    /// When another node's fence lands first, this one's write is refused, and its second
    /// read finds that end: the requests kept here for the node's actors ask again at
    /// once, as after a fence of its own. They decide by a read of their own.
    async fn fence_one(&self, due: FenceDue) -> bool {
        let FenceDue {
            node,
            instance,
            written_at_ms: written_at,
            ..
        } = due;
        let key = format!("{NODES_PREFIX}{node}");
        let outcome = tokio::time::timeout(
            self.lease_attempt,
            fence(
                &self.control_keys,
                &SystemClock,
                &self.lease_config,
                &key,
                &instance,
                written_at,
            ),
        )
        .await
        .unwrap_or(Fence::Unavailable);
        match outcome {
            Fence::Fenced => {
                crate::metrics::inc(&crate::metrics::METRICS.node_fences);
                self.takeover_step(crate::metrics::TakeoverStep::Fenced, written_at);
                tracing::warn!(
                    node = %node,
                    written_at_ms = written_at,
                    "fenced a node that stopped renewing its lease (ADR 0020)"
                );
                self.failover.nudge(&node);
                true
            }
            // Fenced or released by another, before this look or under its
            // write: requests kept for its actors need not wait for the next
            // listing to ask.
            Fence::NotLive => {
                self.failover.nudge(&node);
                false
            }
            Fence::Alive => false,
            Fence::Unavailable => {
                tracing::warn!(
                    node = %node,
                    "fencing a stale node got no answer; tried again at the next reading"
                );
                false
            }
        }
    }

    /// This node did `step` of a takeover from a node whose last lease write was dated
    /// `written_at_ms`.
    pub(super) fn takeover_step(&self, step: crate::metrics::TakeoverStep, written_at_ms: u64) {
        let lease = &self.lease_config;
        let free = written_at_ms
            .saturating_add(lease.ttl_ms())
            .saturating_add(lease.grace_ms());
        let after = Duration::from_millis(now_ms().saturating_sub(free));
        crate::metrics::takeover_step(step, after);
    }

    /// Logs, at most once a minute, other nodes' live leases dated ahead
    /// of this clock by more than the allowed skew: they never go stale
    /// here, so no node fences them and the actors they hold stay held
    /// until that date passes. The fix is those nodes' clocks; `cluster
    /// status` shows them too.
    pub(super) fn note_future_leases(&self, all: &[NodeInfo]) {
        let now = now_ms();
        let skew = self.lease_config.max_skew_ms();
        let hold = self
            .lease_config
            .ttl_ms()
            .saturating_add(self.lease_config.grace_ms());
        let others = || all.iter().filter(|n| n.id != self.node_id);
        let ahead: Vec<String> = others()
            .filter(|n| n.lease == Some(NodeState::Live))
            .filter(|n| n.written_at_ms > now.saturating_add(skew))
            .map(|n| format!("{} ({} s)", n.id, (n.written_at_ms - now) / 1_000))
            .collect();
        // Fenced or released, its kept date still ahead: its actors stay
        // held until that date plus ttl and grace, live or not.
        let held: Vec<String> = others()
            .filter(|n| matches!(n.lease, Some(NodeState::Fenced | NodeState::Released)))
            .filter(|n| n.written_at_ms > now.saturating_add(skew))
            .map(|n| {
                let free = n.written_at_ms.saturating_add(hold).saturating_sub(now);
                format!("{} (its actors free in {} s)", n.id, free / 1_000)
            })
            .collect();
        if (ahead.is_empty() && held.is_empty())
            || !self.refusal_log_due("node lease dated ahead", now)
        {
            return;
        }
        tracing::error!(
            live = %ahead.join(", "),
            stopped = %held.join(", "),
            "node leases dated ahead of this node's clock by more than the allowed skew: a live \
             one never goes stale, so it is never fenced, and a fenced or released one keeps its \
             actors until that date; fix the clock that is wrong (theirs, or this node's if it \
             is behind; `wasmkeep cluster status` from another machine tells)"
        );
    }

    /// In refuse mode, logs the live peers without a cluster listener (at
    /// most once a minute): they are not used, so requests and calls for
    /// their actors get a 503 here.
    pub(super) fn note_plain_peers(&self, nodes: &[NodeInfo], now: u64) {
        let plain: Vec<&str> = nodes
            .iter()
            .filter(|n| n.id != self.node_id && n.cluster_address.is_none())
            .map(|n| n.id.as_str())
            .collect();
        let logged = self
            .plain_peers_logged_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if !plain.is_empty() && now.saturating_sub(logged) >= 60_000 {
            self.plain_peers_logged_ms
                .store(now, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(
                nodes = %plain.join(", "),
                "peers without a cluster listener are not used (--cluster-plaintext refuse): their actors are unreachable from this node"
            );
        }
    }
}

/// Live nodes of the version before the implicit app (ADR 0022), which
/// name their tenant alone (`tenant/`): `node (tenant/)` each. They keep
/// actor state in the layout before 0.4.0, so they must not run beside
/// this version: upgrades stop every node. Another app of any tenant is
/// fine (each app's state has its own root), and nodes that predate the
/// app line are left to the start guard of ADR 0020.
/// Whether a suspicion of the instance `suspected` is kept, given the
/// suspect's heartbeat just read (`None`: not in the peer list; then its
/// instance, if it names one). A suspicion recorded before any heartbeat
/// named an instance takes the first one seen, rather than being dropped
/// as if the node had restarted.
pub(crate) fn keep_suspicion(seen: Option<Option<&str>>, suspected: &mut Option<String>) -> bool {
    match (seen, suspected.as_deref()) {
        (None | Some(None), _) => true,
        (Some(Some(now)), None) => {
            *suspected = Some(now.to_owned());
            true
        }
        (Some(Some(now)), Some(then)) => now == then,
    }
}

pub(crate) fn older_nodes(me: &str, nodes: &[NodeInfo]) -> Vec<String> {
    nodes
        .iter()
        .filter(|n| n.id != me && n.app.ends_with('/'))
        .map(|n| format!("{} ({})", n.id, n.app))
        .collect()
}

/// What an operator reads about `older` ([`older_nodes`]).
pub fn older_nodes_advice(older: &[String]) -> String {
    format!(
        "a node of an earlier WasmKeep version is live on this bucket prefix ({}): stop \
         every node and upgrade them together (docs/operate/cluster.md, Upgrading WasmKeep)",
        older.join(", ")
    )
}

impl Cluster {
    /// [`older_nodes`] from a fresh read of the heartbeats.
    pub(crate) async fn older_nodes(&self) -> Result<Vec<String>, String> {
        let nodes = self
            .membership
            .live_nodes()
            .await
            .map_err(|e| e.to_string())?;
        Ok(older_nodes(&self.node_id, &nodes))
    }
}

/// A live peer of this node's app as the rebalance pass reads it (ADR
/// 0040, section 14): owned, so the view's lock is not held while the
/// pass decides.
#[derive(Debug, Clone)]
pub(crate) struct RebalancePeer {
    pub(crate) node: String,
    pub(crate) version: String,
    pub(crate) drain: Option<DrainState>,
    pub(crate) drain_requested: bool,
    pub(crate) reachable: bool,
    pub(crate) serving_for: Option<Duration>,
    pub(crate) load: Option<wasmkeep_cluster::placement::RoomLoad>,
    /// Its load as its last heartbeat gave it, fresh or not: it outlives
    /// that heartbeat's horizon while the view is not refreshed.
    pub(crate) last_load: Option<wasmkeep_cluster::placement::RoomLoad>,
    pub(crate) suspected: bool,
    /// The process its heartbeat names.
    pub(crate) instance: Option<String>,
    /// It announces `load-moves` (ADR 0057, section 10).
    pub(crate) load_moves: bool,
    /// Its last load while usable for the trigger of moves by load.
    pub(crate) usable: Option<wasmkeep_cluster::placement::RoomLoad>,
    /// Which heartbeat its load is from: `k` of moves by load is counted
    /// per heartbeat.
    pub(crate) beat: String,
    /// Its pool claims, by binding.
    pub(crate) pool_claims: std::collections::BTreeMap<String, u32>,
}

/// Tests: runs a rebalance pass inside the view refresh in which node
/// `node`, away until then, is live again, where the refresh has worked
/// out the new view and published none of it. One refresh only.
#[cfg(feature = "test-hooks")]
#[derive(Default)]
pub(crate) struct ViewGap {
    armed: Mutex<Option<(String, ViewGapPass)>>,
    passes: std::sync::atomic::AtomicU64,
}

#[cfg(feature = "test-hooks")]
type ViewGapPass = Box<dyn Fn() + Send + Sync>;

#[cfg(feature = "test-hooks")]
impl ViewGap {
    /// Runs `pass` in the next refresh in which `node` comes back.
    pub(crate) fn arm(&self, node: &str, pass: ViewGapPass) {
        *self.armed.lock().unwrap_or_else(|p| p.into_inner()) = Some((node.to_owned(), pass));
    }

    /// How many passes ran in a refresh so far.
    pub(crate) fn passes(&self) -> u64 {
        self.passes.load(std::sync::atomic::Ordering::Acquire)
    }

    fn run_if_back(&self, before: &[(String, u64)], after: &[(String, u64)]) {
        let pass = {
            let mut armed = self.armed.lock().unwrap_or_else(|p| p.into_inner());
            let back = armed.as_ref().is_some_and(|(node, _)| {
                before.iter().any(|(n, _)| n == node) && !after.iter().any(|(n, _)| n == node)
            });
            if !back {
                return;
            }
            armed.take()
        };
        if let Some((_, pass)) = pass {
            pass();
            self.passes
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

/// Tests: holds the next rebalance read ([`Cluster::rebalance_view`])
/// between its read of the peers and its read of the nodes away, until
/// the test releases it (at most 10 s).
#[cfg(feature = "test-hooks")]
#[derive(Default)]
pub(crate) struct ReadGap {
    state: Mutex<ReadGapState>,
    changed: std::sync::Condvar,
}

#[cfg(feature = "test-hooks")]
#[derive(Default)]
struct ReadGapState {
    armed: bool,
    entered: bool,
    released: bool,
}

#[cfg(feature = "test-hooks")]
impl ReadGap {
    /// Holds the next read.
    #[cfg(test)]
    pub(crate) fn arm(&self) {
        *self.state.lock().unwrap_or_else(|p| p.into_inner()) = ReadGapState {
            armed: true,
            ..ReadGapState::default()
        };
    }

    /// Whether a read reached the gap within `wait`.
    #[cfg(test)]
    pub(crate) fn entered_within(&self, wait: Duration) -> bool {
        let s = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let (s, _) = self
            .changed
            .wait_timeout_while(s, wait, |s| !s.entered)
            .unwrap_or_else(|p| p.into_inner());
        s.entered
    }

    /// Lets the held read go on.
    #[cfg(test)]
    pub(crate) fn release(&self) {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .released = true;
        self.changed.notify_all();
    }

    fn pause(&self) {
        let mut s = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if !s.armed {
            return;
        }
        s.armed = false;
        s.entered = true;
        self.changed.notify_all();
        let _held = self
            .changed
            .wait_timeout_while(s, Duration::from_secs(10), |s| !s.released)
            .unwrap_or_else(|p| p.into_inner());
    }
}

/// A node of this node's app that is listed but not live, as the
/// rebalance pass reads it (ADR 0040, section 14, amendment of
/// 2026-11-28): how long since the last write of its node lease, on the
/// writer's clock.
#[derive(Debug, Clone)]
pub(crate) struct AwayNode {
    pub(crate) node: String,
    pub(crate) ago: Duration,
}

impl Cluster {
    /// Whether spread actors are moved home ([`ClusterConfig::rebalance`],
    /// off with placement).
    pub(crate) fn rebalance_on(&self) -> bool {
        self.rebalance
    }

    /// How long a heartbeat stays live (ms): a failed rebalance target is
    /// left out that long.
    pub(crate) fn heartbeat_horizon(&self) -> u64 {
        self.heartbeat_horizon_ms
    }

    /// The rebalance pass's constants.
    pub(crate) fn rebalance_settings(&self) -> wasmkeep_cluster::rebalance::Settings {
        self.rebalance_settings
    }

    /// Whether running actors are moved by load (ADR 0057): the setting,
    /// with placement and rebalancing on.
    pub(crate) fn load_moves_on(&self) -> bool {
        self.load_moves
    }

    /// The constants of moves by load.
    pub(crate) fn load_move_settings(&self) -> wasmkeep_cluster::rebalance::by_load::Settings {
        self.load_move_settings
    }

    /// The live peers of this node's app, with what the rebalance pass
    /// reads of each.
    pub(crate) fn rebalance_peers(&self) -> Vec<RebalancePeer> {
        self.rebalance_view().0
    }

    /// What the rebalance pass reads of the view, from one refresh: the
    /// live peers of this node's app ([`Self::rebalance_peers`]), and the
    /// nodes of the app listed but not live: stopped, fenced, or whose
    /// heartbeat went stale. The pass pauses while one of those wrote its
    /// node lease less than [`wasmkeep_cluster::rebalance::Settings::away`]
    /// ago: judged by that write's date, so a node that restarts reaches
    /// the same answer as one that saw it stop. Both are read under the
    /// view's lock, which a refresh publishes them under: a node coming
    /// back is never read gone from the second and not yet in the first.
    pub(crate) fn rebalance_view(&self) -> (Vec<RebalancePeer>, Vec<AwayNode>) {
        let draining = self
            .control
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .draining
            .clone();
        let now = now_ms();
        let suspects: Vec<String> = {
            let mut s = self.suspects.lock().unwrap_or_else(|p| p.into_inner());
            s.retain(|_, (until, _)| *until > now);
            s.keys().cloned().collect()
        };
        let period = self.heartbeat_every;
        let view = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let peers: Vec<RebalancePeer> = view
            .iter()
            .filter(|(id, peer)| **id != self.node_id && peer.app == self.serves)
            .map(|(id, peer)| RebalancePeer {
                node: id.clone(),
                version: peer.version.clone(),
                drain: peer.drain,
                drain_requested: draining.contains(id),
                reachable: self.address_in(peer).is_some(),
                serving_for: peer.serving_since.map(|s| s.elapsed()),
                load: peer
                    .seen
                    .as_ref()
                    .and_then(|s| s.fresh(period))
                    .map(|l| wasmkeep_cluster::placement::RoomLoad::from(*l)),
                last_load: peer
                    .seen
                    .as_ref()
                    .map(|s| wasmkeep_cluster::placement::RoomLoad::from(s.load)),
                suspected: suspects.contains(id),
                instance: peer.instance.clone(),
                load_moves: peer.can_load_moves,
                usable: peer
                    .seen
                    .as_ref()
                    .and_then(|s| s.usable(period))
                    .map(|l| wasmkeep_cluster::placement::RoomLoad::from(*l)),
                beat: peer.seen.as_ref().map_or_else(String::new, |s| {
                    format!("{}/{}", s.beat.0.as_deref().unwrap_or("-"), s.beat.1)
                }),
                pool_claims: peer.pool_claims.clone(),
            })
            .collect();
        #[cfg(feature = "test-hooks")]
        self.read_gap.pause();
        let away = self
            .away_nodes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(node, written_at)| AwayNode {
                node: node.clone(),
                ago: Duration::from_millis(now.saturating_sub(*written_at)),
            })
            .collect();
        drop(view);
        (peers, away)
    }

    /// A spread actor's home (ADR 0040, section 14): the rendezvous choice
    /// over this node and the peers of its app that serve, are not asked
    /// to drain and can be reached. `None`: this node.
    pub(crate) fn spread_home(&self, address: &ActorAddress) -> Option<String> {
        let peers = self.rebalance_peers();
        let set: Vec<&str> = peers
            .iter()
            .filter(|p| p.drain == Some(DrainState::Serving) && !p.drain_requested && p.reachable)
            .map(|p| p.node.as_str())
            .collect();
        wasmkeep_cluster::rebalance::home(&self.node_id, &set, &encode_address(address))
            .map(str::to_owned)
    }
}
