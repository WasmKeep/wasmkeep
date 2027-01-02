//! Process-wide metrics in the Prometheus text format, served by
//! `serve --metrics-listen` (off by default). Labels are bounded: the
//! node's tenant and app, class names, event kinds and fixed reasons, never
//! actor names.
//!
//! App usage carries only tenant and app plus fixed labels. Services
//! resolve their counters at setup and keep them across guest restarts.
//!
//! Counters and histograms are recorded where things happen; gauges (resident
//! actors, open sockets) are read from the service when scraped.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, RwLock};
use std::time::Duration;

#[derive(Default)]
struct AllocatorMetrics {
    duration: Histogram,
    trims: [AtomicU64; 2],
}

impl AllocatorMetrics {
    fn record(&self, result: wasmkeep_runtime::AllocatorTrim) {
        self.duration.observe(result.duration);
        self.trims[usize::from(result.released)].fetch_add(1, Ordering::Relaxed);
    }

    fn render(&self, out: &mut String) {
        out.push_str("# HELP wasmkeep_allocator_trim_seconds Time inside malloc_trim.\n# TYPE wasmkeep_allocator_trim_seconds histogram\n");
        self.duration
            .render(out, "wasmkeep_allocator_trim_seconds", "");
        out.push_str("# HELP wasmkeep_allocator_trims_total Actual malloc_trim calls by release result.\n# TYPE wasmkeep_allocator_trims_total counter\n");
        for (index, released) in [false, true].into_iter().enumerate() {
            let _ = writeln!(
                out,
                "wasmkeep_allocator_trims_total{{released=\"{released}\"}} {}",
                self.trims[index].load(Ordering::Relaxed)
            );
        }
    }
}

static ALLOCATOR: LazyLock<AllocatorMetrics> = LazyLock::new(AllocatorMetrics::default);

pub(crate) fn allocator_trim(result: wasmkeep_runtime::AllocatorTrim) {
    ALLOCATOR.record(result);
}

static INGRESS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
pub(crate) fn ingress_admission(reason: Option<crate::rate_limit::Rejection>) {
    let index = match reason {
        None => 0,
        Some(crate::rate_limit::Rejection::Quota(_)) => 1,
        Some(crate::rate_limit::Rejection::Capacity) => 2,
        Some(crate::rate_limit::Rejection::InvalidKey) => 3,
    };
    INGRESS[index].fetch_add(1, Ordering::Relaxed);
}

/// Upper bounds of histogram buckets, in seconds.
const BUCKETS: [f64; 14] = [
    0.000_1, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0, 5.0, 30.0,
];

/// [`BUCKETS`] with 0.5, 2 and 2.5 s added, for the histograms that must
/// read a shift between 0.25 s and 30 s (segment uploads, bucket requests,
/// scheduling lag). Kept apart from [`BUCKETS`] because the per-class and
/// per-app histograms share that one, and each added bound is a series per
/// label set.
const WIDE_BUCKETS: [f64; 17] = [
    0.000_1, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0,
    2.5, 5.0, 30.0,
];

/// Fine steps between 0.5 ms and 100 ms, for the witness's round trips and
/// fsyncs (ADR 0046): read against an estimate of about 32 ms, which
/// [`BUCKETS`] cannot place between 25 and 50 ms.
const WITNESS_BUCKETS: [f64; 16] = [
    0.000_5, 0.001, 0.002, 0.004, 0.008, 0.012, 0.016, 0.024, 0.032, 0.040, 0.048, 0.064, 0.1,
    0.25, 1.0, 5.0,
];

/// For what a takeover is made of: from one request to a history of an hour.
const TAKEOVER_BUCKETS: [f64; 13] = [
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 10.0, 20.0, 30.0,
];

/// The upper bounds, in seconds, of a [`Histogram`].
pub(crate) trait Bounds {
    const SECONDS: &'static [f64];
}

/// [`BUCKETS`]: the bounds of most histograms.
#[derive(Debug)]
pub(crate) struct Standard;
impl Bounds for Standard {
    const SECONDS: &'static [f64] = &BUCKETS;
}

/// [`WIDE_BUCKETS`].
#[derive(Debug)]
pub(crate) struct Wide;
impl Bounds for Wide {
    const SECONDS: &'static [f64] = &WIDE_BUCKETS;
}

/// [`TAKEOVER_BUCKETS`].
#[derive(Debug)]
pub(crate) struct Takeover;
impl Bounds for Takeover {
    const SECONDS: &'static [f64] = &TAKEOVER_BUCKETS;
}

/// [`WITNESS_BUCKETS`].
#[derive(Debug)]
pub(crate) struct Fine;
impl Bounds for Fine {
    const SECONDS: &'static [f64] = &WITNESS_BUCKETS;
}

/// A cumulative-bucket histogram of durations.
#[derive(Debug)]
pub(crate) struct Histogram<B: Bounds = Standard> {
    buckets: Vec<AtomicU64>,
    count: AtomicU64,
    sum_ns: AtomicU64,
    bounds: std::marker::PhantomData<fn() -> B>,
}

impl<B: Bounds> Default for Histogram<B> {
    fn default() -> Self {
        Self {
            buckets: B::SECONDS.iter().map(|_| AtomicU64::new(0)).collect(),
            count: AtomicU64::new(0),
            sum_ns: AtomicU64::new(0),
            bounds: std::marker::PhantomData,
        }
    }
}

impl<B: Bounds> Histogram<B> {
    pub(crate) fn observe(&self, d: Duration) {
        let secs = d.as_secs_f64();
        for (bound, bucket) in B::SECONDS.iter().zip(&self.buckets) {
            if secs <= *bound {
                bucket.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        let ns = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        self.sum_ns.fetch_add(ns, Ordering::Relaxed);
    }

    /// Observations so far.
    #[cfg(test)]
    pub(crate) fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    fn render(&self, out: &mut String, name: &str, labels: &str) {
        let sep = if labels.is_empty() { "" } else { "," };
        for (bound, bucket) in B::SECONDS.iter().zip(&self.buckets) {
            let n = bucket.load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"{bound}\"}} {n}");
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {count}");
        let sum = Duration::from_nanos(self.sum_ns.load(Ordering::Relaxed)).as_secs_f64();
        let braces = |s: &str| {
            if s.is_empty() {
                String::new()
            } else {
                format!("{{{s}}}")
            }
        };
        let _ = writeln!(out, "{name}_sum{} {sum}", braces(labels));
        let _ = writeln!(out, "{name}_count{} {count}", braces(labels));
    }
}

/// A cumulative-bucket histogram of counts (events, bytes), with fixed
/// upper bounds.
#[derive(Debug)]
pub(crate) struct Counts {
    bounds: &'static [u64],
    buckets: Vec<AtomicU64>,
    count: AtomicU64,
    sum: AtomicU64,
}

impl Counts {
    fn new(bounds: &'static [u64]) -> Self {
        Self {
            bounds,
            buckets: bounds.iter().map(|_| AtomicU64::new(0)).collect(),
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
        }
    }

    pub(crate) fn observe(&self, v: u64) {
        for (bound, bucket) in self.bounds.iter().zip(&self.buckets) {
            if v <= *bound {
                bucket.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(v, Ordering::Relaxed);
    }

    fn render(&self, out: &mut String, name: &str) {
        self.render_labels(out, name, "");
    }

    fn render_labels(&self, out: &mut String, name: &str, labels: &str) {
        let sep = if labels.is_empty() { "" } else { "," };
        for (bound, bucket) in self.bounds.iter().zip(&self.buckets) {
            let n = bucket.load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"{bound}\"}} {n}");
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {count}");
        let labels = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        let _ = writeln!(
            out,
            "{name}_sum{labels} {}",
            self.sum.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "{name}_count{labels} {count}");
    }
}

/// Upper bounds, in milliseconds, of the histograms of the heartbeats'
/// timing (ADR 0020, amendment of 2026-11-20): fine around the default
/// period (3 s), the lease attempt (2.67 s) and the horizon (10 s).
const HEARTBEAT_MS: [u64; 16] = [
    10, 25, 50, 100, 250, 500, 1_000, 1_500, 2_000, 2_500, 3_000, 4_000, 6_000, 8_000, 10_000,
    15_000,
];

/// A histogram of the heartbeats' timing, in milliseconds.
#[derive(Debug)]
pub(crate) struct HeartbeatMs(Counts);
impl Default for HeartbeatMs {
    fn default() -> Self {
        Self(Counts::new(&HEARTBEAT_MS))
    }
}

impl HeartbeatMs {
    pub(crate) fn observe(&self, d: Duration) {
        self.0
            .observe(u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    }

    pub(crate) fn observe_ms(&self, ms: u64) {
        self.0.observe(ms);
    }

    /// Observations so far.
    #[cfg(test)]
    pub(crate) fn count(&self) -> u64 {
        self.0.count.load(Ordering::Relaxed)
    }
}

/// Fuel units per guest event.
#[derive(Debug)]
pub(crate) struct EventFuel(Counts);
impl Default for EventFuel {
    fn default() -> Self {
        Self(Counts::new(&[
            10_000,
            100_000,
            1_000_000,
            5_000_000,
            10_000_000,
            25_000_000,
            50_000_000,
            100_000_000,
            250_000_000,
            500_000_000,
            1_000_000_000,
            10_000_000_000,
        ]))
    }
}

pub(crate) fn record_event_fuel(app: &str, class: &str, kind: &str, fuel: u64) {
    METRICS
        .event_fuel
        .get_in(app, &[("class", class), ("kind", event_kind(kind))])
        .0
        .observe(fuel);
}

fn event_kind(kind: &str) -> &str {
    match kind {
        "request" => "fetch",
        "alarm" => "alarm",
        "websocket" => "websocket",
        _ => "other",
    }
}

/// Events per batched segment: the bounds of `wasmkeep_segment_events`.
const SEGMENT_EVENT_BOUNDS: &[u64] = &[1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000];
/// Encoded bytes per batched segment: the bounds of
/// `wasmkeep_segment_bytes`, 4 KiB to 256 MiB.
const SEGMENT_BYTE_BOUNDS: &[u64] = &[
    4_096,
    16_384,
    65_536,
    262_144,
    1_048_576,
    4_194_304,
    16_777_216,
    67_108_864,
    268_435_456,
];

/// [`Counts`] of events per segment, on [`SEGMENT_EVENT_BOUNDS`].
#[derive(Debug)]
pub(crate) struct SegmentEvents(Counts);
/// [`Counts`] of bytes per segment, on [`SEGMENT_BYTE_BOUNDS`].
#[derive(Debug)]
pub(crate) struct SegmentBytes(Counts);

impl Default for SegmentEvents {
    fn default() -> Self {
        Self(Counts::new(SEGMENT_EVENT_BOUNDS))
    }
}
impl Default for SegmentBytes {
    fn default() -> Self {
        Self(Counts::new(SEGMENT_BYTE_BOUNDS))
    }
}
impl std::ops::Deref for SegmentEvents {
    type Target = Counts;
    fn deref(&self) -> &Counts {
        &self.0
    }
}
impl std::ops::Deref for SegmentBytes {
    type Target = Counts;
    fn deref(&self) -> &Counts {
        &self.0
    }
}

/// Why a batched actor's next event waited (ADR 0034, section 3): the
/// `reason` of `wasmkeep_batched_waits_total`.
pub(crate) const BATCHED_WAIT_REASONS: [&str; 3] = ["age", "bytes", "budget"];

/// Where a gated event or its answer waited for room: the `at` of
/// `wasmkeep_gated_room_waits_total` (ADR 0067, amendment of 2027-01-01).
pub(crate) const GATED_ROOM_WAITS_AT: [&str; 3] = ["start", "head", "words"];

/// Why a gated answer's body was cut: the `reason` of
/// `wasmkeep_gated_bodies_cut_total` (rules 9 and 10 of that amendment).
pub(crate) const GATED_BODY_CUTS: [&str; 3] = ["reader", "delete", "transaction"];

/// Values keyed by their label set (rendered `k="v",...`, sorted).
#[derive(Debug)]
pub(crate) struct Family<T> {
    entries: RwLock<BTreeMap<String, Arc<T>>>,
}

impl<T> Default for Family<T> {
    fn default() -> Self {
        Self {
            entries: RwLock::new(BTreeMap::new()),
        }
    }
}

impl<T: Default> Family<T> {
    /// The value for these labels, created on first use.
    pub(crate) fn get(&self, labels: &[(&str, &str)]) -> Arc<T> {
        self.get_key(render_labels(labels))
    }

    /// The value for the labels of `app` ([`app_labels`]) then `labels`.
    pub(crate) fn get_in(&self, app: &str, labels: &[(&str, &str)]) -> Arc<T> {
        self.get_key(join_labels(app, &render_labels(labels)))
    }

    fn get_key(&self, key: String) -> Arc<T> {
        if let Some(v) = self
            .entries
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
        {
            return Arc::clone(v);
        }
        let mut entries = self.entries.write().unwrap_or_else(|p| p.into_inner());
        Arc::clone(entries.entry(key).or_default())
    }

    fn each(&self, mut f: impl FnMut(&str, &T)) {
        for (labels, v) in self
            .entries
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
        {
            f(labels, v);
        }
    }
}

fn render_labels(labels: &[(&str, &str)]) -> String {
    let mut out = String::new();
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(k);
        out.push_str("=\"");
        for c in v.chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '\n' => out.push_str("\\n"),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    out
}

/// The node a metrics page is about: the app it serves (ADR 0022) and, in
/// a cluster, its node id. Without actors, the implicit app
/// `default/default` and no node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// The app's tenant.
    pub tenant: String,
    /// The app, within its tenant.
    pub app: String,
    /// The node id, or empty when not in a cluster.
    pub node: String,
}

impl Default for Identity {
    fn default() -> Self {
        Self {
            tenant: "default".into(),
            app: crate::cluster::IMPLICIT_APP_NAME.into(),
            node: String::new(),
        }
    }
}

impl Identity {
    /// `tenant="...",app="..."`, in front of a class's labels.
    fn app_labels(&self) -> String {
        render_labels(&[("tenant", &self.tenant), ("app", &self.app)])
    }
}

/// The labels of `app` ([`app_labels`]) then `labels`, as a series renders
/// them.
pub(crate) fn labels_in(app: &str, labels: &[(&str, &str)]) -> String {
    join_labels(app, &render_labels(labels))
}

/// `front` then `labels`, either possibly empty.
fn join_labels(front: &str, labels: &str) -> String {
    match (front.is_empty(), labels.is_empty()) {
        (true, _) => labels.to_owned(),
        (_, true) => front.to_owned(),
        _ => format!("{front},{labels}"),
    }
}

/// Everything WasmKeep counts.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    usage: Family<usage::Usage>,
    pub(crate) unattributed: Arc<usage::BucketUsage>,
    pub(crate) witness_errors: AtomicU64,
    pub(crate) witness_no_room: AtomicU64,
    /// Writes of a tenure with a witness that the witness held but that
    /// waited for the bucket at the backlog's bounds (ADR 0046).
    pub(crate) witness_backlog_waits: AtomicU64,
    /// Takeovers that waited for a tail's store, by reason (ADR 0046).
    pub(crate) witness_takeover_waits: Family<AtomicU64>,
    /// Second writes of an ownership record by its holder, by why, by
    /// what the record then names and by outcome (ADR 0046).
    pub(crate) witness_rewrites: Family<AtomicU64>,
    /// Levels that came back on the store their record names, with no
    /// record write (ADR 0046).
    pub(crate) witness_resumes: AtomicU64,
    /// Acquisitions whose record was not set below its generation, which
    /// none should write: the tenure falls back to counting that record as
    /// its "no witness" (ADR 0046, #684).
    pub(crate) witness_acquired_not_set_below: AtomicU64,
    /// Backlogs of holds given up here, by what became of them
    /// (`cluster::owner_tails`): `kept`, `no_room` (one not kept, or dropped
    /// for a later one), `expired`.
    pub(crate) owner_tails: Family<AtomicU64>,
    /// Tails resolved, by how (`covered`, `uploaded`, or `kept`: from what this
    /// node kept, its witness silent), and the segments a takeover uploaded
    /// from a witness (ADR 0046).
    pub(crate) witness_tails: Family<AtomicU64>,
    pub(crate) witness_tail_segments: AtomicU64,
    /// Takeovers that sealed a tail's store and start uploading what it
    /// returned (ADR 0046).
    pub(crate) witness_tails_started: AtomicU64,
    /// Tenures a witness store's sweep judged, by outcome
    /// ([`WITNESS_SWEEP_OUTCOMES`]), and the bytes it dropped (ADR 0046).
    pub(crate) witness_sweeps: Family<AtomicU64>,
    pub(crate) witness_swept_bytes: AtomicU64,
    /// Takeovers this node started for writes only its store held, by outcome
    /// (`home`, `failed`; ADR 0046, amendment of 2026-12-25).
    pub(crate) witness_owed: Family<AtomicU64>,
    /// For each app that has some, since when writes are owed that no try
    /// brought home.
    pub(crate) witness_owed_since:
        std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
    /// Pages of ownership record keys its sweep listed for the names behind
    /// digests.
    pub(crate) witness_name_pages: AtomicU64,
    /// Witness calls this node's store answered, by call and answer kind
    /// ([`WITNESS_CALLS`], [`WITNESS_ANSWERS`]): plain atomics, so the
    /// store's answer takes no lock of the metrics.
    pub(crate) witness_calls: [[AtomicU64; WITNESS_ANSWERS.len()]; WITNESS_CALLS.len()],
    /// The round trip of each witness call this node made that was
    /// answered, by call ([`WITNESS_CALLS`]).
    pub(crate) witness_call_seconds: [Histogram<Fine>; WITNESS_CALLS.len()],
    /// The time this node's witness store spent in fsyncs for one call
    /// that wrote anything.
    pub(crate) witness_fsync_seconds: Histogram<Fine>,
    /// Events run, by class, kind (`request`, `alarm`, `websocket`, `init`)
    /// and outcome (`ok`, `failed`); rendered with the node's tenant and app.
    pub(crate) events: Family<AtomicU64>,
    /// How long guest events ran, by class and duration kind (fetch,
    /// alarm, websocket, other), with tenant and app.
    pub(crate) event_seconds: Family<Histogram>,
    pub(crate) event_fuel: Family<EventFuel>,
    /// Accepted guest-event jobs waiting for their mailbox turn, by class.
    pub(crate) mailbox_wait_seconds: Family<Histogram>,
    pub(crate) mailbox_host_work_seconds: Family<Histogram>,
    pub(crate) alarm_stale_hints: Family<AtomicU64>,
    /// Alarm deliveries an actor's mailbox ran, by class and outcome
    /// (`ran`, `stale`, `duplicate`, `deferred`), with tenant and app.
    pub(crate) alarm_deliveries: Family<AtomicU64>,
    /// Batched event boundaries gating the next guest event, by class.
    pub(crate) event_start_rule_wait_seconds: Family<Histogram>,
    /// Events stopped by the host, by reason (`wall`, `lease`, `replica`).
    pub(crate) cuts: Family<AtomicU64>,
    /// Instantiating an actor's component (wake or first request).
    pub(crate) instantiate_seconds: Histogram,
    /// Actors brought into memory (created or woken).
    pub(crate) activations: AtomicU64,
    /// Actors that left memory (hibernated, evicted, deleted or shut down).
    pub(crate) hibernations: AtomicU64,
    /// Requests and calls not run because their sender had gone while they
    /// waited.
    pub(crate) requests_abandoned: AtomicU64,
    /// Requests and calls sent to the node that owns the actor, by kind
    /// (`request`, `websocket`, `call`).
    pub(crate) forwards: Family<AtomicU64>,
    /// Placement at wake-up (ADR 0041, section 11), each with its app:
    /// decisions that sent an event, by `kind` and `outcome`.
    pub(crate) placements: Family<AtomicU64>,
    /// Placed events received, by `outcome`.
    pub(crate) placements_received: Family<AtomicU64>,
    /// Placeable wake-ups kept here, by `reason`.
    pub(crate) placement_kept: Family<AtomicU64>,
    /// Wake-ups of an actor kept apart from a companion held here (ADR
    /// 0041, amendment of 2026-11-22), by `outcome`.
    pub(crate) placement_apart: Family<AtomicU64>,
    /// 1 while this node may not read how an app is encrypted (ADR 0051).
    pub(crate) state_keys_denied: Family<AtomicU64>,
    /// Whether this node seals an app's old history again (ADR 0051, section 7; a
    /// gauge).
    pub(crate) resealing: Family<AtomicU64>,
    /// What came of the actors that pass looked at, by `outcome`.
    pub(crate) resealed_actors: Family<AtomicU64>,
    /// The actors it is not done with, by `state` (a gauge).
    pub(crate) reseal_actors: Family<AtomicU64>,
    /// Sleeping actors that the pass took to stamp their history (ADR 0068), by `outcome`.
    pub(crate) proved_actors: Family<AtomicU64>,
    /// Those whose record does not say yet what their history is, by `state` (a gauge).
    pub(crate) unproven_actors: Family<AtomicU64>,
    /// Objects that an encrypted app takes no more, left out of its actors' restores
    /// (ADR 0051, section 7).
    pub(crate) left_out: Family<AtomicU64>,
    /// Ownership records written once more before the actor ran, by outcome (ADR 0068).
    pub(crate) anchors: Family<AtomicU64>,
    /// Objects of earlier holds that an ownership record leaves out (ADR 0068).
    pub(crate) late_objects: Family<AtomicU64>,
    /// Objects of the history of an app that this node refuses for its
    /// encryption, not written (ADR 0051).
    pub(crate) sealed_writes_refused: Family<AtomicU64>,
    /// Wake-ups of a spread actor, a big room's edge (ADR 0040, amendment
    /// of 2026-11-22), by `outcome`.
    pub(crate) placement_spread: Family<AtomicU64>,
    /// This node id's fill in thousandths, by `kind` (a gauge).
    pub(crate) placement_fill: Family<AtomicU64>,
    /// The spread actors this node holds whose home is another node (ADR
    /// 0040, section 14; a gauge).
    pub(crate) rebalance_misplaced: Family<AtomicU64>,
    /// Rebalance moves that ended, by `outcome`.
    pub(crate) rebalance_moves: Family<AtomicU64>,
    /// Sockets rebalance moves closed with 1012.
    pub(crate) rebalance_sockets_closed: Family<AtomicU64>,
    /// 1 for the reason the rebalance pass is paused, 0 for the others (a
    /// gauge, by `reason`).
    pub(crate) rebalance_paused: Family<AtomicU64>,
    /// Moves by load started (ADR 0057).
    pub(crate) load_moves_started: Family<AtomicU64>,
    /// Moves by load that ended, by `outcome`.
    pub(crate) load_moves: Family<AtomicU64>,
    /// Passes above in which an actor or the node was held back by a
    /// limit, by `reason`.
    pub(crate) load_moves_kept: Family<AtomicU64>,
    /// 1 for the reason moves by load are paused (a gauge, by `reason`).
    pub(crate) load_moves_paused: Family<AtomicU64>,
    /// For how long this node has been above, in seconds (a gauge; 0 when
    /// it is not).
    pub(crate) load_moves_above_seconds: Family<AtomicU64>,
    /// Sockets moves by load closed with 1012.
    pub(crate) load_moves_sockets_closed: Family<AtomicU64>,
    /// Requests kept until a dead node's actor could be taken over, by
    /// kind (`request`, `websocket`) and how the wait ended.
    pub(crate) failover_waits: Family<AtomicU64>,
    /// `exec-durable`, from the call to durable.
    pub(crate) durable_write_seconds: Histogram,
    /// One listing of the cluster's heartbeats, with the view and pins it
    /// refreshes (every heartbeat period, and early on an unknown pin).
    /// Fences run apart.
    pub(crate) listing_seconds: Histogram,
    /// One read of a peer's heartbeat object (ms), timed out ones at the
    /// read attempt: this node's side of how late a heartbeat is seen.
    pub(crate) heartbeat_read_ms: HeartbeatMs,
    /// How old each peer's heartbeat was when this node applied it (ms,
    /// this clock less its `written_at`): the writer's period and write
    /// latency, this node's read latency, and the clocks' difference.
    pub(crate) heartbeat_age_ms: HeartbeatMs,
    /// Reads of a peer's heartbeat that failed or timed out: that peer is
    /// kept as last read, trusted until its own horizon.
    pub(crate) heartbeat_read_failures: AtomicU64,
    /// Peers' heartbeats read before the next round because the trust in
    /// them would have ended before that round could land.
    pub(crate) heartbeat_early_reads: AtomicU64,
    /// One object a restore read from the bucket (a segment or a
    /// snapshot), from its request to its last byte, resends included.
    pub(crate) restore_read_seconds: Histogram,
    /// The parts of each restore ([`RESTORE_PARTS`]).
    pub(crate) restore_part_seconds: [Histogram<Takeover>; RESTORE_PARTS.len()],
    /// How long after a dead node's actors were free this node had fenced it, and
    /// took each of them ([`TAKEOVER_STEPS`]).
    pub(crate) takeover_seconds: [Histogram<Takeover>; TAKEOVER_STEPS.len()],
    /// Objects read before their actor was taken over, by `outcome`: `read`,
    /// then `used` by a restore or `dropped`.
    pub(crate) early_objects: Family<AtomicU64>,
    /// Restores from the bucket that failed or ran out of time: the event
    /// that woke the actor was refused, and the next one restores again.
    pub(crate) restore_failures: AtomicU64,
    /// Node lease writes that reached the bucket (ADR 0020): the heartbeat,
    /// one bucket write each.
    pub(crate) node_lease_writes: AtomicU64,
    /// Node lease writes that failed or timed out: with the defaults, two
    /// in a row (a write every 3 s, valid for 8 s) and the lease runs out.
    pub(crate) node_lease_failures: AtomicU64,
    /// Node lease writes whose condition failed although the lease is still
    /// this process's, by what the re-read `found`: `landed` (an earlier
    /// write, its answer lost), `unchanged` or `older` (`NotNewer`).
    pub(crate) node_lease_conflicts: Family<AtomicU64>,
    /// Node lease reads made to judge an ownership record that returned a
    /// body behind the newest known state (ADR 0020, lease reads): read
    /// again. Excludes live bodies read across a fence of the same instance
    /// and date.
    pub(crate) lease_reads_behind: AtomicU64,
    /// Judgements refused after all reads fell behind, at least one stale.
    pub(crate) lease_reads_stale: AtomicU64,
    /// Newest lease bodies replaced by an older one after no read
    /// confirmed them for ttl plus grace.
    pub(crate) lease_reads_unpinned: AtomicU64,
    /// One node lease write, from its send to its answer (ms): the
    /// writer's side of how late peers see this node's heartbeat.
    pub(crate) node_lease_write_ms: HeartbeatMs,
    /// Fences this node wrote over another node's lease (ADR 0020): that
    /// node stopped writing it for longer than its ttl plus grace.
    pub(crate) node_fences: AtomicU64,
    /// Hellos from peers that just started (ADR 0011, amendment of
    /// 2026-11-14): each asks for a listing of `nodes/` at once.
    pub(crate) hellos_received: AtomicU64,
    /// Ownership records this node released after its own lease ran out,
    /// before its lease task saw the lapse (ADR 0020, section 1): another
    /// node may take those actors at once, without a fence.
    pub(crate) releases_after_lapse: AtomicU64,
    /// Alarm deliveries rescheduled after mailbox capacity or queue refusal.
    pub(crate) alarm_admission_retries: AtomicU64,
    /// Alarm deliveries the mailbox dropped (the actor failed to start, or
    /// the event stopped before answering), rescheduled with backoff.
    pub(crate) alarm_dropped_deliveries: AtomicU64,
    /// Requests to the bucket, by operation (`get`, `head`, `put`, `delete`,
    /// `list`, `copy`, `rename`, `multipart`), status (`ok`,
    /// `not_found`, `precondition`, `error`) and the family of the key
    /// ([`crate::counted_store::FAMILIES`]).
    pub(crate) bucket_requests: Family<AtomicU64>,
    pub(crate) trace_spans_dropped: AtomicU64,
    pub(crate) trace_exports: Family<AtomicU64>,
    /// How long each bucket request took, by operation and status
    /// (the labels of `bucket_requests` but its `family`).
    pub(crate) bucket_request_seconds: Family<Histogram<Wide>>,
    bucket_pools: RwLock<Vec<std::sync::Weak<dyn BucketPool>>>,
    bucket_slow_closed: AtomicU64,
    bucket_first_byte: Histogram<Wide>,
    /// How much later than asked the runtime woke the probe task.
    pub(crate) runtime_schedule_lag_seconds: Histogram<Wide>,
    /// Actors this node acquired whose ownership record still named another
    /// node, found free because that node's process was fenced, released or
    /// replaced (see `Hold::previous`, ADR 0020).
    pub(crate) failovers: AtomicU64,
    /// Lines the process could not queue or write to stderr.
    log_lines_dropped: AtomicU64,
    /// Lines guests printed that reached the node's log.
    pub(crate) guest_log_lines: AtomicU64,
    /// Lines guests printed that were dropped (over the line rate).
    pub(crate) guest_log_dropped: AtomicU64,
    /// Objects of actors' history deleted by garbage collection (ADR 0012).
    pub(crate) history_collected: AtomicU64,
    /// Garbage-collection passes that failed (a bucket error); the next
    /// snapshot tries again.
    pub(crate) history_collect_failures: AtomicU64,
    /// Snapshot uploads that were not acknowledged (given up; one may
    /// still land later): a periodic one is tried again, see
    /// `Replica::snapshot_due`.
    pub(crate) snapshot_upload_failures: AtomicU64,
    /// Idle snapshots taken at hibernation (ADR 0042, section 2), by
    /// `outcome` ([`IDLE_SNAPSHOT_OUTCOMES`]).
    pub(crate) idle_snapshots: Family<AtomicU64>,
    /// Idle passes a retention window after a release (ADR 0042, section
    /// 3), by `outcome` ([`IDLE_COMPACTION_OUTCOMES`]).
    pub(crate) idle_compactions: Family<AtomicU64>,
    pub(crate) idle_sweep: Family<AtomicU64>,
    /// What the removal of released node leases did (ADR 0020, amendment
    /// of 2026-11-27), by `outcome` ([`LEASE_REMOVAL_OUTCOMES`]).
    pub(crate) lease_removals: Family<AtomicU64>,
    /// Idle passes not queued because the queue was full (ADR 0042).
    pub(crate) idle_passes_dropped: AtomicU64,
    /// Node calls refused because the record of used signatures was full,
    /// by record (`calls`; `control`, takes and alarm hand-offs; `ingress`, charged proofs).
    pub(crate) signatures_refused_full: Family<AtomicU64>,
    /// Signed calls on the public port in refuse mode (refused anyway) not
    /// recorded because their record was full: nothing else is refused.
    pub(crate) signatures_public_dropped: AtomicU64,
    /// Node calls refused because they were signed before this node
    /// started (a replay, or the sender's clock behind).
    pub(crate) signatures_before_start: AtomicU64,
    /// Node calls refused because their signature did not hold: bad,
    /// expired, or made for another node id.
    pub(crate) signatures_bad: AtomicU64,
    /// Actor requests and upgrades refused by the hop marker check.
    pub(crate) unverified_markers_refused: AtomicU64,
    /// WebSockets this node closed with 1012 because it no longer owned
    /// their actor, by how it found out (`event`, `sweep`, `lease_lapse`,
    /// `drain`, `move`).
    pub(crate) websocket_owner_closes: Family<AtomicU64>,
    /// Messages an actor's `send` was refused with backpressure because
    /// a queued-byte ceiling was reached, by `scope` (`socket`, `app`,
    /// `process`, `channel`: a channel socket's allowance, `client`: one
    /// client address's share of its app's).
    pub(crate) socket_queue_refused: Family<AtomicU64>,
    /// Channel sockets open now (ADR 0050), a gauge.
    pub(crate) channel_sockets: AtomicU64,
    /// Channels open now, by `leg` (`local`, `relayed`), a gauge.
    pub(crate) channels: Family<AtomicU64>,
    /// Channel handshakes, by `outcome` ([`CHANNEL_HANDSHAKE_OUTCOMES`]).
    pub(crate) channel_handshakes: Family<AtomicU64>,
    /// Channel subscribes, by `outcome` ([`CHANNEL_SUBSCRIBE_OUTCOMES`]).
    pub(crate) channel_subscribes: Family<AtomicU64>,
    /// Channels closed, by `reason` ([`CHANNEL_CLOSE_REASONS`]).
    pub(crate) channel_closes: Family<AtomicU64>,
    /// Channel sockets closed, by `reason` ([`CHANNEL_SOCKET_CLOSE_REASONS`]).
    pub(crate) channel_socket_closes: Family<AtomicU64>,
    /// Actor deletes recorded, by `how` (ADR 0028).
    pub(crate) actor_deletes: Family<AtomicU64>,
    /// Actor deletes that failed to be recorded, by `how`.
    pub(crate) actor_delete_failures: Family<AtomicU64>,
    /// Sweep records the blob sweep acted on, by app and `outcome` (ADR
    /// 0030, section 7).
    pub(crate) blob_sweeps: Family<AtomicU64>,
    /// Files in the clear that this node came to write back encrypted, by app and `outcome`
    /// (ADR 0063, section 8).
    pub(crate) files_sealed_again: Family<AtomicU64>,
    /// File calls, by app, `op` and `outcome`.
    pub(crate) blob_ops: Family<AtomicU64>,
    pub(crate) blob_unanswered: Family<AtomicU64>,
    /// Bytes of files through the host, by app and `direction`.
    pub(crate) blob_bytes: Family<AtomicU64>,
    /// Links made, by app and `kind`.
    pub(crate) blob_links: Family<AtomicU64>,
    /// Node-link requests answered, by app and `outcome`.
    pub(crate) blob_node_links: Family<AtomicU64>,
    /// The last hourly count of an app's files: bytes, and files.
    pub(crate) blob_stored_bytes: Family<AtomicU64>,
    pub(crate) blob_stored_files: Family<AtomicU64>,
    /// 1 when downloads are presigned (the start proof passed), else 0:
    /// the process's.
    pub(crate) blob_links_mode: AtomicU64,
    /// Idle-expiry passes this node ran as the collector (ADR 0028).
    pub(crate) expiry_passes: AtomicU64,
    /// Idle actors those passes found (candidates acted on).
    pub(crate) expiry_candidates: AtomicU64,
    /// Records past their limit the last pass listed (#479), 0 while this
    /// node does not collect.
    pub(crate) expiry_due: AtomicU64,
    /// Candidates kept, by `reason` (ADR 0028): the record `changed` since
    /// the listing (a wake), an `alarm` or a `socket`, the actor `active`
    /// here, or the expiry `failed`.
    pub(crate) expiry_kept: Family<AtomicU64>,
    /// Records of ended actors removed (ADR 0054), by `by`: the removal
    /// `pass`, idle `expiry` inline, or a `finisher` of a stale mark.
    pub(crate) records_removed: Family<AtomicU64>,
    /// Local copies reclaimed and their bytes, by reason (ADR 0054).
    pub(crate) local_reclaimed: Family<AtomicU64>,
    pub(crate) local_reclaimed_bytes: Family<AtomicU64>,
    /// The copies restores set aside on this node's disk, and their bytes,
    /// at the last hourly count (ADR 0054, amendment 33).
    pub(crate) local_copies: Family<AtomicU64>,
    pub(crate) local_copies_bytes: Family<AtomicU64>,
    /// Ownership records the WebSocket owner sweep read.
    pub(crate) websocket_sweep_reads: AtomicU64,
    /// Ownership records the WebSocket owner sweep could not decode and
    /// passed over, by `read` (`owner`, `parked`).
    pub(crate) websocket_sweep_unreadable: Family<AtomicU64>,
    /// Waits for a slow read of an ownership record that were cut short, too
    /// many waiting for one ([`crate::actor`]'s `slow_routes`).
    pub(crate) slow_routes_cut: AtomicU64,
    /// Connections closed because the peer took nothing of a waiting write
    /// for the write-idle limit, on any port.
    pub(crate) write_idle_cuts: AtomicU64,
    /// Connections to the HTTPS port, by `outcome`: `ok`, `failed`,
    /// `timed_out`, `address_full`.
    pub(crate) https_connections: Family<AtomicU64>,
    /// Attempts to order a certificate, by `name` and `outcome`: `ordered`, `failed`.
    pub(crate) certificate_orders: Family<AtomicU64>,
    /// Records kept for actors that hibernated with sockets open (a gauge,
    /// ADR 0024).
    pub(crate) parked_records: AtomicU64,
    /// Wakes of a parked actor on its node (ADR 0024).
    pub(crate) parked_wakes: AtomicU64,
    /// Parked records released, by `reason` (`last_socket`, `drain`,
    /// `move`, `lapse`, `stop`).
    pub(crate) parked_releases: Family<AtomicU64>,
    /// Events whose writes were committed but not acknowledged when a
    /// batched hold ended without a flush, by `reason`
    /// ([`PLAIN_DROP_REASONS`], ADR 0034, section 10). A strict hold never
    /// counts here.
    pub(crate) plain_events_dropped: Family<AtomicU64>,
    /// The oldest uncaptured commit's age at each batched capture (ADR
    /// 0034, section 16).
    pub(crate) unsent_age_seconds: Histogram,
    /// Events per batched segment.
    pub(crate) segment_events: SegmentEvents,
    /// Encoded bytes per batched segment.
    pub(crate) segment_bytes: SegmentBytes,
    /// Segment uploads acknowledged, first PUT to acknowledgement,
    /// resends included.
    pub(crate) segment_upload_seconds: Histogram<Wide>,
    /// PUTs of a segment sent again after a failure, a stall or a race.
    pub(crate) segment_upload_retries: AtomicU64,
    /// Segment uploads given up (not acknowledged).
    pub(crate) segment_upload_failures: AtomicU64,
    /// The event-start rule acting, by `reason` ([`BATCHED_WAIT_REASONS`]).
    pub(crate) batched_waits: Family<AtomicU64>,
    /// How long a batched `flush` (or `exec-durable`'s flush) took.
    pub(crate) flush_seconds: Histogram,
    /// How long an answer of a gated actor waited for the bucket before
    /// it was told (ADR 0067).
    pub(crate) gated_answer_wait_seconds: Histogram,
    /// Answers of gated actors told "unknown" in place of what the guest
    /// answered, by `reason` ([`crate::replica::SHUT_REASONS`]).
    pub(crate) gated_answers_unknown: Family<AtomicU64>,
    /// Waits for room in the gates, by `at` ([`GATED_ROOM_WAITS_AT`]).
    pub(crate) gated_room_waits: Family<AtomicU64>,
    /// How long those waits took, however they ended.
    pub(crate) gated_room_wait_seconds: Histogram,
    /// Bodies of gated answers that broke off or were refused, by `reason`
    /// ([`GATED_BODY_CUTS`]).
    pub(crate) gated_bodies_cut: Family<AtomicU64>,
    /// Front requests (ADR 0023), by outcome (`ok`, `busy`,
    /// `unconfigured`, `cpu_budget`, `wall`, `trap`, `no_response`); rendered with
    /// the node's tenant and app.
    pub(crate) front_requests: Family<AtomicU64>,
    asset_requests: Family<AtomicU64>,
    asset_fetches: Family<AtomicU64>,
    asset_bytes: Family<AtomicU64>,
    asset_cache: Family<AtomicU64>,
    /// How long front requests took, to the response's last byte; rendered
    /// with the node's tenant and app.
    pub(crate) front_request_seconds: Family<Histogram>,
    /// Guest CPU time each front request was charged against its budget,
    /// instantiation included; rendered with the node's tenant and app.
    pub(crate) front_cpu_seconds: Family<Histogram>,
    /// Wasmtime fuel each front request consumed, when measured.
    pub(crate) front_fuel: Family<EventFuel>,
    /// Front requests running now (a gauge).
    pub(crate) front_slots_in_use: AtomicU64,
    /// `actors.call` from the front, by outcome (`ok`, `busy`, `timeout`,
    /// `failed`); rendered with the node's tenant and app.
    pub(crate) front_calls: Family<AtomicU64>,
    /// Requests, WebSocket upgrades and actor calls refused, by [`Refusal`].
    pub(crate) admission_refused: [AtomicU64; Refusal::ALL.len()],
    /// Of those, the events the node could not run now, by
    /// [`Unavailable`] cause (#663).
    pub(crate) admission_unavailable: [AtomicU64; Unavailable::ALL.len()],
    /// Connector calls (ADR 0032, section 11), by binding, kind and
    /// outcome ([`CONNECT_CALL_OUTCOMES`]), under their app's labels.
    pub(crate) connect_calls: Family<AtomicU64>,
    /// How long connector calls took, waiting for a connection included.
    pub(crate) connect_call_seconds: Family<Histogram>,
    /// Pool connections by binding and state (`idle`, `in_use`,
    /// `closing`): a gauge kept by deltas, so two pools of one binding
    /// overlapping during a rotation add up.
    pub(crate) connect_pool_connections: Family<std::sync::atomic::AtomicI64>,
    /// How long connector calls waited for a connection.
    pub(crate) connect_pool_wait_seconds: Family<Histogram>,
    /// Connects, by binding and outcome (`ok`, `refused`, `tls`, `auth`,
    /// `failed`).
    pub(crate) connect_connects: Family<AtomicU64>,
    /// Connector calls that failed, by binding, kind and `error`
    /// ([`CONNECT_ERRORS`]).
    pub(crate) connect_errors: Family<AtomicU64>,
    /// Changes of server a binding followed, by binding and `change`
    /// ([`CONNECT_FAILOVER_CHANGES`]).
    pub(crate) connect_failovers: Family<AtomicU64>,
    /// Each binding's breaker: 0 closed, 1 open, 2 half-open.
    pub(crate) connect_breaker_state: Family<std::sync::atomic::AtomicI64>,
    /// Times a binding's breaker opened.
    pub(crate) connect_breaker_trips: Family<AtomicU64>,
    /// PostgreSQL connections lent to open transactions (a gauge kept by
    /// deltas).
    pub(crate) connect_lent_connections: Family<std::sync::atomic::AtomicI64>,
    /// How long `begin` waited for a connection.
    pub(crate) connect_begin_wait_seconds: Family<Histogram>,
    /// How long a rollback the node sent took, until its connection was
    /// given back or closed.
    pub(crate) connect_rollback_seconds: Family<Histogram>,
    /// Transactions rolled back, by binding and `reason`
    /// ([`CONNECT_ROLLBACK_REASONS`]).
    pub(crate) connect_rollbacks: Family<AtomicU64>,
    /// A binding's `pool-total` in the version this node runs (ADR 0055).
    pub(crate) connect_pool_total: Family<std::sync::atomic::AtomicI64>,
    /// This node's claim for a binding with a total, by `state`
    /// ([`CONNECT_CLAIM_STATES`]).
    pub(crate) connect_pool_claim: Family<std::sync::atomic::AtomicI64>,
    /// The sum of the claims that count, as of this node's last listing.
    pub(crate) connect_pool_claims_sum: Family<std::sync::atomic::AtomicI64>,
    /// Raises asked, by `outcome` ([`CONNECT_RAISE_OUTCOMES`]).
    pub(crate) connect_pool_raises: Family<AtomicU64>,
    /// Calls answered `unavailable("no pool share")`.
    pub(crate) connect_no_share: Family<AtomicU64>,
}

/// The `state` of `wasmkeep_connect_pool_claim` (ADR 0055, section 11):
/// the node's bound, a raise written and not yet confirmed, and what the
/// split gives it.
pub(crate) const CONNECT_CLAIM_STATES: [&str; 3] = ["confirmed", "asked", "part"];

/// The `outcome` of `wasmkeep_connect_pool_raises_total`: the sum fit, it
/// did not, or a lease that counts shows no claim.
pub(crate) const CONNECT_RAISE_OUTCOMES: [&str; 3] = ["confirmed", "refused", "unknown"];

/// The `error` of `wasmkeep_connect_errors_total`: the failure's kind,
/// never its text.
pub(crate) const CONNECT_ERRORS: [&str; 11] = [
    "not_allowed",
    "unavailable",
    "timeout",
    "unknown_outcome",
    "too_large",
    "sql",
    "server",
    "no_responders",
    "jetstream",
    "bucket",
    "conflict",
];

/// The `change` of `wasmkeep_connect_failovers_total`: `primary` (a new
/// connection went to another host than the last, as the primary of a
/// PostgreSQL, MySQL or Redis Sentinel binding), `server` (the same for a
/// NATS or Redis binding listing several servers), `topology` (a Redis
/// cluster's map replaced by a different one) and `moved` (a slot moved by
/// a `MOVED` redirect).
pub(crate) const CONNECT_FAILOVER_CHANGES: [&str; 4] = ["primary", "server", "topology", "moved"];

/// The `reason` of `wasmkeep_connect_rollbacks_total`.
pub(crate) const CONNECT_ROLLBACK_REASONS: [&str; 7] = [
    "rollback",
    "timeout",
    "event_end",
    "dropped",
    "commit_refused",
    "broken",
    "closed",
];

/// The `outcome` of `wasmkeep_connect_calls_total` (ADR 0032, section 11).
pub(crate) const CONNECT_CALL_OUTCOMES: [&str; 7] = [
    "ok",
    "error",
    "not_allowed",
    "unavailable",
    "timeout",
    "unknown_outcome",
    "too_large",
];

/// One connector call of `app` ([`app_labels`]) on `binding` (a declared
/// one, or the fixed label for any other name), ended with `outcome`
/// after `elapsed`. No part of a URL, no SQL, ever.
pub(crate) fn connect_call(app: &str, binding: &str, kind: &str, outcome: &str, elapsed: Duration) {
    debug_assert!(CONNECT_CALL_OUTCOMES.contains(&outcome), "{outcome}");
    inc(&METRICS.connect_calls.get_in(
        app,
        &[("binding", binding), ("kind", kind), ("outcome", outcome)],
    ));
    METRICS
        .connect_call_seconds
        .get_in(app, &[("binding", binding), ("kind", kind)])
        .observe(elapsed);
}

/// How long a connector call of `app` waited for a connection of
/// `binding`.
pub(crate) fn connect_pool_wait(app: &str, binding: &str, waited: Duration) {
    METRICS
        .connect_pool_wait_seconds
        .get_in(app, &[("binding", binding)])
        .observe(waited);
}

/// `delta` connections of `binding` entered (or left, negative) `state`.
pub(crate) fn connect_pool(app: &str, binding: &str, state: &str, delta: i64) {
    METRICS
        .connect_pool_connections
        .get_in(app, &[("binding", binding), ("state", state)])
        .fetch_add(delta, Ordering::Relaxed);
}

/// One connect of `binding`, ended with `outcome`.
pub(crate) fn connect_connect(app: &str, binding: &str, outcome: &str) {
    inc(&METRICS
        .connect_connects
        .get_in(app, &[("binding", binding), ("outcome", outcome)]));
}

/// One connector call of `binding` that failed with `error`
/// ([`CONNECT_ERRORS`]).
pub(crate) fn connect_error(app: &str, binding: &str, kind: &str, error: &str) {
    debug_assert!(CONNECT_ERRORS.contains(&error), "{error}");
    inc(&METRICS.connect_errors.get_in(
        app,
        &[("binding", binding), ("kind", kind), ("error", error)],
    ));
}

/// `n` changes of server of `binding` ([`CONNECT_FAILOVER_CHANGES`]).
pub(crate) fn connect_failover(app: &str, binding: &str, change: &str, n: u64) {
    debug_assert!(CONNECT_FAILOVER_CHANGES.contains(&change), "{change}");
    METRICS
        .connect_failovers
        .get_in(app, &[("binding", binding), ("change", change)])
        .fetch_add(n, Ordering::Relaxed);
}

/// `binding`'s breaker is now at `value` (0 closed, 1 open, 2 half-open).
pub(crate) fn connect_breaker(app: &str, binding: &str, value: i64) {
    METRICS
        .connect_breaker_state
        .get_in(app, &[("binding", binding)])
        .store(value, Ordering::Relaxed);
}

/// `binding`'s breaker opened.
pub(crate) fn connect_breaker_trip(app: &str, binding: &str) {
    inc(&METRICS
        .connect_breaker_trips
        .get_in(app, &[("binding", binding)]));
}

/// `delta` connections of `binding` lent to (or given back by) transactions.
pub(crate) fn connect_lent(app: &str, binding: &str, delta: i64) {
    METRICS
        .connect_lent_connections
        .get_in(app, &[("binding", binding)])
        .fetch_add(delta, Ordering::Relaxed);
}

/// A binding's total (ADR 0055) on this node.
pub(crate) fn connect_pool_total(app: &str, binding: &str, total: u32) {
    METRICS
        .connect_pool_total
        .get_in(app, &[("binding", binding)])
        .store(i64::from(total), Ordering::Relaxed);
}

/// This node's claim for `binding` in `state` ([`CONNECT_CLAIM_STATES`]).
pub(crate) fn connect_pool_claim(app: &str, binding: &str, state: &str, claim: u32) {
    debug_assert!(CONNECT_CLAIM_STATES.contains(&state), "{state}");
    METRICS
        .connect_pool_claim
        .get_in(app, &[("binding", binding), ("state", state)])
        .store(i64::from(claim), Ordering::Relaxed);
}

/// The sum of the claims that count for `binding`, as last listed.
pub(crate) fn connect_pool_claims_sum(app: &str, binding: &str, sum: u64) {
    METRICS
        .connect_pool_claims_sum
        .get_in(app, &[("binding", binding)])
        .store(i64::try_from(sum).unwrap_or(i64::MAX), Ordering::Relaxed);
}

/// A raise of `binding` ended with `outcome` ([`CONNECT_RAISE_OUTCOMES`]).
pub(crate) fn connect_pool_raise(app: &str, binding: &str, outcome: &str) {
    debug_assert!(CONNECT_RAISE_OUTCOMES.contains(&outcome), "{outcome}");
    inc(&METRICS
        .connect_pool_raises
        .get_in(app, &[("binding", binding), ("outcome", outcome)]));
}

/// A call on `binding` answered `unavailable("no pool share")`.
pub(crate) fn connect_no_share(app: &str, binding: &str) {
    inc(&METRICS
        .connect_no_share
        .get_in(app, &[("binding", binding)]));
}

/// How long a `begin` on `binding` waited for its connection.
pub(crate) fn connect_begin_wait(app: &str, binding: &str, waited: Duration) {
    METRICS
        .connect_begin_wait_seconds
        .get_in(app, &[("binding", binding)])
        .observe(waited);
}

/// A rollback of a transaction of `binding` took `took`, until its
/// connection was given back or closed.
pub(crate) fn connect_rollback_time(app: &str, binding: &str, took: Duration) {
    METRICS
        .connect_rollback_seconds
        .get_in(app, &[("binding", binding)])
        .observe(took);
}

/// A transaction of `binding` rolled back, for `reason`
/// ([`CONNECT_ROLLBACK_REASONS`]).
pub(crate) fn connect_rollback(app: &str, binding: &str, reason: &str) {
    debug_assert!(CONNECT_ROLLBACK_REASONS.contains(&reason), "{reason}");
    inc(&METRICS
        .connect_rollbacks
        .get_in(app, &[("binding", binding), ("reason", reason)]));
}

/// Why an event was refused: the fixed `reason` label of
/// `wasmkeep_admission_refused_total`. Before it ran, but for an actor call that is
/// `Unavailable`: that one may have ended in the middle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The class's access rule (ADR 0010): an internal class reached from
    /// outside (403), or a new name of an `existing` class (404).
    Access,
    /// No resident capacity on the node (503 with `Retry-After`).
    Capacity,
    /// The actor's queue is full (429).
    Overloaded,
    /// The node cannot run the actor now (503): a required value not set,
    /// the deployed version or the app's secrets not applied, the bucket
    /// not answering for its ownership.
    Unavailable,
    /// A hop from another node not for this node's app (ADR 0022): it
    /// names another app (503 "not this app's node"), or none (a node of
    /// an older version).
    WrongApp,
    /// A WebSocket upgrade for an actor whose sockets a move or a drain's
    /// hand-over is closing on this node (503 with `Retry-After: 1`; ADR
    /// 0040, section 14).
    Moving,
}

impl Refusal {
    const ALL: [Self; 6] = [
        Self::Access,
        Self::Capacity,
        Self::Overloaded,
        Self::Unavailable,
        Self::WrongApp,
        Self::Moving,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Access => "access",
            Self::Capacity => "capacity",
            Self::Overloaded => "overloaded",
            Self::Unavailable => "unavailable",
            Self::WrongApp => "wrong_app",
            Self::Moving => "moving",
        }
    }
}

/// Counts one admission refusal ([`Metrics::admission_refused`]).
pub(crate) fn refused(why: Refusal) {
    if let Some(i) = Refusal::ALL.iter().position(|r| *r == why) {
        inc(&METRICS.admission_refused[i]);
    }
}

/// Why the node could not run an actor's event now (503 "this node cannot
/// run the actor now", or an `actors.call` failed with why): the fixed
/// `cause` label of `wasmkeep_admission_unavailable_total`, and the key of
/// its rate-limited log line (#663).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unavailable {
    /// The class requires a value this node does not have (ADR 0016).
    Unconfigured,
    /// The existence check of an `existing` class did not answer.
    Existence,
    /// The actor's ownership could not be settled now: the bucket did not
    /// answer, this node's lease is not valid, the actor's record is being
    /// removed (ADR 0054), a cooldown after a failed acquisition.
    Ownership,
    /// This node may take no actor of the app now: it cannot open the
    /// app's secrets (ADR 0016), the app was deleted (ADR 0028), or live
    /// nodes do not support the app's ownership format.
    Refused,
    /// The actor already ran a newer deploy than this node has applied.
    Deploy,
    /// The actor's activation was cut (its wall clock, a lease lapse, a
    /// stop) before it was ready.
    Activation,
    /// The actor was restored, and waits until no call sent before that can
    /// still start (ADR 0058, section 1.2).
    Restored,
    /// A node's call sent longer ago than one may start (ADR 0058, section
    /// 1.2), or by an actor its node lost meanwhile: not run.
    Late,
    /// An `actors.call` whose callee's event was cut (its wall clock, a
    /// lease lapse, a failed batched upload, a stop's deadline) before it
    /// answered: its instance was dropped mid call (#814).
    Cut,
    /// An `actors.call` whose callee's guest trapped, or whose event the
    /// host failed, before it answered (#814).
    Trapped,
    /// An `actors.call` whose callee's guest returned without setting a
    /// response (#814).
    NoResponse,
    /// An `actors.call` whose callee's event panicked (a host bug, which
    /// the mailbox contains), or whose event task did (#814).
    Panicked,
    /// An `actors.call` refused because the node is stopping (its
    /// mailboxes closed): the event never ran (#814).
    Stopping,
    /// An `actors.call` whose event was dropped with its actor while the
    /// node stopped, or whose event task the runtime cancelled: it may
    /// have partly run (#814).
    Interrupted,
    /// An `actors.call` whose callee's state could not be created (#814).
    Init,
}

impl Unavailable {
    pub(crate) const ALL: [Self; 15] = [
        Self::Unconfigured,
        Self::Existence,
        Self::Ownership,
        Self::Refused,
        Self::Deploy,
        Self::Activation,
        Self::Restored,
        Self::Late,
        Self::Cut,
        Self::Trapped,
        Self::NoResponse,
        Self::Panicked,
        Self::Stopping,
        Self::Interrupted,
        Self::Init,
    ];

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Unconfigured => "unconfigured",
            Self::Existence => "existence",
            Self::Ownership => "ownership",
            Self::Refused => "refused",
            Self::Deploy => "deploy",
            Self::Activation => "activation",
            Self::Restored => "restored",
            Self::Late => "late",
            Self::Cut => "cut",
            Self::Trapped => "trapped",
            Self::NoResponse => "no_response",
            Self::Panicked => "panicked",
            Self::Stopping => "stopping",
            Self::Interrupted => "interrupted",
            Self::Init => "init",
        }
    }

    /// Whether the event started and ended without an answer (#814),
    /// rather than being refused before it ran: it may have partly run.
    pub(crate) fn unanswered(self) -> bool {
        matches!(
            self,
            Self::Cut | Self::Trapped | Self::NoResponse | Self::Panicked | Self::Interrupted
        )
    }
}

/// Counts one event the node could not run now, as
/// `wasmkeep_admission_refused_total{reason="unavailable"}` and by cause
/// ([`Metrics::admission_unavailable`]).
pub(crate) fn unavailable(cause: Unavailable) {
    refused(Refusal::Unavailable);
    if let Some(i) = Unavailable::ALL.iter().position(|c| *c == cause) {
        inc(&METRICS.admission_unavailable[i]);
    }
}

/// Counts `n` WebSockets closed for `reason` ([`Metrics::websocket_owner_closes`]).
pub(crate) fn owner_closes(reason: &str, n: usize) {
    if n > 0 {
        METRICS
            .websocket_owner_closes
            .get(&[("reason", reason)])
            .fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

/// `outcome` of `wasmkeep_channel_handshakes_total`.
pub(crate) const CHANNEL_HANDSHAKE_OUTCOMES: [&str; 4] = ["accepted", "refused", "off", "draining"];
/// `outcome` of `wasmkeep_channel_subscribes_total`.
pub(crate) const CHANNEL_SUBSCRIBE_OUTCOMES: [&str; 8] = [
    "open",
    "refused",
    "path",
    "duplicate",
    "rate",
    "capacity",
    "unavailable",
    "cancelled",
];
/// `reason` of `wasmkeep_channel_closes_total`.
pub(crate) const CHANNEL_CLOSE_REASONS: [&str; 8] = [
    "client", "actor", "moved", "stalled", "credit", "slow", "budget", "socket",
];
/// `reason` of `wasmkeep_channel_socket_closes_total`.
pub(crate) const CHANNEL_SOCKET_CLOSE_REASONS: [&str; 5] =
    ["protocol", "control", "idle", "going", "transport"];

/// Counts a channel handshake, by `outcome`.
pub(crate) fn channel_handshake(outcome: &str) {
    inc(&METRICS.channel_handshakes.get(&[("outcome", outcome)]));
}

/// Counts a channel subscribe, by `outcome`.
pub(crate) fn channel_subscribe(outcome: &str) {
    inc(&METRICS.channel_subscribes.get(&[("outcome", outcome)]));
}

/// Counts a channel closed, by `reason`.
pub(crate) fn channel_close(reason: &str) {
    inc(&METRICS.channel_closes.get(&[("reason", reason)]));
}

/// Counts a channel socket closed, by `reason`.
pub(crate) fn channel_socket_close(reason: &str) {
    inc(&METRICS.channel_socket_closes.get(&[("reason", reason)]));
}

/// Holds one in `wasmkeep_channel_sockets` while it lives.
pub(crate) struct ChannelSocketGauge;

impl ChannelSocketGauge {
    pub(crate) fn new() -> Self {
        METRICS.channel_sockets.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for ChannelSocketGauge {
    fn drop(&mut self) {
        METRICS.channel_sockets.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Holds one in `wasmkeep_channels{leg}` while it lives.
pub(crate) struct ChannelGauge(&'static str);

impl ChannelGauge {
    pub(crate) fn new(relayed: bool) -> Self {
        let leg = if relayed { "relayed" } else { "local" };
        METRICS
            .channels
            .get(&[("leg", leg)])
            .fetch_add(1, Ordering::Relaxed);
        Self(leg)
    }
}

impl Drop for ChannelGauge {
    fn drop(&mut self) {
        METRICS
            .channels
            .get(&[("leg", self.0)])
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// `scope` of `wasmkeep_socket_queue_refused_total`.
pub(crate) const QUEUE_SCOPES: [&str; 5] = ["socket", "client", "app", "process", "channel"];

/// Counts one message refused by a queued-byte ceiling
/// ([`Metrics::socket_queue_refused`]).
pub(crate) fn socket_queue_refused(over: crate::socket_limits::Over) {
    use crate::socket_limits::Over;
    let scope = match over {
        Over::Socket => "socket",
        Over::App => "app",
        Over::Process => "process",
        Over::Channel => "channel",
        Over::Client => "client",
    };
    inc(&METRICS.socket_queue_refused.get(&[("scope", scope)]));
}

/// Counts an actor delete recorded, by `how` ([`DELETE_HOWS`]).
pub(crate) fn deleted(how: &str) {
    inc(&METRICS.actor_deletes.get(&[("how", how)]));
}

/// Counts an idle-expiry candidate kept, by `reason`
/// ([`EXPIRY_KEPT_REASONS`]).
pub(crate) fn expiry_kept(reason: &str) {
    inc(&METRICS.expiry_kept.get(&[("reason", reason)]));
}

/// Counts a record of an ended actor removed, by `by`
/// ([`RECORDS_REMOVED_BY`]).
pub(crate) fn record_removed(by: &str) {
    inc(&METRICS.records_removed.get(&[("by", by)]));
}

/// Counts a reclaimed copy and its bytes.
pub(crate) fn local_reclaimed(bytes: u64, reason: &str) {
    let labels = &[("reason", reason)];
    inc(&METRICS.local_reclaimed.get(labels));
    METRICS
        .local_reclaimed_bytes
        .get(labels)
        .fetch_add(bytes, Ordering::Relaxed);
}

/// The copies of `app` restores set aside on this node's disk, as counted
/// last (ADR 0054, amendment 33).
pub(crate) fn local_copies(app: &str, held: wasmkeep_storage::files::CopiesHeld) {
    for (gauge, value) in [
        (&METRICS.local_copies, held.copies),
        (&METRICS.local_copies_bytes, held.bytes),
    ] {
        gauge.get_in(app, &[]).store(value, Ordering::Relaxed);
    }
}

/// Counts an actor delete that failed to be recorded, by `how`.
pub(crate) fn delete_failed(how: &str) {
    inc(&METRICS.actor_delete_failures.get(&[("how", how)]));
}

/// Counts a record the WebSocket sweep could not decode, for `read`
/// ([`Metrics::websocket_sweep_unreadable`]).
pub(crate) fn sweep_unreadable(read: &str) {
    METRICS
        .websocket_sweep_unreadable
        .get(&[("read", read)])
        .fetch_add(1, Ordering::Relaxed);
}

/// Counts `n` parked records released for `reason`
/// ([`Metrics::parked_releases`]).
pub(crate) fn parked_released(reason: &str, n: usize) {
    if n > 0 {
        METRICS
            .parked_releases
            .get(&[("reason", reason)])
            .fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

/// An answer of a gated actor left the gate after waiting `d` there.
pub(crate) fn gated_answer_waited(d: Duration) {
    METRICS.gated_answer_wait_seconds.observe(d);
}

/// An answer of a gated actor was told "unknown", for `reason`.
pub(crate) fn gated_answer_unknown(reason: &str) {
    inc(&METRICS.gated_answers_unknown.get(&[("reason", reason)]));
}

/// Somebody waits for room in the gates, `at` one of
/// [`GATED_ROOM_WAITS_AT`].
pub(crate) fn gated_room_waits(at: &'static str) {
    debug_assert!(GATED_ROOM_WAITS_AT.contains(&at));
    inc(&METRICS.gated_room_waits.get(&[("at", at)]));
}

/// A wait for room in the gates ended after `d`.
pub(crate) fn gated_room_waited(d: Duration) {
    METRICS.gated_room_wait_seconds.observe(d);
}

/// The body of a gated answer was cut, for `reason`, one of
/// [`GATED_BODY_CUTS`].
pub(crate) fn gated_body_cut(reason: &'static str) {
    debug_assert!(GATED_BODY_CUTS.contains(&reason));
    inc(&METRICS.gated_bodies_cut.get(&[("reason", reason)]));
}

/// The answers `wasmkeep_gated_answers_unknown_total` counted for `reason`
/// in this process.
pub fn gated_answers_unknown_by(reason: &str) -> u64 {
    METRICS
        .gated_answers_unknown
        .get(&[("reason", reason)])
        .load(Ordering::Relaxed)
}

/// Every event counted by `wasmkeep_plain_events_dropped_total` in this
/// process, whatever its reason (ADR 0034, section 10).
pub fn plain_events_dropped_total() -> u64 {
    METRICS.plain_events_dropped.total()
}

/// The events `wasmkeep_plain_events_dropped_total` counted for `reason`
/// in this process.
pub fn plain_events_dropped_by(reason: &str) -> u64 {
    METRICS
        .plain_events_dropped
        .get(&[("reason", reason)])
        .load(Ordering::Relaxed)
}

/// Counts `n` events dropped for `reason`
/// ([`Metrics::plain_events_dropped`]).
pub(crate) fn plain_events_dropped(reason: &str, n: u64) {
    if n > 0 {
        METRICS
            .plain_events_dropped
            .get(&[("reason", reason)])
            .fetch_add(n, Ordering::Relaxed);
    }
}

impl Family<AtomicU64> {
    /// The sum over every label set.
    pub(crate) fn total(&self) -> u64 {
        let mut sum = 0u64;
        self.each(|_, v| sum = sum.saturating_add(v.load(Ordering::Relaxed)));
        sum
    }

    /// The sum over the label sets of the app `app` names
    /// ([`app_labels`]).
    pub(crate) fn total_in(&self, app: &str) -> u64 {
        let mut sum = 0u64;
        self.each(|labels, v| {
            let theirs = labels
                .strip_prefix(app)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(','));
            if theirs {
                sum = sum.saturating_add(v.load(Ordering::Relaxed));
            }
        });
        sum
    }
}

/// An app's labels, `tenant="...",app="..."`: what its work is recorded
/// under (ADR 0038, section 9).
pub(crate) fn app_labels(tenant: &str, app: &str) -> Arc<str> {
    Arc::from(render_labels(&[("tenant", tenant), ("app", app)]))
}

/// One front request of the app `app` names ([`app_labels`]), ended
/// with `outcome` ([`FRONT_REQUEST_OUTCOMES`]).
pub(crate) fn asset_request(app: &str, outcome: &str) {
    inc(&METRICS.asset_requests.get_in(app, &[("outcome", outcome)]));
}
pub(crate) fn asset_fetch(app: &str, outcome: &str) {
    inc(&METRICS.asset_fetches.get_in(app, &[("outcome", outcome)]));
}
pub(crate) fn asset_bytes(app: &str, encoding: &str, bytes: u64) {
    METRICS
        .asset_bytes
        .get_in(app, &[("encoding", encoding)])
        .fetch_add(bytes, Ordering::Relaxed);
}
pub(crate) fn asset_cache_add(app: &str, bytes: u64) {
    METRICS
        .asset_cache
        .get_in(app, &[])
        .fetch_add(bytes, Ordering::Relaxed);
}
pub(crate) fn asset_cache_remove(app: &str, bytes: u64) {
    METRICS
        .asset_cache
        .get_in(app, &[])
        .fetch_sub(bytes, Ordering::Relaxed);
}

pub(crate) fn front_request(app: &str, outcome: &str) {
    inc(&METRICS.front_requests.get_in(app, &[("outcome", outcome)]));
}

/// How long a front request of `app` took, to its response's last byte.
pub(crate) fn front_request_took(app: &str, elapsed: std::time::Duration) {
    METRICS
        .front_request_seconds
        .get_in(app, &[])
        .observe(elapsed);
}

/// The guest work of one front request of `app`, from instantiation to the
/// instance's end: its CPU time and, when measured, its fuel.
pub(crate) fn front_request_work(app: &str, cpu: std::time::Duration, fuel: Option<u64>) {
    METRICS.front_cpu_seconds.get_in(app, &[]).observe(cpu);
    if let Some(fuel) = fuel {
        METRICS.front_fuel.get_in(app, &[]).0.observe(fuel);
    }
}

/// One `actors.call` from the front of `app`, ended with `outcome`
/// ([`FRONT_CALL_OUTCOMES`]).
pub(crate) fn front_call(app: &str, outcome: &str) {
    inc(&METRICS.front_calls.get_in(app, &[("outcome", outcome)]));
}

/// One deployed class of one app. Resolve each series at its first
/// observation, so unused outcomes and disabled fuel stay absent.
#[derive(Clone, Default)]
pub(crate) struct ClassMetrics {
    wait: OnceLock<Arc<Histogram>>,
    ok: OnceLock<Arc<AtomicU64>>,
    failed: OnceLock<Arc<AtomicU64>>,
    duration: OnceLock<Arc<Histogram>>,
    fuel: OnceLock<Arc<EventFuel>>,
}

impl ClassMetrics {
    pub(crate) fn mailbox_wait(&self, app: &str, class: &str, waited: Duration) {
        self.wait
            .get_or_init(|| {
                METRICS
                    .mailbox_wait_seconds
                    .get_in(app, &[("class", class)])
            })
            .observe(waited);
    }

    pub(crate) fn request(&self, app: &str, class: &str, failed: bool, elapsed: Duration) {
        let (counter, outcome) = if failed {
            (&self.failed, "failed")
        } else {
            (&self.ok, "ok")
        };
        inc(counter.get_or_init(|| {
            METRICS.events.get_in(
                app,
                &[("class", class), ("kind", "request"), ("outcome", outcome)],
            )
        }));
        self.duration
            .get_or_init(|| {
                METRICS
                    .event_seconds
                    .get_in(app, &[("class", class), ("kind", event_kind("request"))])
            })
            .observe(elapsed);
    }

    pub(crate) fn request_fuel(&self, app: &str, class: &str, fuel: u64) {
        self.fuel
            .get_or_init(|| {
                METRICS
                    .event_fuel
                    .get_in(app, &[("class", class), ("kind", event_kind("request"))])
            })
            .0
            .observe(fuel);
    }
}

/// One event of `class` in the app `app` names ([`app_labels`]), of
/// `kind`, ended with `outcome`, after `elapsed`.
pub(crate) fn record_event(
    app: &str,
    class: &str,
    kind: &str,
    outcome: &str,
    elapsed: std::time::Duration,
) {
    inc(&METRICS.events.get_in(
        app,
        &[("class", class), ("kind", kind), ("outcome", outcome)],
    ));
    let duration_kind = event_kind(kind);
    METRICS
        .event_seconds
        .get_in(app, &[("class", class), ("kind", duration_kind)])
        .observe(elapsed);
}

/// `kind` of `wasmkeep_failover_waits_total` ([`crate::cluster::failover_wait`]).
pub(crate) const FAILOVER_KINDS: [&str; 2] = ["request", "websocket"];
/// `outcome` of `wasmkeep_failover_waits_total`: how a kept request's wait
/// ended.
pub(crate) const FAILOVER_OUTCOMES: [&str; 9] = [
    "served",
    "forwarded",
    "owner_alive",
    "expired",
    "shutdown",
    "lease_lost",
    "left",
    "answered_other",
    "over_cap",
];
/// `operation` of `wasmkeep_bucket_requests_total` ([`crate::counted_store`]).
pub(crate) const BUCKET_OPERATIONS: [&str; 8] = [
    "get",
    "head",
    "put",
    "delete",
    "list",
    "copy",
    "rename",
    "multipart",
];
/// `status` of `wasmkeep_bucket_requests_total`.
pub(crate) const BUCKET_STATUSES: [&str; 4] = ["ok", "not_found", "precondition", "error"];
/// `reason` of `wasmkeep_event_cuts_total`.
pub(crate) const CUT_REASONS: [&str; 4] = ["wall", "lease", "replica", "stop"];
/// `kind` of `wasmkeep_forwards_total`.
pub(crate) const FORWARD_KINDS: [&str; 3] = ["request", "websocket", "call"];
/// `outcome` of `wasmkeep_idle_snapshots_total` (ADR 0042, section 2):
/// created and acknowledged, already there, not acknowledged (given up,
/// refused by the bucket, landed after the hold ended), refused before
/// any upload (not at the head's database: replication stops), not
/// taken because the node's idle snapshots were all under way.
pub(crate) const IDLE_SNAPSHOT_OUTCOMES: [&str; 5] =
    ["created", "existed", "failed", "refused", "busy"];

/// One idle snapshot ended with `outcome` ([`IDLE_SNAPSHOT_OUTCOMES`]).
pub(crate) fn idle_snapshot(outcome: &str) {
    inc(&METRICS.idle_snapshots.get(&[("outcome", outcome)]));
}

/// `outcome` of `wasmkeep_idle_compactions_total` (ADR 0042, section 3):
/// compacted (nothing the window lets go left: at least one object
/// deleted, or the history already compact), stopped at its deadline
/// with the rest queued for a further pass, stopped and not continued (an
/// event waiting, a drain, its hold ending, the chain's bounds, or its
/// release not landing with its version; a pass whose release is retried
/// in the background is counted once that retry ends), the
/// record changed since the release (a wake, a move, an expiry, the app
/// deleted or recreated), no snapshot of the released generation to
/// compact from, refused (the node draining, the app deleted, restoring
/// or recreated, a class with an idle limit, the bucket failing), the
/// actor in use on this node when it was due.
pub(crate) const IDLE_COMPACTION_OUTCOMES: [&str; 7] = [
    "done",
    "continued",
    "stopped",
    "changed",
    "nothing",
    "refused",
    "busy",
];

/// `outcome` of `wasmkeep_node_lease_removals_total`: a released or
/// fenced lease removed, a live one not written for the removal period
/// fenced, a mark that stayed deleted, a lease found written since it
/// was read, a mark whose delete got no answer, a lease kept because a
/// record names its node, a round that stopped on a failed request.
pub(crate) const LEASE_REMOVAL_OUTCOMES: [&str; 7] = [
    "removed",
    "fenced",
    "ended",
    "changed",
    "unfinished",
    "named",
    "failed",
];

/// Counts one round of the removal of released node leases.
pub(crate) fn lease_removal(round: &wasmkeep_cluster::lease_removal::Round) {
    let add = |outcome: &str, n: usize| {
        if n > 0 {
            METRICS
                .lease_removals
                .get(&[("outcome", outcome)])
                .fetch_add(n as u64, Ordering::Relaxed);
        }
    };
    add("removed", round.removed.len());
    add("fenced", round.fenced.len());
    add("ended", round.ended.len());
    add("changed", round.changed.len());
    add("unfinished", round.unfinished.len());
    add("named", round.named.len());
    add("failed", usize::from(round.failed.is_some()));
}

/// One idle pass ended with `outcome` ([`IDLE_COMPACTION_OUTCOMES`]).
pub(crate) fn idle_compaction(outcome: &str) {
    inc(&METRICS.idle_compactions.get(&[("outcome", outcome)]));
}

/// `record` of `wasmkeep_signatures_refused_full_total`.
pub(crate) const SIGNATURE_RECORDS: [&str; 3] = ["calls", "control", "ingress"];
/// `reason` of `wasmkeep_websocket_owner_closes_total`.
pub(crate) const OWNER_CLOSE_REASONS: [&str; 5] =
    ["event", "sweep", "lease_lapse", "drain", "move"];
/// `how` of `wasmkeep_actor_deletes_total` and
/// `wasmkeep_actor_delete_failures_total` (ADR 0028).
pub(crate) const DELETE_HOWS: [&str; 4] = ["self", "self_durable", "operator", "expired"];
/// `outcome` of `wasmkeep_blob_sweeps_total` (ADR 0030, section 7): a
/// namespace removed after a judgement (`swept`), a record dropped because
/// the actor is at its incarnation (`not_deleted`) or after its last
/// listing (`final`), one with files nobody could judge for 25 hours (`aged_out`),
/// and a step that failed (`failed`).
/// `old_epoch` counts an earlier epoch's files removed by the hourly pass.
pub(crate) const BLOB_SWEEP_OUTCOMES: [&str; 6] = [
    "swept",
    "not_deleted",
    "final",
    "aged_out",
    "failed",
    "old_epoch",
];
/// `outcome` of `wasmkeep_blob_sealed_again_total` (ADR 0063, section 8): written back encrypted
/// (`sealed`), left alone since the app wrote or deleted it meanwhile (`changed`), one that
/// cannot be done on this bucket (`stuck`), and one to try again (`failed`).
pub(crate) const FILE_SEALED_AGAIN_OUTCOMES: [&str; 4] = ["sealed", "changed", "stuck", "failed"];
/// Counts one such file of the app `app` names.
pub(crate) fn file_sealed_again(app: &str, outcome: &str) {
    inc(&METRICS
        .files_sealed_again
        .get_in(app, &[("outcome", outcome)]));
}
/// Counts a connection to the HTTPS port once its handshake ended with `outcome`, or it was
/// closed before one.
pub(crate) fn https_connection(outcome: &str) {
    inc(&METRICS.https_connections.get(&[("outcome", outcome)]));
}
/// An attempt to order a certificate for the hostname `name`: `ordered` or `failed`.
pub(crate) fn certificate_order(name: &str, outcome: &str) {
    let labels = [("name", name), ("outcome", outcome)];
    inc(&METRICS.certificate_orders.get(&labels));
}
/// `outcome` of `wasmkeep_blob_node_link_requests_total`.
pub(crate) const BLOB_NODE_LINK_OUTCOMES: [&str; 9] = [
    "ok",
    "expired",
    "bad_token",
    "wrong_app",
    "exists",
    "wrong_size",
    "busy",
    "slow",
    "full",
];

/// Counts a sweep record of the app `app` names acted on.
pub(crate) fn blob_sweep(app: &str, outcome: &str) {
    inc(&METRICS.blob_sweeps.get_in(app, &[("outcome", outcome)]));
}
/// One file call of `app` ([`app_labels`]): `op` (`head`, `get`, `put`,
/// `read`, `write`, `delete`, `list`) ended with `outcome`.
pub(crate) fn blob_op(app: &str, op: &str, outcome: &str) {
    inc(&METRICS
        .blob_ops
        .get_in(app, &[("op", op), ("outcome", outcome)]));
}
/// A `delete` of a file of `app`, or the last request of a large `write`, that ended
/// without an answer: it may still land.
pub(crate) fn blob_unanswered(app: &str, op: &str) {
    inc(&METRICS.blob_unanswered.get_in(app, &[("op", op)]));
}
/// `n` bytes of `app`'s files through the host, `in` or `out`.
pub(crate) fn blob_bytes(app: &str, direction: &str, n: u64) {
    if n > 0 {
        METRICS
            .blob_bytes
            .get_in(app, &[("direction", direction)])
            .fetch_add(n, Ordering::Relaxed);
    }
}
/// A link of `app` made, `download` or `upload`.
pub(crate) fn blob_link(app: &str, kind: &str) {
    inc(&METRICS.blob_links.get_in(app, &[("kind", kind)]));
}
/// A node link of `app` answered with `outcome`
/// ([`BLOB_NODE_LINK_OUTCOMES`]).
pub(crate) fn blob_node_link(app: &str, outcome: &str) {
    inc(&METRICS.blob_node_links.get_in(app, &[("outcome", outcome)]));
}
/// A placed hop of `kind` (`request`, `call`) that ended as `outcome`
/// (ADR 0041, section 11).
pub(crate) fn placement_sent(app: &str, kind: &str, outcome: &str) {
    inc(&METRICS
        .placements
        .get_in(app, &[("kind", kind), ("outcome", outcome)]));
}
/// A placed event received here that ended as `outcome`.
pub(crate) fn placement_received(app: &str, outcome: &str) {
    inc(&METRICS
        .placements_received
        .get_in(app, &[("outcome", outcome)]));
}
/// A placeable wake-up kept here for `reason`.
pub(crate) fn placement_kept(app: &str, reason: &str) {
    inc(&METRICS.placement_kept.get_in(app, &[("reason", reason)]));
}
/// A wake-up of an actor whose companion this node holds: `sent` to a
/// peer, or woken here, `alone`, with no peer to take it.
pub(crate) fn placement_apart(app: &str, outcome: &str) {
    inc(&METRICS.placement_apart.get_in(app, &[("outcome", outcome)]));
}
/// Whether this node's credentials may not read how the app `app` names is
/// encrypted in the bucket.
pub(crate) fn state_keys_denied(app: &str, denied: bool) {
    let gauge = METRICS.state_keys_denied.get_in(app, &[]);
    gauge.store(u64::from(denied), Ordering::Relaxed);
}
/// Whether this node seals the old history of the app `app` names again.
pub(crate) fn resealing(app: &str, on: bool) {
    let gauge = METRICS.resealing.get_in(app, &[]);
    gauge.store(u64::from(on), Ordering::Relaxed);
}
/// What came of one actor that pass looked at.
pub(crate) fn resealed(app: &str, outcome: &str) {
    inc(&METRICS.resealed_actors.get_in(app, &[("outcome", outcome)]));
}
/// How many actors that pass is not done with, by `state`.
pub(crate) fn reseal_actors(app: &str, state: &str, n: u64) {
    let gauge = METRICS.reseal_actors.get_in(app, &[("state", state)]);
    gauge.store(n, Ordering::Relaxed);
}
/// What came of one sleeping actor whose history was to be stamped (ADR 0068).
pub(crate) fn proved(app: &str, outcome: &str) {
    inc(&METRICS.proved_actors.get_in(app, &[("outcome", outcome)]));
}
/// How many sleeping actors have a record that does not say yet what their history is.
pub(crate) fn unproven_actors(app: &str, state: &str, n: u64) {
    let gauge = METRICS.unproven_actors.get_in(app, &[("state", state)]);
    gauge.store(n, Ordering::Relaxed);
}
/// `n` objects that the app `app` names takes no more were left out of a restore.
pub(crate) fn left_out(app: &str, n: u64) {
    let counter = METRICS.left_out.get_in(app, &[]);
    counter.fetch_add(n, Ordering::Relaxed);
}
/// An ownership record was to be written once more before the actor of the app that `app`
/// names ran: `written` or `failed`.
pub(crate) fn anchored(app: &str, outcome: &str) {
    inc(&METRICS.anchors.get_in(app, &[("outcome", outcome)]));
}
/// `n` objects of earlier holds, not of the history that the actor's ownership record
/// names, were left out of a restore in the app that `app` names.
pub(crate) fn late_objects(app: &str, n: u64) {
    let counter = METRICS.late_objects.get_in(app, &[]);
    counter.fetch_add(n, Ordering::Relaxed);
}
/// An object of the history of the app `app` names was not written: the app is
/// refused here, and is or may be encrypted.
pub(crate) fn sealed_write_refused(app: &str) {
    inc(&METRICS.sealed_writes_refused.get_in(app, &[]));
}
/// A wake-up of a spread actor: `sent` to its node, or woken `here` (this
/// node is the rendezvous choice, or no peer can take it).
pub(crate) fn placement_spread(app: &str, outcome: &str) {
    inc(&METRICS
        .placement_spread
        .get_in(app, &[("outcome", outcome)]));
}
/// The rebalance pass's view (ADR 0040, section 14): the spread actors
/// held here away from their home, and why it is paused, if it is.
pub(crate) fn rebalance_state(
    app: &str,
    misplaced: u64,
    paused: Option<wasmkeep_cluster::rebalance::Pause>,
) {
    METRICS
        .rebalance_misplaced
        .get_in(app, &[])
        .store(misplaced, Ordering::Relaxed);
    for reason in wasmkeep_cluster::rebalance::Pause::ALL {
        METRICS
            .rebalance_paused
            .get_in(app, &[("reason", reason.as_str())])
            .store(u64::from(paused == Some(reason)), Ordering::Relaxed);
    }
}
/// The pass of moves by load (ADR 0057, section 11): why it is paused, if
/// it is, for how long the node has been above, and the reasons something
/// was held back in this pass.
pub(crate) fn load_moves_state(
    app: &str,
    paused: Option<wasmkeep_cluster::rebalance::by_load::Pause>,
    above: Option<Duration>,
    kept: &[wasmkeep_cluster::rebalance::by_load::Kept],
) {
    for reason in wasmkeep_cluster::rebalance::by_load::Pause::ALL {
        METRICS
            .load_moves_paused
            .get_in(app, &[("reason", reason.as_str())])
            .store(u64::from(paused == Some(reason)), Ordering::Relaxed);
    }
    METRICS
        .load_moves_above_seconds
        .get_in(app, &[])
        .store(above.map_or(0, |a| a.as_secs()), Ordering::Relaxed);
    for reason in kept {
        inc(&METRICS
            .load_moves_kept
            .get_in(app, &[("reason", reason.as_str())]));
    }
}
/// A move by load started.
pub(crate) fn load_move_started(app: &str) {
    inc(&METRICS.load_moves_started.get_in(app, &[]));
}
/// A move by load ended: `moved`, `taken_elsewhere`, `busy` or `failed`,
/// having closed `sockets`.
pub(crate) fn load_move(app: &str, outcome: &str, sockets: u64) {
    inc(&METRICS.load_moves.get_in(app, &[("outcome", outcome)]));
    METRICS
        .load_moves_sockets_closed
        .get_in(app, &[])
        .fetch_add(sockets, Ordering::Relaxed);
}
/// A rebalance move ended: `moved`, `taken_elsewhere` or `failed`, having
/// closed `sockets`.
pub(crate) fn rebalance_move(app: &str, outcome: &str, sockets: u64) {
    inc(&METRICS.rebalance_moves.get_in(app, &[("outcome", outcome)]));
    METRICS
        .rebalance_sockets_closed
        .get_in(app, &[])
        .fetch_add(sockets, Ordering::Relaxed);
}
/// This node id's fills, in thousandths.
pub(crate) fn placement_fill(app: &str, residents: u64, sockets: u64) {
    for (kind, v) in [("residents", residents), ("sockets", sockets)] {
        METRICS
            .placement_fill
            .get_in(app, &[("kind", kind)])
            .store(v, Ordering::Relaxed);
    }
}
/// The last count of `app`'s files.
pub(crate) fn blob_stored(app: &str, bytes: u64, files: u64) {
    METRICS
        .blob_stored_bytes
        .get_in(app, &[])
        .store(bytes, Ordering::Relaxed);
    METRICS
        .blob_stored_files
        .get_in(app, &[])
        .store(files, Ordering::Relaxed);
}
/// Whether this process presigns downloads (`wasmkeep_blob_links_mode`).
pub(crate) fn blob_links_mode(presigned: bool) {
    METRICS
        .blob_links_mode
        .store(u64::from(presigned), Ordering::Relaxed);
}

/// `reason` of `wasmkeep_expiry_kept_total` (ADR 0028).
pub(crate) const EXPIRY_KEPT_REASONS: [&str; 11] = [
    "changed",
    "alarm",
    "sharded_map",
    "aggregation_tree",
    "large_room",
    "directory",
    "socket",
    "active",
    "limit",
    "deleted",
    "failed",
];
pub(crate) const RECLAIM_REASONS: [&str; 2] = ["removed", "unused"];
/// `by` of `wasmkeep_records_removed_total` (ADR 0054).
pub(crate) const RECORDS_REMOVED_BY: [&str; 3] = ["pass", "expiry", "finisher"];
/// `read` of `wasmkeep_websocket_sweep_unreadable_total`.
pub(crate) const SWEEP_UNREADABLE_READS: [&str; 2] = ["owner", "parked"];
/// `reason` of `wasmkeep_parked_releases_total`.
pub(crate) const PARKED_RELEASE_REASONS: [&str; 5] =
    ["last_socket", "drain", "move", "lapse", "stop"];
/// `reason` of `wasmkeep_plain_events_dropped_total` (ADR 0034, section
/// 10).
pub(crate) const PLAIN_DROP_REASONS: [&str; 7] = [
    "stop",
    "failure",
    "lapse",
    "lost_lease",
    "panic",
    "app_deleted",
    "unbarriered",
];
/// `outcome` of `wasmkeep_front_requests_total`.
pub(crate) const FRONT_REQUEST_OUTCOMES: [&str; 9] = [
    "ok",
    "handoff",
    "busy",
    "unconfigured",
    "cpu_budget",
    "wall",
    "trap",
    "no_response",
    "client_gone",
];
/// `outcome` of `wasmkeep_front_calls_total`.
pub(crate) const FRONT_CALL_OUTCOMES: [&str; 4] = ["ok", "busy", "timeout", "failed"];

/// Every `reason` of `wasmkeep_not_ready`: those of
/// [`crate::ActorService::not_ready`], of the cluster's readiness and the
/// words of a stopped node. A reason not listed here is still rendered
/// while it holds; a test keeps the list complete.
pub(crate) const NOT_READY_REASONS: [&str; 28] = [
    "shutting down",
    "checking that no other process runs with this node id",
    "another process runs with this node id",
    "another process wrote this node's lease while it started",
    "this node was fenced",
    "this node's lease was released by another process",
    "this node's lease object was deleted",
    "this node's lease object holds something this version cannot read",
    "this node's lease is being removed by cluster forget",
    "this node holds no lease",
    "the bucket does not enforce conditional writes",
    "the app's restore mark could not be read",
    "this node's witness store could not be compared with its lease, or not set aside as an older copy",
    "the app's upgrade floor is not one that this node's version serves, or is unreadable",
    "the app's generation floor does not say `markers none`: run `wasmkeep cluster markers clean` with a `wasmkeep` of 0.14",
    "a node of a WasmKeep version this one cannot run beside is live, or did not stop for sure",
    "cluster secret not loaded",
    "bucket unreachable (node lease not renewed)",
    "cluster identity not published for a heartbeat period yet",
    "calls that other nodes sign now are still refused after the start",
    "this node has not yet checked whether its app was deleted",
    "the app was deleted",
    "disk not checked yet",
    "disk check stalled",
    "disk almost full",
    "cannot apply the deployed version",
    "cannot open the app's secrets",
    "cannot serve the app's encrypted state",
];

impl Metrics {
    /// Every series of a family whose label values are a fixed set, at 0:
    /// on the page from the first scrape, so `increase()` sees the first
    /// event and rules can be checked against the names. Families keyed by
    /// class get a series at a class's first event only.
    fn seeded() -> Self {
        let m = Self::default();
        for kind in FAILOVER_KINDS {
            for outcome in FAILOVER_OUTCOMES {
                m.failover_waits
                    .get(&[("kind", kind), ("outcome", outcome)]);
            }
        }
        for outcome in ["read", "used", "dropped"] {
            m.early_objects.get(&[("outcome", outcome)]);
        }
        for found in ["landed", "unchanged", "older"] {
            m.node_lease_conflicts.get(&[("found", found)]);
        }
        for outcome in ["ok", "error"] {
            m.trace_exports.get(&[("outcome", outcome)]);
        }
        for operation in BUCKET_OPERATIONS {
            for status in BUCKET_STATUSES {
                for family in crate::counted_store::FAMILIES {
                    m.bucket_requests.get(&[
                        ("operation", operation),
                        ("status", status),
                        ("family", family),
                    ]);
                }
            }
        }
        let one = |f: &Family<AtomicU64>, label: &str, values: &[&str]| {
            for v in values {
                f.get(&[(label, v)]);
            }
        };
        one(&m.cuts, "reason", &CUT_REASONS);
        one(&m.witness_takeover_waits, "reason", &WITNESS_WAIT_REASONS);
        for why in WITNESS_REWRITE_WHYS {
            for to in ["witness", "none"] {
                for outcome in ["written", "conflict", "unresolved"] {
                    m.witness_rewrites
                        .get(&[("why", why), ("to", to), ("outcome", outcome)]);
                }
            }
        }
        one(
            &m.witness_tails,
            "outcome",
            &["covered", "uploaded", "kept"],
        );
        one(&m.owner_tails, "outcome", &["kept", "no_room", "expired"]);
        one(&m.witness_sweeps, "outcome", &WITNESS_SWEEP_OUTCOMES);
        one(&m.witness_owed, "outcome", &["home", "failed"]);
        one(&m.forwards, "kind", &FORWARD_KINDS);
        one(&m.signatures_refused_full, "record", &SIGNATURE_RECORDS);
        one(&m.idle_snapshots, "outcome", &IDLE_SNAPSHOT_OUTCOMES);
        one(&m.idle_compactions, "outcome", &IDLE_COMPACTION_OUTCOMES);
        one(
            &m.idle_sweep,
            "outcome",
            &[
                "queued", "held", "compact", "young", "skipped", "full", "failed",
            ],
        );
        one(&m.lease_removals, "outcome", &LEASE_REMOVAL_OUTCOMES);
        one(&m.websocket_owner_closes, "reason", &OWNER_CLOSE_REASONS);
        one(&m.socket_queue_refused, "scope", &QUEUE_SCOPES);
        one(&m.channels, "leg", &["local", "relayed"]);
        one(
            &m.channel_handshakes,
            "outcome",
            &CHANNEL_HANDSHAKE_OUTCOMES,
        );
        one(
            &m.channel_subscribes,
            "outcome",
            &CHANNEL_SUBSCRIBE_OUTCOMES,
        );
        one(&m.channel_closes, "reason", &CHANNEL_CLOSE_REASONS);
        one(
            &m.channel_socket_closes,
            "reason",
            &CHANNEL_SOCKET_CLOSE_REASONS,
        );
        one(&m.actor_deletes, "how", &DELETE_HOWS);
        one(&m.actor_delete_failures, "how", &DELETE_HOWS);
        one(&m.expiry_kept, "reason", &EXPIRY_KEPT_REASONS);
        one(&m.local_reclaimed, "reason", &RECLAIM_REASONS);
        one(&m.local_reclaimed_bytes, "reason", &RECLAIM_REASONS);
        one(&m.records_removed, "by", &RECORDS_REMOVED_BY);
        one(
            &m.websocket_sweep_unreadable,
            "read",
            &SWEEP_UNREADABLE_READS,
        );
        one(&m.parked_releases, "reason", &PARKED_RELEASE_REASONS);
        one(&m.plain_events_dropped, "reason", &PLAIN_DROP_REASONS);
        one(&m.batched_waits, "reason", &BATCHED_WAIT_REASONS);
        one(
            &m.gated_answers_unknown,
            "reason",
            &crate::replica::SHUT_REASONS,
        );
        one(&m.gated_room_waits, "at", &GATED_ROOM_WAITS_AT);
        one(&m.gated_bodies_cut, "reason", &GATED_BODY_CUTS);
        m
    }
}

/// The process's metrics.
pub(crate) static METRICS: LazyLock<Metrics> = LazyLock::new(Metrics::seeded);

/// A cluster bucket transport. Read only when the node is scraped.
pub trait BucketPool: std::fmt::Debug + Send + Sync {
    /// Connections believed open at this instant.
    fn open_connections(&self) -> usize;
}

/// Count each transport once, however many stores wrap it. Do not keep
/// clients of stopped apps alive.
pub fn watch_bucket_pool(pool: Arc<dyn BucketPool>) {
    let mut pools = METRICS
        .bucket_pools
        .write()
        .unwrap_or_else(|e| e.into_inner());
    pools.retain(|p| p.strong_count() != 0);
    pools.push(Arc::downgrade(&pool));
}

/// A server log line did not fit or could not be written.
pub fn log_line_dropped() {
    inc(&METRICS.log_lines_dropped);
}

/// A slow bucket connection was retired.
pub fn bucket_slow_closed() {
    inc(&METRICS.bucket_slow_closed);
}

/// From sending one HTTP attempt to receiving its response headers.
pub fn bucket_first_byte(duration: Duration) {
    METRICS.bucket_first_byte.observe(duration);
}

/// Why a holder wrote its ownership record a second time (ADR 0046).
pub(crate) const WITNESS_REWRITE_WHYS: [&str; 5] = ["tail", "unnamed", "gone", "leaving", "silent"];

/// Why a takeover waited for a tail's store (ADR 0046).
pub(crate) const WITNESS_WAIT_REASONS: [&str; 5] = [
    "no_answer",
    "other_store",
    "refused",
    "bucket",
    "not_a_chain",
];

/// The witness calls (ADR 0046), as `call` labels them.
pub(crate) const WITNESS_CALLS: [&str; 3] = ["append", "landed", "seal"];

/// A witness call, indexing [`WITNESS_CALLS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WitnessCall {
    Append = 0,
    Landed = 1,
    Seal = 2,
}

/// How a witness store answered a call, as `answer` labels it: `held` (an
/// append held), `ok` (a landing taken, a seal's tail returned),
/// `no_room`, `behind` (the position given does not follow what the store
/// holds or knows landed), `failed` (the disk failed or is poisoned) and
/// `refused` (a wrong store id, a sealed generation, an invalid or
/// conflicting call, or a replayed signature).
pub(crate) const WITNESS_ANSWERS: [&str; 6] =
    ["held", "ok", "no_room", "behind", "failed", "refused"];

/// An answer kind, indexing [`WITNESS_ANSWERS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WitnessAnswer {
    Held = 0,
    Ok = 1,
    NoRoom = 2,
    Behind = 3,
    Failed = 4,
    Refused = 5,
}

/// This node's witness store answered `call` with `answer`: one atomic
/// add, no lock.
pub(crate) fn witness_answered(call: WitnessCall, answer: WitnessAnswer) {
    inc(&METRICS.witness_calls[call as usize][answer as usize]);
}

/// The parts of a restore: the tail its record carried, resolved with the witness;
/// each listing of the history; the objects read and applied; and all of it, for one
/// that succeeded.
pub(crate) const RESTORE_PARTS: [&str; 4] = ["tail", "list", "read", "whole"];

/// A part of a restore, indexing [`RESTORE_PARTS`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum RestorePart {
    Tail,
    List,
    Read,
    Whole,
}

/// A restore spent the time since `started` on `part`.
pub(crate) fn restore_part(part: RestorePart, started: std::time::Instant) {
    METRICS.restore_part_seconds[part as usize].observe(started.elapsed());
}

/// The steps of a takeover from a node that died.
pub(crate) const TAKEOVER_STEPS: [&str; 2] = ["fenced", "taken"];

/// A step of a takeover, indexing [`TAKEOVER_STEPS`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum TakeoverStep {
    Fenced,
    Taken,
}

/// `step` was done `after` the dead node's actors were free: a lease and its grace
/// after that node's last lease write.
pub(crate) fn takeover_step(step: TakeoverStep, after: Duration) {
    METRICS.takeover_seconds[step as usize].observe(after);
}

/// How far this node's clock is from the bucket's, and from the other nodes' (ms; ahead:
/// positive); `i64::MIN`: not known.
static CLOCK_OFFSETS: [std::sync::atomic::AtomicI64; 2] =
    [const { std::sync::atomic::AtomicI64::new(i64::MIN) }; 2];

pub(crate) fn clock_offsets(bucket: Option<i64>, nodes: Option<i64>) {
    for (at, ms) in CLOCK_OFFSETS.iter().zip([bucket, nodes]) {
        at.store(ms.unwrap_or(i64::MIN), Ordering::Relaxed);
    }
}

/// A witness call this node made was answered after `elapsed`.
pub(crate) fn witness_round_trip(call: WitnessCall, elapsed: Duration) {
    METRICS.witness_call_seconds[call as usize].observe(elapsed);
}

/// This node looked to bring writes home that only its witness store held:
/// `outcome` `home` or `failed`.
pub(crate) fn witness_owed(outcome: &'static str) {
    inc(&METRICS.witness_owed.get(&[("outcome", outcome)]));
}

/// `app`'s oldest writes that no try brought home are owed for `age`; `None`:
/// there are none.
pub(crate) fn witness_owed_for(app: &str, age: Option<Duration>) {
    let mut since = METRICS
        .witness_owed_since
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    match age.and_then(|age| std::time::Instant::now().checked_sub(age)) {
        Some(at) => drop(since.insert(app.to_owned(), at)),
        None => drop(since.remove(app)),
    }
}

/// How long the oldest of them are owed, in whole seconds.
pub(crate) fn witness_owed_oldest() -> u64 {
    let since = METRICS
        .witness_owed_since
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    since.values().min().map_or(0, |at| at.elapsed().as_secs())
}

/// A takeover sealed a tail's store and starts uploading what it returned.
pub(crate) fn witness_tail_started() {
    inc(&METRICS.witness_tails_started);
}

/// What became of a backlog that this node had when it gave an actor up:
/// [`Metrics::owner_tails`].
pub(crate) fn owner_tail(outcome: &'static str) {
    inc(&METRICS.owner_tails.get(&[("outcome", outcome)]));
}

/// A takeover resolved a tail (ADR 0046): `outcome` `covered` (by a later
/// generation, its store not asked) or `uploaded`, with `segments` uploaded
/// from the store.
pub(crate) fn witness_tail(outcome: &str, segments: usize) {
    let m = &METRICS;
    inc(&m.witness_tails.get(&[("outcome", outcome)]));
    m.witness_tail_segments.fetch_add(
        u64::try_from(segments).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
}

/// What a witness store's sweep found of a tenure no owner called about
/// for its age (ADR 0046): `dropped` (the bucket returned its last segment
/// held, with the same bytes: what it held up to there was dropped),
/// `not_in_bucket` (the bucket did not: kept), `unnamed` (its actor is
/// named by a digest, which no history key can be read from: kept) and
/// `failed` (the bucket did not answer: kept, and asked again an age
/// later).
pub(crate) const WITNESS_SWEEP_OUTCOMES: [&str; 7] = [
    "dropped",
    "over",
    "loss_accepted",
    "removed",
    "not_in_bucket",
    "unnamed",
    "failed",
];

/// A witness store's sweep judged a tenure: its outcome, and the bytes it
/// dropped.
pub(crate) fn witness_swept(outcome: &str, bytes: usize) {
    let m = &METRICS;
    inc(&m.witness_sweeps.get(&[("outcome", outcome)]));
    m.witness_swept_bytes
        .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
}

/// A holder wrote its ownership record a second time (ADR 0046): `why`,
/// what it names (`to`) and the `outcome`.
pub(crate) fn witness_rewrite(why: &str, to: &str, outcome: &str) {
    inc(&METRICS
        .witness_rewrites
        .get(&[("why", why), ("to", to), ("outcome", outcome)]));
}

/// A takeover waited for a tail's store (ADR 0046), for `reason`.
pub(crate) fn witness_takeover_wait(reason: &str) {
    inc(&METRICS.witness_takeover_waits.get(&[("reason", reason)]));
}

/// Adds one to a counter.
/// One segment upload ended: its time (acknowledged ones only), the
/// PUTs it sent again, and whether it failed.
pub(crate) fn segment_upload(elapsed: Duration, resends: u64, ok: bool) {
    let m = &METRICS;
    m.segment_upload_retries
        .fetch_add(resends, Ordering::Relaxed);
    if ok {
        m.segment_upload_seconds.observe(elapsed);
    } else {
        inc(&m.segment_upload_failures);
    }
}

/// The interval the scheduling probe sleeps.
const LAG_PROBE_INTERVAL: Duration = Duration::from_millis(100);

/// A task that sleeps [`LAG_PROBE_INTERVAL`] over and over and records how
/// much later than that it woke, in `wasmkeep_runtime_schedule_lag_seconds`.
/// One timer and one wake-up every 100 ms; stopped when dropped.
pub(crate) struct LagProbe(tokio::task::JoinHandle<()>);

impl LagProbe {
    pub(crate) fn start() -> Self {
        Self(tokio::spawn(async {
            loop {
                let asked = tokio::time::Instant::now() + LAG_PROBE_INTERVAL;
                tokio::time::sleep_until(asked).await;
                METRICS
                    .runtime_schedule_lag_seconds
                    .observe(tokio::time::Instant::now().saturating_duration_since(asked));
            }
        }))
    }
}

impl Drop for LagProbe {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

/// Local copies not in use at the last complete walk of one app.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalCopies {
    pub count: u64,
    pub bytes: u64,
    pub oldest_seconds: u64,
    pub finished: u64,
}

/// Work so far, including unfinished walks. No estimate until the first
/// complete walk, even when the app was previously served in this process.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalScan {
    pub entries: u64,
    pub stats: u64,
    pub errors: u64,
    pub last: Option<LocalCopies>,
}

/// Gauges read from the service at scrape time.
#[derive(Debug, Clone, Copy, Default)]
pub struct Gauges {
    /// Per app only, for replicated apps.
    pub local_scan: Option<LocalScan>,
    /// Process sessions, including relays and upgrades still opening.
    pub socket_sessions: usize,
    pub socket_requested: usize,
    pub socket_effective: usize,
    pub socket_actor_requested: usize,
    pub socket_actor_effective: usize,
    /// Bytes the process's sockets hold queued toward their clients, and
    /// the ceiling on them.
    pub socket_queued_bytes: usize,
    pub socket_queued_bytes_limit: usize,
    /// Actors resident in memory.
    pub resident: usize,
    /// Restored actors that wait before they run again (ADR 0058).
    pub restored_waiting: usize,
    /// Open WebSockets.
    pub websockets: usize,
    /// Actor classes served.
    pub classes: usize,
    /// Why the node is not ready, if it is not (the public readiness check
    /// only says "not ready").
    pub not_ready: Option<&'static str>,
}

impl Gauges {
    /// The process's gauges from each app runtime's (ADR 0038, section 9):
    /// residents, WebSockets and classes summed; the socket budget, shared,
    /// once; the first reason not to be ready.
    pub(crate) fn of_process(apps: &[Gauges]) -> Gauges {
        let Some(first) = apps.first() else {
            return Gauges::default();
        };
        Gauges {
            local_scan: None,
            resident: apps.iter().map(|g| g.resident).sum(),
            restored_waiting: apps.iter().map(|g| g.restored_waiting).sum(),
            websockets: apps.iter().map(|g| g.websockets).sum(),
            classes: apps.iter().map(|g| g.classes).sum(),
            not_ready: apps.iter().find_map(|g| g.not_ready),
            ..*first
        }
    }
}

/// The metrics page of a process serving no actors ([`render_for`] with
/// the implicit app `default/default` and no node).
pub fn render(gauges: Gauges) -> String {
    render_for(gauges, &Identity::default())
}

/// The metrics page of the node `identity` names: everything recorded so
/// far plus `gauges`, and the runtime's CPU-budget traps. Series with a
/// class carry its tenant and app; `wasmkeep_info` its version and node.
pub fn render_for(gauges: Gauges, identity: &Identity) -> String {
    render_with(&METRICS, gauges, std::slice::from_ref(identity))
}

/// The page of a process serving several apps (ADR 0038, section 9): one
/// `wasmkeep_info` per app's node, and each app's front series from the
/// first scrape. `identities` are those of the apps running now, `apps` all
/// it was given.
pub(crate) fn render_for_apps(
    gauges: &[Gauges],
    identities: &[Identity],
    apps: &[AppRun],
) -> String {
    render_page(&METRICS, gauges, identities, apps)
}

/// Whether an app a process was given runs in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppRun {
    /// `tenant/app`.
    pub(crate) name: String,
    /// Its runtime runs (it may still not be ready).
    pub(crate) up: bool,
    /// Its starts that failed so far.
    pub(crate) failed_starts: u64,
}

mod render;
pub(crate) mod usage;
pub use usage::{USAGE_FIELDS, usage_snapshot};

/// Count background bucket calls separately from the app's own work.
/// The wrapper has its own write tracker, outside runtime shutdown.
pub fn usage_store(
    store: Arc<dyn object_store::ObjectStore>,
) -> Arc<dyn object_store::ObjectStore> {
    crate::counted_store::counted(store)
}
use render::{render_page, render_with};

#[cfg(test)]
mod tests;
