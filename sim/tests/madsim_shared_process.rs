//! Two apps' node ids in one process under madsim (ADR 0038): `shop-1`
//! and `blog-1` run in one simulated process, each on its own node lease,
//! and take their own app's actors of the same names; `shop-2` and
//! `blog-2` run in another, started later.
//!
//! Two scenarios, for every seed:
//!
//! - **the process dies**: both node ids end at once, each is failed over
//!   by its own app's node, independently, at the next generation;
//! - **one runtime stops** (its lease task and actors end, as a verdict
//!   stops one app's runtime): its sibling in the same process keeps
//!   renewing and keeps its actors at their generation; the stopped node
//!   id's actors are taken over by its own app's other node; the runtime
//!   started again in place (a new token) acquires only at a newer
//!   generation.
//!
//! - **the first runtime stops** (the one that joined the process's reads
//!   first, never started again): its sibling's peers are still read every
//!   round;
//! - **the process's reader ends** (its task aborted, as a panic would):
//!   each runtime finds the rounds quiet and reads its peers itself.
//!
//! Each process reads its peers' lease objects once a round for both of
//! its runtimes (ADR 0020, amendment of 2026-12-18: [`ProcessReads`]),
//! and each runtime keeps its own fence watch. Checked throughout: never
//! two owners of one record at once, each app's records name only its own
//! node ids, and no running runtime goes longer than [`ROUND_GAP_MS`]
//! without a round of peer reads (as long as when each read alone). One
//! more test counts the process's reads of `nodes/`: once a round per
//! node, against twice for runtimes reading apart. Two broken variants are
//! caught: a reader that ends with the runtime that joined first, and
//! runtimes that never read alone once the reader ended
//! ([`READER_ENDED_GAP_MS`]).
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --test madsim_shared_process --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::membership::ReaderFault;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_sim::check::double_ownership;
use wasmkeep_sim::driver::{Claim, Env};
use wasmkeep_sim::node::{
    Breaks, Held, LeaseNode, NodeBuckets, NodeSetup, ProcessReads, take_fences,
};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node};

const EPOCH_MS: u64 = 1_000_000;
const NODES: &str = "nodes/";
const NAMES: [&str; 4] = ["shop-1", "blog-1", "shop-2", "blog-2"];
const APPS: [&str; 4] = ["shop", "blog", "shop", "blog"];
const TAILS: [&str; 2] = ["chat/a", "chat/b"];
const RECORD_WAIT: Duration = Duration::from_millis(300);
const TICK_MS: u64 = 10;
const RUN_MS: u64 = 16_000;
/// The lease period: a third of the ttl.
const PERIOD_MS: u64 = 333;
/// The longest a running runtime may go without a round of peer reads:
/// a period and most of a read attempt, as when each runtime read alone.
const ROUND_GAP_MS: u64 = 600;
/// The same once the process's reader ended: what a runtime reading
/// alone may go, plus the period and a quarter the rounds must be quiet
/// before it reads alone.
const READER_ENDED_GAP_MS: u64 = ROUND_GAP_MS + PERIOD_MS + PERIOD_MS / 4;

fn record_key(node: usize, tail: &str) -> String {
    StateRoot::new("", "acme", APPS[node])
        .key(Family::Owners, tail)
        .into()
}

#[derive(Debug, Clone, Copy)]
struct SimClock(Instant);

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms() + wasmkeep_sim::driver::machine_start_ms()
    }
}

#[derive(Clone, Copy)]
struct SimEnv(Instant);

impl Env for SimEnv {
    fn global_ms(&self) -> u64 {
        SimClock(self.0).now_ms()
    }

    async fn sleep_ms(&self, ms: u64) {
        sleep(Duration::from_millis(ms)).await;
    }
}

/// A bucket client that counts its reads of `nodes/` into `gets`, if any.
struct Counted {
    inner: EpBucket,
    gets: Option<Arc<AtomicU64>>,
}

impl Counted {
    async fn connect(timeout: Duration, gets: Option<&Arc<AtomicU64>>) -> Self {
        Self {
            inner: EpBucket::connect_with_timeout(timeout).await,
            gets: gets.cloned(),
        }
    }
}

impl std::fmt::Debug for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Counted")
    }
}

impl Bucket for Counted {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        if let Some(g) = &self.gets
            && key.starts_with(NODES)
        {
            g.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get(key).await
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

type Node = LeaseNode<Counted, SimClock>;
type Reads = Arc<ProcessReads<Counted, SimClock>>;

/// How a process's runtimes read their peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Each runtime reads every peer itself (before ADR 0020's amendment
    /// of 2026-12-18).
    Apart,
    /// One reader for the process, breaking `fault` (`None`: the rule).
    Shared(ReaderFault),
}

fn config() -> LeaseConfig {
    LeaseConfig::new(1_000, 500, 200, 300).unwrap()
}

#[derive(Debug, Default)]
struct State {
    claims: BTreeMap<String, Vec<Claim>>,
    /// Node, its start (0 first, 1 after an in-place restart), key,
    /// generation.
    acquired: Vec<(usize, u32, String, u64)>,
    /// Each runtime's (node, start) longest time without a round of peer
    /// reads while its lease was valid.
    round_gaps: BTreeMap<(usize, u32), u64>,
}

struct World {
    start: Instant,
    st: Mutex<State>,
}

impl World {
    fn now(&self) -> u64 {
        SimClock(self.start).now_ms()
    }

    fn claim(&self, node: usize, start: u32, key: &str, held: &Held, lease: &Node) {
        let Some(until) = lease.valid_until_ms() else {
            return;
        };
        let now = self.now();
        let mut st = self.st.lock().unwrap();
        let claims = st.claims.entry(key.to_owned()).or_default();
        let n = u32::try_from(node).unwrap();
        match claims
            .iter_mut()
            .rev()
            .find(|c| c.node == n && c.instance == u64::from(start))
        {
            Some(c) if c.generation == held.generation && c.until_ms >= now => {
                c.until_ms = c.until_ms.max(until);
            }
            _ => claims.push(Claim {
                node: n,
                instance: u64::from(start),
                generation: held.generation,
                from_ms: now,
                until_ms: until,
            }),
        }
    }
}

/// Node id `me`'s lease, started (its task spawned on the current
/// simulated process); the task's handle, to stop this runtime alone.
async fn start_node(
    start: Instant,
    me: usize,
    process: (Option<&Reads>, &Arc<AtomicU64>),
) -> (Rc<Node>, madsim::task::JoinHandle<()>) {
    let config = config();
    let attempt = attempt();
    let setup = NodeSetup {
        id: NAMES[me].to_owned(),
        peers: (0..NAMES.len())
            .filter(|&n| n != me)
            .map(|n| NAMES[n].to_owned())
            .collect(),
        nodes_prefix: NODES.to_owned(),
        config,
        attempt_ms: u64::try_from(attempt.as_millis()).unwrap(),
        breaks: Breaks::default(),
    };
    let (reads, gets) = process;
    let buckets = NodeBuckets {
        lease: Counted::connect(attempt, None).await,
        task_records: Counted::connect(RECORD_WAIT, None).await,
        peers: Counted::connect(attempt, Some(gets)).await,
        records: Counted::connect(RECORD_WAIT, None).await,
    };
    // A fresh token at every start of a runtime (ADR 0038, section 3).
    let instance = format!("{:08x}", madsim::rand::random::<u32>());
    let (node, task) = LeaseNode::try_start_in(
        setup,
        &instance,
        SimClock(start),
        buckets,
        format!("{}\n{}\n", NAMES[me], APPS[me]).into_bytes(),
        &SimEnv(start),
        reads,
    )
    .await
    .expect("a start check that ended");
    let handle = madsim::task::spawn_local(task.run(SimEnv(start)));
    (Rc::new(node), handle)
}

fn attempt() -> Duration {
    let config = config();
    Duration::from_millis((config.ttl_ms() - config.safety_ms()) / 3)
}

/// A process's reads of its peers in `mode`: its reader, spawned on the
/// current simulated process (none apart), its count of reads of
/// `nodes/`, and the reader's task.
async fn process_reads(
    start: Instant,
    mode: Mode,
) -> (
    (Option<Reads>, Arc<AtomicU64>),
    Option<madsim::task::JoinHandle<()>>,
) {
    let gets = Arc::new(AtomicU64::new(0));
    let Mode::Shared(fault) = mode else {
        return ((None, gets), None);
    };
    let reads = ProcessReads::new(
        Counted::connect(attempt(), Some(&gets)).await,
        SimClock(start),
        config(),
        PERIOD_MS,
        fault,
    );
    let task = madsim::task::spawn_local(Arc::clone(&reads).run(SimEnv(start)));
    ((Some(reads), gets), Some(task))
}

/// Aborts its task when dropped: a runtime stopped takes its lease task
/// with it.
struct Owned(madsim::task::JoinHandle<()>);

impl Drop for Owned {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A runtime of node id `node` (its `start`-th): takes both of its app's
/// actors (retrying until the run ends) and keeps them while it may act.
async fn runtime(
    world: Arc<World>,
    node: usize,
    start: u32,
    process: (Option<Reads>, Arc<AtomicU64>),
) {
    let (lease, task) = start_node(world.start, node, (process.0.as_ref(), &process.1)).await;
    let _task = Owned(task);
    let mut held: Vec<(String, Held)> = Vec::new();
    let mut wanted: Vec<String> = TAILS.iter().map(|t| record_key(node, t)).collect();
    while world.now() < EPOCH_MS + RUN_MS {
        let mut still = Vec::new();
        for key in wanted.drain(..) {
            match lease.acquire(&key, 1).await {
                Ok(h) => {
                    world.claim(node, start, &key, &h, &lease);
                    world.st.lock().unwrap().acquired.push((
                        node,
                        start,
                        key.clone(),
                        h.generation,
                    ));
                    held.push((key, h));
                }
                Err(_) => still.push(key),
            }
        }
        wanted = still;
        for (key, h) in &held {
            if lease.may_act(h) {
                world.claim(node, start, key, h, &lease);
            }
        }
        if lease.lease_valid()
            && let Some(at) = lease.last_round_ms()
        {
            let gap = world.now().saturating_sub(at);
            let mut st = world.st.lock().unwrap();
            let longest = st.round_gaps.entry((node, start)).or_default();
            *longest = (*longest).max(gap);
        }
        sleep(Duration::from_millis(TICK_MS.max(if wanted.is_empty() {
            0
        } else {
            50
        })))
        .await;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    ProcessDies,
    OneRuntimeStops,
    FirstRuntimeStops,
    ReaderEnds,
}

struct Outcome {
    records: BTreeMap<String, OwnerRecord>,
    st: State,
    stopped_at: u64,
    /// Process P's reads of `nodes/` from 1 s in until `stopped_at`, both
    /// its runtimes running, and over how long.
    p_gets: (u64, u64),
    /// The longest a running runtime may go without a round of peer reads
    /// in this scenario.
    gap_bound: u64,
}

fn simulate(seed: u64, scenario: Scenario) -> Outcome {
    simulate_in(seed, scenario, Mode::Shared(ReaderFault::None))
}

fn simulate_in(seed: u64, scenario: Scenario, mode: Mode) -> Outcome {
    let runtime_ = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let _ = take_fences();
    let mut rng = Rng::new(seed);
    let stop_ms = 2_000 + rng.below(2_000);
    let other_after = rng.below(3_000);
    runtime_.block_on(async move {
        let handle = Handle::current();
        let store = Store::default();
        handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = Arc::clone(&store);
                move || bucket_node(Arc::clone(&store))
            })
            .build();
        let world = Arc::new(World {
            start: Instant::now(),
            st: Mutex::new(State::default()),
        });
        let p_gets: Arc<Mutex<Option<Arc<AtomicU64>>>> = Arc::default();
        // Process P: shop-1 and blog-1. In the second scenario blog-1's
        // runtime is stopped at `stop_ms` and started again a while after.
        let p = {
            let world = Arc::clone(&world);
            let p_gets = Arc::clone(&p_gets);
            handle
                .create_node()
                .name("p")
                .ip("10.0.1.1".parse().unwrap())
                .init(move || {
                    let world = Arc::clone(&world);
                    let p_gets = Arc::clone(&p_gets);
                    async move {
                        let (reads, reader) = process_reads(world.start, mode).await;
                        *p_gets.lock().unwrap() = Some(Arc::clone(&reads.1));
                        let shop = madsim::task::spawn_local(runtime(
                            Arc::clone(&world),
                            0,
                            0,
                            reads.clone(),
                        ));
                        let blog = madsim::task::spawn_local(runtime(
                            Arc::clone(&world),
                            1,
                            0,
                            reads.clone(),
                        ));
                        if scenario == Scenario::ReaderEnds {
                            sleep(Duration::from_millis(stop_ms)).await;
                            if let Some(reader) = reader {
                                reader.abort();
                            }
                            let _ = (shop.await, blog.await);
                            return;
                        }
                        if scenario == Scenario::FirstRuntimeStops {
                            sleep(Duration::from_millis(stop_ms)).await;
                            // The runtime that joined the reads first, alone,
                            // for good.
                            shop.abort();
                            let _ = blog.await;
                            return;
                        }
                        if scenario == Scenario::OneRuntimeStops {
                            sleep(Duration::from_millis(stop_ms)).await;
                            // This runtime alone: its lease task and its
                            // actors end, without a release.
                            blog.abort();
                            sleep(Duration::from_millis(3_000)).await;
                            madsim::task::spawn_local(runtime(Arc::clone(&world), 1, 1, reads));
                        }
                        let _ = shop.await;
                    }
                })
                .build()
                .id()
        };
        // Process Q: shop-2 and blog-2, later.
        let q = {
            let world = Arc::clone(&world);
            move || {
                let world = Arc::clone(&world);
                async move {
                    let (reads, _reader) = process_reads(world.start, mode).await;
                    let shop =
                        madsim::task::spawn_local(runtime(Arc::clone(&world), 2, 0, reads.clone()));
                    let blog = madsim::task::spawn_local(runtime(Arc::clone(&world), 3, 0, reads));
                    let _ = (shop.await, blog.await);
                }
            }
        };
        sleep(Duration::from_millis(1_000)).await;
        let counted = || {
            p_gets
                .lock()
                .unwrap()
                .as_ref()
                .map_or(0, |g| g.load(Ordering::Relaxed))
        };
        let from = counted();
        sleep(Duration::from_millis(stop_ms - 1_000)).await;
        let p_gets = (counted() - from, stop_ms - 1_000);
        if scenario == Scenario::ProcessDies {
            handle.kill(p);
        }
        let stopped_at = world.now();
        sleep(Duration::from_millis(other_after)).await;
        handle
            .create_node()
            .name("q")
            .ip("10.0.1.2".parse().unwrap())
            .init(q)
            .build();
        sleep(Duration::from_millis(
            RUN_MS.saturating_sub(stop_ms + other_after) + 1_000,
        ))
        .await;
        let records = store
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(k, (body, _))| Some((k.clone(), OwnerRecord::decode(body)?)))
            .filter(|(k, _)| k.starts_with("state/"))
            .collect();
        let st = std::mem::take(&mut *world.st.lock().unwrap());
        Outcome {
            records,
            st,
            stopped_at,
            p_gets,
            gap_bound: if scenario == Scenario::ReaderEnds {
                READER_ENDED_GAP_MS
            } else {
                ROUND_GAP_MS
            },
        }
    })
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

fn first_by(o: &Outcome, node: usize, start: u32, key: &str) -> Option<u64> {
    o.st.acquired
        .iter()
        .find(|(n, s, k, _)| *n == node && *s == start && k == key)
        .map(|(_, _, _, g)| *g)
}

fn common_checks(seed: u64, o: &Outcome) {
    for (runtime, gap) in &o.st.round_gaps {
        assert!(
            *gap <= o.gap_bound,
            "seed {seed}: {} (start {}) went {gap} ms without a round of peer reads",
            NAMES[runtime.0],
            runtime.1
        );
    }
    for (key, claims) in &o.st.claims {
        if let Some(v) = double_ownership(claims) {
            panic!("seed {seed}: two owners of {key}: {v:?}");
        }
    }
    for (key, record) in &o.records {
        let app = key.split('/').nth(2).unwrap();
        if let Some((holder, _)) = &record.holder {
            assert!(
                holder.starts_with(&format!("{app}-")),
                "seed {seed}: {key} names {holder}"
            );
        }
    }
}

#[test]
fn a_process_dying_ends_both_node_ids_and_each_app_fails_over_on_its_own() {
    for seed in 0..seeds() {
        let o = simulate(seed, Scenario::ProcessDies);
        common_checks(seed, &o);
        for (first, then) in [(0, 2), (1, 3)] {
            for tail in TAILS {
                let key = record_key(first, tail);
                let (Some(a), Some(b)) =
                    (first_by(&o, first, 0, &key), first_by(&o, then, 0, &key))
                else {
                    panic!(
                        "seed {seed}: {key} not taken over by {} from {} (stopped at {})",
                        NAMES[then], NAMES[first], o.stopped_at
                    );
                };
                assert_eq!(b, a + 1, "seed {seed}: {key}");
            }
        }
    }
}

#[test]
fn one_runtime_stopping_leaves_its_sibling_and_restarts_at_a_newer_generation() {
    for seed in 0..seeds() {
        let o = simulate(seed, Scenario::OneRuntimeStops);
        common_checks(seed, &o);
        for tail in TAILS {
            // The sibling's actors never moved: shop-1 still holds them,
            // at their first generation, and shop-2 never got them.
            let shop = record_key(0, tail);
            assert_eq!(first_by(&o, 0, 0, &shop), Some(1), "seed {seed}: {shop}");
            assert_eq!(first_by(&o, 2, 0, &shop), None, "seed {seed}: {shop} moved");
            let record = &o.records[&shop];
            assert_eq!(
                record.holder.as_ref().map(|(h, _)| h.as_str()),
                Some("shop-1"),
                "seed {seed}"
            );
            assert_eq!(record.generation, 1, "seed {seed}: {shop}");
            // The stopped runtime's actors were taken again, by its own
            // app's other node or by the runtime restarted in place, only at
            // a newer generation; never by another app's node.
            let blog = record_key(1, tail);
            let first = first_by(&o, 1, 0, &blog).expect("blog-1 took it first");
            let later: Vec<u64> =
                o.st.acquired
                    .iter()
                    .filter(|(n, s, k, _)| *k == blog && (*n, *s) != (1, 0))
                    .map(|(n, _, _, g)| {
                        assert_eq!(APPS[*n], "blog", "seed {seed}: {} took {blog}", NAMES[*n]);
                        *g
                    })
                    .collect();
            assert!(!later.is_empty(), "seed {seed}: {blog} never taken again");
            assert!(
                later.iter().all(|g| *g > first),
                "seed {seed}: {blog} {later:?}"
            );
        }
    }
}

#[test]
fn the_first_runtime_stopping_leaves_the_process_reads_to_its_sibling() {
    for seed in 0..seeds() {
        let o = simulate(seed, Scenario::FirstRuntimeStops);
        common_checks(seed, &o);
        assert!(
            o.st.round_gaps.contains_key(&(1, 0)),
            "seed {seed}: blog-1 never saw a round"
        );
        // Its actors were taken over by its own app's other node, at a
        // newer generation.
        for tail in TAILS {
            let key = record_key(0, tail);
            let (Some(a), Some(b)) = (first_by(&o, 0, 0, &key), first_by(&o, 2, 0, &key)) else {
                panic!("seed {seed}: {key} not taken over by shop-2");
            };
            assert!(b > a, "seed {seed}: {key}");
        }
    }
}

/// The process reads each node once a round for both its runtimes: four
/// nodes (its own two, read as each other's peer, and two of process Q),
/// where its runtimes reading apart read three each. Counted while both
/// run, before process Q starts.
#[test]
fn the_process_reads_each_peer_once_a_round() {
    let per_round = |o: &Outcome| o.p_gets.0 as f64 / (o.p_gets.1 as f64 / PERIOD_MS as f64);
    let (mut shared, mut apart) = (0.0, 0.0);
    let runs = seeds().min(20);
    for seed in 0..runs {
        let o = simulate(seed, Scenario::OneRuntimeStops);
        let rounds = o.p_gets.1 / PERIOD_MS + 1;
        assert!(
            o.p_gets.0 <= 4 * rounds,
            "seed {seed}: {} reads of nodes/ in {} ms",
            o.p_gets.0,
            o.p_gets.1
        );
        shared += per_round(&o);
        let o = simulate_in(seed, Scenario::OneRuntimeStops, Mode::Apart);
        common_checks(seed, &o);
        assert!(o.p_gets.0 > 4 * rounds, "seed {seed}: apart {:?}", o.p_gets);
        apart += per_round(&o);
    }
    eprintln!(
        "reads of nodes/ per round by process P: {:.2} shared, {:.2} apart",
        shared / runs as f64,
        apart / runs as f64
    );
}

/// The broken reader, whose rounds end with the runtime that joined them
/// first: its sibling goes without peer reads, and the check catches it.
#[test]
fn a_reader_that_ends_with_its_first_runtime_is_caught() {
    let caught = (0..seeds().min(20)).find(|&seed| {
        let o = simulate_in(
            seed,
            Scenario::FirstRuntimeStops,
            Mode::Shared(ReaderFault::EndsWithFirst),
        );
        o.st.round_gaps
            .get(&(1, 0))
            .is_some_and(|g| *g > ROUND_GAP_MS)
    });
    assert!(caught.is_some(), "the broken reader was never caught");
}

/// The process's reader ending (a panic in it) leaves each runtime to
/// read its peers itself: none goes longer than [`READER_ENDED_GAP_MS`]
/// without them, and both keep their actors at their first generation
/// (nothing fails over a process that still renews).
#[test]
fn the_process_reader_ending_leaves_each_runtime_reading_alone() {
    let mut longest = 0;
    for seed in 0..seeds() {
        let o = simulate(seed, Scenario::ReaderEnds);
        common_checks(seed, &o);
        for node in [0, 1] {
            assert!(
                o.st.round_gaps.contains_key(&(node, 0)),
                "seed {seed}: {} never saw a round",
                NAMES[node]
            );
            longest = longest.max(o.st.round_gaps[&(node, 0)]);
        }
        // Both runtimes of P keep their actors: nothing failed over.
        for node in [0, 1] {
            for tail in TAILS {
                let key = record_key(node, tail);
                let gens: Vec<u64> =
                    o.st.acquired
                        .iter()
                        .filter(|(_, _, k, _)| *k == key)
                        .map(|(_, _, _, g)| *g)
                        .collect();
                assert_eq!(gens.len(), 1, "seed {seed}: {key} {gens:?}");
            }
        }
    }
    eprintln!("longest gap of P's runtimes once the reader ended: {longest} ms");
}

/// The broken variant whose runtimes never read alone: once the process's
/// reader ended, they go without peer reads, and the check catches it.
#[test]
fn runtimes_that_never_read_alone_once_the_reader_ended_are_caught() {
    let caught = (0..seeds().min(20)).find(|&seed| {
        let o = simulate_in(
            seed,
            Scenario::ReaderEnds,
            Mode::Shared(ReaderFault::NoFallback),
        );
        o.st.round_gaps.values().any(|g| *g > READER_ENDED_GAP_MS)
    });
    assert!(caught.is_some(), "the broken variant was never caught");
}

#[test]
fn a_seed_replays() {
    let (a, b) = (
        simulate(3, Scenario::OneRuntimeStops),
        simulate(3, Scenario::OneRuntimeStops),
    );
    assert_eq!(a.st.acquired, b.st.acquired);
}
