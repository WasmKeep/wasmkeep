//! The removal of released node leases by the live nodes (ADR 0020,
//! amendment of 2026-11-27) under madsim: one node id whose process stops
//! cleanly and starts again, over and over, beside removers that run
//! `wasmkeep_cluster::lease_removal::Remover` rounds, one bucket with slow
//! requests (applied up to 2.5 s after they arrive) and late replies.
//!
//! Each process of node `a` runs on the simulations' shared node
//! (`wasmkeep_sim::node`, the server's rules): its start check, which waits
//! while the key holds a removal's mark, and its lease on a task of its own.
//! It runs for a while, stops cleanly (its lease `released`), and starts
//! again as a new instance after a pause that is often longer than the
//! removal's age. So its released lease is removed while it restarts: the
//! read-delete gap the mark closes. A remover now and then dies right after
//! its mark landed (the mark stays), and another starts after a while; now
//! and then two run at once. Node `b` stopped long ago, and an ownership
//! record still names it.
//!
//! Checked: no lease a process of `a` wrote is ever deleted (a process
//! never finds its lease gone); `b`'s lease stays while the record names
//! it; and once a remover runs alone at the end, no mark is left five
//! minutes later. The runs
//! must remove leases, end marks a dead remover left and see removers die.
//! Broken on purpose, each is caught on some seed: the delete without the
//! mark (`cluster forget` before 0.9), a start check that takes a mark for
//! an object, no read of the ownership records, and marks that stay never
//! ended.
//!
//! A second seeded run pages the sweep of the records (ADR 0054, section
//! 8): pages of two keys, two a round, over two apps, while `a` holds
//! records and now and then loses a release's answer
//! (`paged_sweeps_never_remove_a_lease_a_record_names`). It checks that no
//! record ever names a node whose lease key is absent, and catches a
//! judgment kept whatever the record's `ETag` and a lease joined to a
//! sweep under way.
//!
//! A third run frees `b` (#600): a second record names it, the one a sweep
//! meets first; it is freed during the run and `x` later
//! (`a_crashed_node_is_kept_by_one_read_and_removed_once_freed`). A remover
//! keeps `b`'s lease by reading what named it alone, with no sweep, and
//! `b`'s lease must be removed by the end, with the bucket calm (no random
//! faults) from the end of the run. It catches a lease cleared on that
//! read alone. A read taken as unchanged whatever it finds is caught by
//! the unit tests only: here the last remover starts with no memory, so
//! it sweeps.
//!
//! The paged runs are also made with a node `c` that every 5 to 15 s
//! writes its lease live, writes its own record naming it, frees it (for
//! the first 30 to 50 s) or leaves it, and releases its lease: each
//! released version is due for a sweep, and the record is judged naming
//! nobody first, then names `c` for good. Since #600 a node that a record keeps is not
//! swept for again, so these sweeps are what keep judgments from the
//! sweeps before, and a judgment kept whatever its `ETag` frees `c`'s
//! lease while its record names it. These runs have a gentler bucket (one
//! request in 40 slow, one in 100 answered late) and removers that do not
//! die, so sweeps end and a remover keeps its judgments from one to the
//! next. They are checked for the rules only: the sweeps for `c` take the
//! short window in which `a`'s lease is released.
//!
//! Two fixed scenarios beside the seeded runs: a remover held between its
//! read of a mark and its delete while another ends it and the node starts
//! again (`a_held_remover_never_deletes_a_lease_a_node_wrote_after_the_mark`,
//! caught without the deadline), and a reader served absent answers and a
//! stale body in turn for three windows
//! (`stale_bodies_between_absent_answers_never_free_a_held_record`, caught
//! with the first form of the pruning and with no table).
//!
//! Not modelled: peers of `a` that could own its actors (no double
//! ownership is checked here; `madsim_node_lease` does that), and a second
//! app on the prefix.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --test madsim_lease_removal --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::lease::{Bucket, BucketError, LeaseConfig, Version};
use wasmkeep_cluster::lease_removal::{Fault, Remover, Round, Scan, Settings};
use wasmkeep_cluster::node_lease::{
    NodeLeaseObject, NodeState, OwnerRecord, Owners, ReadFault, encode_forgotten,
    forget_delete_bound_ms, forgotten,
};
use wasmkeep_cluster::store::ObjectMeta;
use wasmkeep_sim::driver::{Env, SkewedClock};
use wasmkeep_sim::node::{Breaks, LeaseNode, NodeBuckets, NodeSetup, take_marks_stayed};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node_with};

const EPOCH_MS: u64 = 1_000_000;
const APP: &str = "acme/shop";
const NODES: &str = "nodes/";
/// A heartbeat counts as live this long: three lease periods and the skew.
const HORIZON_MS: u64 = 3_200;
/// One lease write's limit: a third of `ttl - safety`.
const ATTEMPT_MS: u64 = 833;
/// Versions of the objects written before the run: far above the bucket's.
const SEEDED: u64 = 1 << 40;
/// The record naming `b` that a sweep meets first, when the run frees
/// `b` ([`Workload::frees_b`]).
const B_FIRST: &str = "state/acme/blog/owners/c/w";
/// The record node `c` writes, when its lease churns
/// ([`Workload::churn`]).
const C_RECORD: &str = "state/acme/blog/owners/c/zc";

/// The remover's settings: no period beyond the window of `cluster
/// forget`, and the hold-back scaled to these timings (40 s).
fn settings() -> Settings {
    Settings {
        after_ms: 0,
        horizon_ms: HORIZON_MS,
        config: config(),
        hold_back_ms: 40_000,
        scan: Scan::default(),
    }
}

/// What node `a` does with ownership records, and the sweep's bounds.
#[derive(Debug, Clone, Copy)]
struct Workload {
    /// Records per app (two apps) beside `b`'s: `a` holds them now and
    /// then while it runs.
    records: usize,
    /// The sweep's bounds.
    scan: Scan,
    /// A second record names `b` (`state/acme/blog/owners/c/w`, met first
    /// by a sweep, so what blocks `b`); it is freed during the run, and
    /// `x` some time later: `b`'s lease must then be removed (#600).
    frees_b: bool,
    /// Node `c`, every 5 to 15 s: its lease written live, its record
    /// ([`C_RECORD`]) written naming it then freed (for the first 30 to
    /// 50 s) or left naming it, and its lease released. Each released
    /// version needs a sweep, with judgments kept from the sweeps before
    /// (since #600 a node that a record keeps is no longer swept for
    /// again), and a judgment of the record kept whatever its `ETag` frees
    /// `c`'s lease while the record names it. With it, a gentler bucket
    /// and removers that do not die.
    churn: bool,
}

impl Workload {
    /// No records of `a`, the sweep's default bounds: one page a sweep.
    const PLAIN: Self = Self {
        records: 0,
        scan: Scan {
            page: wasmkeep_cluster::lease_removal::SCAN_PAGE,
            pages: wasmkeep_cluster::lease_removal::SCAN_PAGES,
            parallel: wasmkeep_cluster::lease_removal::SCAN_PARALLEL,
            judged_max: wasmkeep_cluster::lease_removal::JUDGED_MAX,
            blocker_reads: wasmkeep_cluster::lease_removal::BLOCKER_READS,
        },
        frees_b: false,
        churn: false,
    };

    /// Records `a` holds, and pages of two keys, two a round: a sweep
    /// crosses pages and apps over several rounds while `a` writes the
    /// records it passed.
    const PAGED: Self = Self {
        records: 3,
        scan: Scan {
            page: 2,
            pages: 2,
            parallel: 3,
            judged_max: 1_000,
            blocker_reads: 2,
        },
        frees_b: false,
        churn: false,
    };

    /// [`Self::PAGED`], with `c`'s lease written again and again.
    const CHURNED: Self = Self {
        churn: true,
        ..Self::PAGED
    };

    /// [`Self::PAGED`], with two records naming `b` that are freed one
    /// after the other.
    const FREES_B: Self = Self {
        frees_b: true,
        ..Self::PAGED
    };
}

/// ttl 3 s, grace 1 s, safety 500 ms, 200 ms of skew: in the ratios of the
/// defaults to the bucket's slowest request (2.5 s here). A mark's delete
/// is given up after 2.67 s and a mark is ended once 4.2 s old, so a
/// delete the bucket holds is applied before another remover reads the
/// mark; one held longer than that is the limit the record keeps
/// (ADR 0043, "A delete that lands late").
fn config() -> LeaseConfig {
    LeaseConfig::new(3_000, 1_000, 500, 200).unwrap()
}

#[derive(Clone, Copy)]
struct SimEnv(Instant);

impl SimEnv {
    fn now(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }
}

impl Env for SimEnv {
    fn global_ms(&self) -> u64 {
        self.now()
    }
    async fn sleep_ms(&self, ms: u64) {
        sleep(Duration::from_millis(ms)).await;
    }
}

/// What the simulation breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    Correct,
    Unmarked,
    StartOverMark,
    RecordsUnchecked,
    MarksKept,
    JudgmentsKept,
    JoinsSweep,
    BlockerFreedClears,
}

impl Variant {
    fn fault(self) -> Fault {
        match self {
            Self::Unmarked => Fault::Unmarked,
            Self::RecordsUnchecked => Fault::RecordsUnchecked,
            Self::MarksKept => Fault::MarksKept,
            Self::JudgmentsKept => Fault::JudgmentsKept,
            Self::JoinsSweep => Fault::JoinsSweep,
            Self::BlockerFreedClears => Fault::BlockerFreedClears,
            Self::Correct | Self::StartOverMark => Fault::None,
        }
    }
}

/// A heartbeat payload of `id` for the app, at 0.9.
fn payload(id: &str) -> Vec<u8> {
    format!("{id}\nhttp://{id}\n0.9.0\n{APP}\n").into_bytes()
}

/// The remover's client: the simulated bucket, with the listings and
/// plain writes a remover makes (keys, versions and last-modified times;
/// bodies read one by one). `dies`: set once its mark landed and it hangs
/// for ever, as a process killed between its two requests.
struct Removal {
    ep: EpBucket,
    die_one_in: u64,
    dies: Arc<AtomicBool>,
    /// The process is held this long before each DELETE leaves it (ms):
    /// a remover paused between its read of a mark and its delete.
    stall_ms: u64,
}

impl Removal {
    async fn listed(&self, prefix: &str) -> Result<Vec<(String, String, u64)>, BucketError> {
        Ok(self
            .ep
            .list_versions(prefix)
            .await?
            .into_iter()
            .map(|(k, v, m)| (k, v, m + EPOCH_MS))
            .collect())
    }
}

impl Bucket for Removal {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.ep.get(key).await
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.ep.create(key, body).await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        let mark = forgotten(&body).is_some();
        let written = self.ep.replace(key, body, expected).await?;
        if mark
            && self.die_one_in > 0
            && madsim::rand::random::<u64>().is_multiple_of(self.die_one_in)
        {
            self.dies.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        Ok(written)
    }
}

impl wasmkeep_cluster::control::Keys for Removal {
    async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
        Ok(self
            .listed(prefix)
            .await?
            .into_iter()
            .map(|(k, _, m)| (k, m))
            .collect())
    }
    async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
        self.ep.put(key, Vec::new()).await
    }
    async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.ep.put(key, body).await
    }
    async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
        Ok(self.ep.get(key).await?.map(|(b, _)| b))
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        if self.stall_ms > 0 {
            sleep(Duration::from_millis(self.stall_ms)).await;
        }
        self.ep.delete(key).await
    }
}

impl wasmkeep_cluster::membership::Directory for Removal {
    async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        let mut out = Vec::new();
        for (key, _, _) in self.listed(prefix).await? {
            if let Some((body, _)) = self.ep.get(&key).await? {
                out.push((key, body));
            }
        }
        Ok(out)
    }
    async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        let mut out = Vec::new();
        for key in keys {
            if let Some((body, _)) = self.ep.get(key).await? {
                out.push((key.clone(), body));
            }
        }
        Ok(out)
    }
}

impl wasmkeep_cluster::store::Store for Removal {
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError> {
        Ok(self
            .listed(prefix)
            .await?
            .into_iter()
            .map(|(key, v, m)| ObjectMeta {
                key,
                size: 0,
                modified_ms: m,
                etag: Some(v),
            })
            .collect())
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<wasmkeep_cluster::store::Page, BucketError> {
        let listed = wasmkeep_cluster::store::Store::list(self, prefix).await?;
        Ok(wasmkeep_cluster::store::page_of(listed, after, max))
    }
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
        let mut dirs: Vec<String> = self
            .listed(prefix)
            .await?
            .into_iter()
            .filter_map(|(k, _, _)| {
                let (dir, _) = k.strip_prefix(prefix)?.split_once('/')?;
                Some(dir.to_owned())
            })
            .collect();
        dirs.dedup();
        Ok(dirs)
    }
    async fn copy(&self, _from: &str, _to: &str) -> Result<(), BucketError> {
        Err(BucketError::Unavailable("no copy here".into()))
    }
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.ep.put(key, body).await
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        if self.stall_ms > 0 {
            sleep(Duration::from_millis(self.stall_ms)).await;
        }
        self.ep.delete(key).await
    }
    async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
        wasmkeep_cluster::store::Store::delete(self, key).await
    }
}

#[derive(Debug, Default)]
struct Outcome {
    /// Processes of `a` that found their lease gone or replaced.
    lost: u64,
    starts: u64,
    removed: u64,
    /// Of them, leases of `a` (the paged runs also remove `c`'s).
    removed_a: u64,
    ended: u64,
    deaths: u64,
    /// Marks left at the end.
    marks_left: u64,
    /// `b`'s lease, whose node a record names, gone.
    named_removed: bool,
    /// Checks that found a record naming a node whose lease key is absent
    /// (nothing can free that record), and the first found.
    orphaned: u64,
    orphan: Option<String>,
    /// Holds of `a` whose release did not land before it stopped: records
    /// still naming `a` once its lease was released.
    left_held: u64,
    /// Rounds that listed records and left the sweep for a later round.
    sweeps_carried: u64,
    marks_stayed: u64,
    /// Rounds that kept `b`'s lease by reading what named it alone, with
    /// no sweep (#600).
    kept_alone: u64,
    /// Every record naming `b` was freed during the run, and `b`'s lease
    /// was still there at the end ([`Workload::frees_b`]).
    b_freed: bool,
    b_stayed: bool,
}

fn simulate(seed: u64, variant: Variant, workload: Workload, duration: Duration) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let out = Arc::new(Mutex::new(Outcome::default()));
    let shared = Arc::clone(&out);
    rt.block_on(async move {
        let _modified = bucket::reset_modified();
        bucket::clear_delays();
        take_marks_stayed();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let cfg = config();
        let mut rng = Rng::new(seed ^ 0x5EED_0F0F);
        let store = Store::default();
        {
            let mut s = store.lock().unwrap();
            let b = NodeLeaseObject {
                state: NodeState::Released,
                instance: Some("old".into()),
                written_at_ms: EPOCH_MS - 60_000,
            };
            s.insert(
                format!("{NODES}b"),
                (b.encode_with(&payload("b")), SEEDED + 1),
            );
            let record = OwnerRecord {
                holder: Some(("b".into(), "old".into())),
                generation: 4,
                recorded: None,
            };
            s.insert(
                "state/acme/shop/owners/c/x".into(),
                (record.encode(), SEEDED + 2),
            );
            if workload.frees_b {
                s.insert(B_FIRST.into(), (record.encode(), SEEDED + 900));
            }
            let free = OwnerRecord {
                holder: None,
                generation: 1,
                recorded: None,
            };
            for (i, key) in records(workload.records).into_iter().enumerate() {
                s.insert(key, (free.encode(), SEEDED + 3 + i as u64));
            }
        }
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = Arc::clone(&store);
                move || {
                    bucket_node_with(
                        Arc::clone(&store),
                        bucket::Faults {
                            slow_one_in: if workload.churn { 40 } else { 8 },
                            late_reply_one_in: if workload.churn { 100 } else { 20 },
                        },
                    )
                }
            })
            .build();

        // Node `a`: runs, stops cleanly, starts again.
        let breaks = Breaks {
            start_over_mark: variant == Variant::StartOverMark,
            ..Breaks::default()
        };
        let node_seed = rng.next_u64();
        let a_out = Arc::clone(&shared);
        let restarting = Arc::new(AtomicBool::new(true));
        let a_restarting = Arc::clone(&restarting);
        let _a = handle
            .create_node()
            .name("a")
            .ip("10.0.1.1".parse().unwrap())
            .init(move || {
                let out = Arc::clone(&a_out);
                let restarting = Arc::clone(&a_restarting);
                async move {
                    let mut rng = Rng::new(node_seed);
                    let skew = i64::try_from(rng.below(401)).unwrap() - 200;
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: skew,
                    };
                    sleep(Duration::from_millis(rng.below(2_000))).await;
                    while restarting.load(Ordering::SeqCst) {
                        let instance = format!("{:08x}", madsim::rand::random::<u32>());
                        let setup = NodeSetup {
                            id: "a".into(),
                            peers: Vec::new(),
                            nodes_prefix: NODES.into(),
                            config: config(),
                            attempt_ms: ATTEMPT_MS,
                            breaks,
                        };
                        let client = async || {
                            EpBucket::connect_with_timeout(Duration::from_millis(ATTEMPT_MS)).await
                        };
                        let buckets = NodeBuckets {
                            lease: client().await,
                            task_records: client().await,
                            peers: client().await,
                            records: client().await,
                        };
                        let Some((node, task)) = LeaseNode::try_start(
                            setup,
                            &instance,
                            clock,
                            buckets,
                            payload("a"),
                            &env,
                        )
                        .await
                        else {
                            // The start found this instance's own lease
                            // ended: the process exits, and the next one
                            // has a new instance.
                            sleep(Duration::from_millis(200)).await;
                            continue;
                        };
                        out.lock().unwrap().starts += 1;
                        madsim::task::spawn_local(task.run(env));
                        let until = env.now() + 1_000 + rng.below(8_000);
                        let keys = records(workload.records);
                        let mut held = None;
                        while env.now() < until && !node.lost() {
                            match &held {
                                None if !keys.is_empty() && rng.below(20) == 0 => {
                                    let key = &keys[rng.below(keys.len() as u64) as usize];
                                    held = node.acquire(key, 1).await.ok();
                                }
                                Some(h) if rng.below(10) == 0 => {
                                    if rng.below(4) == 0 {
                                        if !node.release_answer_lost(h).await {
                                            out.lock().unwrap().left_held += 1;
                                        }
                                    } else {
                                        node.release(h).await;
                                    }
                                    held = None;
                                }
                                _ => {}
                            }
                            sleep(Duration::from_millis(50)).await;
                        }
                        if node.lost() {
                            out.lock().unwrap().lost += 1;
                        } else {
                            node.clean_stop(&env).await;
                            if node.lost() {
                                out.lock().unwrap().lost += 1;
                            }
                        }
                        sleep(Duration::from_millis(rng.below(16_000))).await;
                    }
                }
            })
            .build();

        // Node `c`: again and again, its lease written live, its record
        // (`C_RECORD`) written naming it, then freed (for the first 30 to
        // 50 s) or left naming it (a release whose answer was lost), and
        // its lease released, each released version due for a sweep. The record is
        // written while the lease is live, as a node does, and the lease
        // released only once a late write of the record has landed (the
        // bucket applies a slow request within 2.5 s): a record naming `c`
        // is never written after its release. Never over a removal's mark.
        let c_restarting = Arc::clone(&restarting);
        let _c = workload.churn.then(|| {
            handle
                .create_node()
                .name("c")
                .ip("10.0.1.2".parse().unwrap())
                .init(move || {
                    let restarting = Arc::clone(&c_restarting);
                    async move {
                        let bucket =
                            EpBucket::connect_with_timeout(Duration::from_millis(1_000)).await;
                        let key = format!("{NODES}c");
                        let lease = |state, i: u64, at| {
                            NodeLeaseObject {
                                state,
                                instance: Some(format!("c{i}")),
                                written_at_ms: at,
                            }
                            .encode_with(&payload("c"))
                        };
                        let put = async |key: &str, body: Vec<u8>| match bucket.get(key).await {
                            Ok(Some((old, v))) if forgotten(&old).is_none() => {
                                bucket.replace(key, body, &v).await.ok()
                            }
                            Ok(None) => bucket.create(key, body).await.ok(),
                            _ => None,
                        };
                        // Until then each hold of `c`'s record is released;
                        // from then on it stays (its answer lost).
                        let frees_until =
                            env.now() + 30_000 + madsim::rand::random::<u64>() % 20_000;
                        let mut i = 0u64;
                        while restarting.load(Ordering::SeqCst) {
                            i += 1;
                            let live = lease(NodeState::Live, i, env.now());
                            if let Some(v) = put(&key, live).await {
                                let record = |holder: bool| {
                                    OwnerRecord {
                                        holder: holder.then(|| ("c".into(), format!("c{i}"))),
                                        generation: i,
                                        recorded: None,
                                    }
                                    .encode()
                                };
                                let _ = put(C_RECORD, record(true)).await;
                                if env.now() < frees_until {
                                    let _ = put(C_RECORD, record(false)).await;
                                }
                                sleep(Duration::from_millis(3_000)).await;
                                let released =
                                    lease(NodeState::Released, i, env.now().saturating_sub(60_000));
                                let _ = bucket.replace(&key, released, &v).await;
                            }
                            sleep(Duration::from_millis(
                                5_000 + madsim::rand::random::<u64>() % 10_000,
                            ))
                            .await;
                        }
                    }
                })
                .build()
        });

        // Removers: one at a time mostly, now and then two; one may die
        // right after its mark landed.
        let after = Settings {
            scan: workload.scan,
            ..settings()
        };
        let bound = forget_delete_bound_ms(&cfg);
        let fault = variant.fault();
        let start_remover = |n: u64, die_one_in: u64, dies: Arc<AtomicBool>| {
            let out = Arc::clone(&shared);
            let remover_seed = seed ^ (n << 32) ^ 0xBEEF;
            handle
                .create_node()
                .name(format!("remover{n}"))
                .ip(format!("10.0.2.{}", n % 250 + 1).parse().unwrap())
                .init(move || {
                    let out = Arc::clone(&out);
                    let dies = Arc::clone(&dies);
                    async move {
                        let mut rng = Rng::new(remover_seed);
                        let skew = i64::try_from(rng.below(401)).unwrap() - 200;
                        let clock = SkewedClock {
                            global: move || env.now(),
                            skew_ms: skew,
                        };
                        let bucket = Removal {
                            ep: EpBucket::connect_with_timeout(Duration::from_millis(1_000)).await,
                            die_one_in,
                            dies,
                            stall_ms: 0,
                        };
                        let mut remover = Remover::with_fault(fault);
                        loop {
                            sleep(Duration::from_millis(300 + rng.below(1_500))).await;
                            let round: Round = match remover
                                .round(
                                    &bucket,
                                    &clock,
                                    APP,
                                    &after,
                                    || sleep(Duration::from_millis(bound)),
                                    || true,
                                )
                                .await
                            {
                                Ok(r) => r,
                                Err(_) => continue,
                            };
                            let mut o = out.lock().unwrap();
                            o.removed += round.removed.len() as u64;
                            o.removed_a +=
                                round.removed.iter().filter(|n| *n == "a").count() as u64;
                            o.ended += round.ended.len() as u64;
                            o.sweeps_carried += u64::from(round.pages > 0 && !round.swept);
                            o.kept_alone += u64::from(round.kept.iter().any(|n| n == "b"));
                        }
                    }
                })
                .build()
                .id()
        };
        let started = Instant::now();
        // When the records naming `b` are freed: the one a sweep meets
        // first, after `b` was kept by a read of it alone at least once
        // most often, then `x`.
        let mut frees: Vec<(Duration, &str)> = Vec::new();
        if workload.frees_b {
            let first = Duration::from_millis(70_000 + rng.below(30_000));
            let then = first + Duration::from_millis(10_000 + rng.below(30_000));
            frees = vec![(then, "state/acme/shop/owners/c/x"), (first, B_FIRST)];
        }
        let mut n = 0u64;
        let mut current = None;
        let mut second = None;
        while started.elapsed() < duration {
            if let Some((at, key)) = frees.last().copied()
                && started.elapsed() >= at
            {
                frees.pop();
                let free = OwnerRecord {
                    holder: None,
                    generation: 5,
                    recorded: None,
                };
                let version = SEEDED + 1_000 + frees.len() as u64;
                store
                    .lock()
                    .unwrap()
                    .insert(key.into(), (free.encode(), version));
                if frees.is_empty() {
                    shared.lock().unwrap().b_freed = true;
                }
            }
            // With `c` churning, removers keep what they judged: the run is
            // about judgments kept from sweep to sweep.
            let die_one_in = if workload.churn { 0 } else { 3 };
            if current.is_none() {
                n += 1;
                let dies = Arc::new(AtomicBool::new(false));
                current = Some((start_remover(n, die_one_in, Arc::clone(&dies)), dies));
            }
            if let Some((id, dies)) = &current
                && dies.load(Ordering::SeqCst)
            {
                handle.kill(*id);
                shared.lock().unwrap().deaths += 1;
                current = None;
                // Another node takes over after a while.
                sleep(Duration::from_millis(rng.below(3_000))).await;
                continue;
            }
            if let Some(orphan) = orphaned(&store) {
                let mut o = shared.lock().unwrap();
                o.orphaned += 1;
                o.orphan.get_or_insert(orphan);
            }
            if second.is_none() && rng.below(40) == 0 {
                n += 1;
                second = Some(start_remover(n, 0, Arc::new(AtomicBool::new(false))));
            } else if let Some(id) = second
                && rng.below(20) == 0
            {
                handle.kill(id);
                second = None;
            }
            sleep(Duration::from_millis(100)).await;
        }
        // The end: `a` stops restarting, one remover runs alone and never
        // dies.
        restarting.store(false, Ordering::SeqCst);
        if workload.frees_b {
            // Only liveness is checked from here: `b`'s lease removed.
            bucket::calm(true);
        }
        if let Some((id, _)) = current.take() {
            handle.kill(id);
        }
        if let Some(id) = second.take() {
            handle.kill(id);
        }
        n += 1;
        let _last = start_remover(n, 0, Arc::new(AtomicBool::new(false)));
        // Given time: a round stops at its first failed request, and one
        // request in eight here is slow.
        let marked = || {
            store
                .lock()
                .unwrap()
                .values()
                .any(|(body, _)| forgotten(body).is_some())
        };
        // And, once no record names `b`, its lease removed: a hold-back,
        // then a sweep.
        let b_freed = shared.lock().unwrap().b_freed;
        let b_left = || b_freed && store.lock().unwrap().contains_key(&format!("{NODES}b"));
        let quiet = Instant::now();
        sleep(Duration::from_secs(10)).await;
        while (marked() || b_left()) && quiet.elapsed() < Duration::from_secs(300) {
            sleep(Duration::from_secs(1)).await;
        }
        if let Some(orphan) = orphaned(&store) {
            let mut o = shared.lock().unwrap();
            o.orphaned += 1;
            o.orphan.get_or_insert(orphan);
        }
        let s = store.lock().unwrap();
        let mut o = shared.lock().unwrap();
        o.marks_left = s
            .values()
            .filter(|(body, _)| forgotten(body).is_some())
            .count() as u64;
        // While a record names `b` (all run long, unless it frees them):
        // a removal then is also caught as an orphaned record.
        let b_present = s.contains_key(&format!("{NODES}b"));
        o.named_removed = !o.b_freed && !b_present;
        o.b_stayed = o.b_freed && b_present;
        o.marks_stayed = take_marks_stayed();
    });
    std::mem::take(&mut *out.lock().unwrap())
}

/// The records node `a` holds now and then: two apps, so a sweep crosses
/// pages and apps over several rounds.
fn records(per_app: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for app in ["blog", "shop"] {
        for i in 0..per_app {
            keys.push(format!("state/acme/{app}/owners/c/r{i}"));
        }
    }
    keys
}

/// A record naming a node (holder, witness or tail) whose lease key is
/// absent, if there is one: nothing frees that record any more.
fn orphaned(store: &Store) -> Option<String> {
    let s = store.lock().unwrap();
    s.iter()
        .filter(|(key, _)| key.starts_with("state/") && key.contains("/owners/"))
        .find_map(|(key, (body, _))| {
            let record = OwnerRecord::decode(body)?;
            let mut names: Vec<String> = record.holder.iter().map(|(n, _)| n.clone()).collect();
            if let Some((node, _, _)) = wasmkeep_cluster::takeover::pointer(&record) {
                names.push(node.as_str().to_owned());
            }
            names
                .into_iter()
                .find(|n| !s.contains_key(&format!("{NODES}{n}")))
                .map(|n| format!("{key} names {n}"))
        })
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds_or(100)
}

fn only_seed() -> Option<u64> {
    std::env::var("WASMKEEP_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
}

/// Why a run broke the rules, if it did.
fn broken(o: &Outcome) -> Option<String> {
    if o.lost > 0 {
        return Some(format!("{} processes found their lease gone", o.lost));
    }
    if o.named_removed {
        return Some("a lease removed while a record names its node".into());
    }
    if o.orphaned > 0 {
        return Some(format!(
            "{} checks found a record naming a node with no lease: {:?}",
            o.orphaned, o.orphan
        ));
    }
    if o.marks_left > 0 {
        return Some(format!("{} marks left at the end", o.marks_left));
    }
    if o.b_stayed {
        return Some("b's lease stayed once no record named it".into());
    }
    None
}

#[test]
fn released_leases_are_removed_and_no_lease_a_node_wrote_is_deleted() {
    let range = only_seed().map_or(0..seeds(), |s| s..s + 1);
    let (mut removed, mut ended, mut deaths, mut starts, mut stayed) = (0, 0, 0, 0, 0);
    let mut removing = 0; // seeds that removed at least one lease
    for seed in range {
        let o = simulate(
            seed,
            Variant::Correct,
            Workload::PLAIN,
            Duration::from_secs(120),
        );
        if let Some(why) = broken(&o) {
            panic!("seed {seed}: {why}: {o:?}");
        }
        removed += o.removed;
        removing += u64::from(o.removed > 0);
        ended += o.ended;
        deaths += o.deaths;
        starts += o.starts;
        stayed += o.marks_stayed;
    }
    eprintln!(
        "{} seeds: {starts} starts of a, {removed} leases removed (in {removing} seeds), {deaths} removers died, \
         {ended} marks ended, {stayed} starts that gave up on a mark",
        seeds()
    );
    if only_seed().is_none() {
        let floor = (seeds() / 10).max(1);
        // A seed removes nothing when no pause of `a` outlasts what a
        // removal waits for: a lease must be released for 7.2 s (the
        // heartbeat horizon, ttl and grace) and a round that fails on a
        // slow request (one in eight, against a 1 s timeout) backs off
        // for longer each time in a row, while `a` starts again after a
        // pause under 16 s and rewrites the lease. About two seeds in
        // three remove something (a seed that does removes several, so
        // the total is no measure of it); the floor is half of the seeds.
        assert!(
            removing * 2 >= seeds(),
            "{removing} of {} seeds removed a lease ({removed} removals)",
            seeds()
        );
        assert!(deaths >= floor, "{deaths} removers died");
        assert!(ended >= floor, "{ended} marks ended");
    }
}

/// Each rule the removal rests on, broken, is caught on some seed.
#[test]
fn each_broken_removal_rule_is_caught() {
    for variant in [
        Variant::Unmarked,
        Variant::StartOverMark,
        Variant::RecordsUnchecked,
        Variant::MarksKept,
    ] {
        // Each run is short: at least 500 seeds, so a rarer race is found
        // at the default seed count too.
        let caught = (0..seeds().max(500)).find_map(|seed| {
            broken(&simulate(
                seed,
                variant,
                Workload::PLAIN,
                Duration::from_secs(120),
            ))
            .map(|why| (seed, why))
        });
        eprintln!("{variant:?}: caught at {caught:?}");
        assert!(caught.is_some(), "{variant:?} was never caught");
    }
}

/// The sweep of the records paged (ADR 0054, section 8; #478): pages of
/// two keys, two a round, over two apps, while `a` holds records now and
/// then, and now and then loses the answer of a release, so a record still
/// names it once its lease is released. Checked besides the rules above:
/// no record ever names a node whose lease key is absent (nothing would
/// free it). Leases must still be removed on some seeds, and sweeps must
/// span rounds. The same runs with `c`'s lease written again and again
/// ([`Workload::CHURNED`]) are checked for the rules. Broken on purpose,
/// each is caught on some seed: a judgment kept whatever `ETag` the record
/// is listed with (with `c`'s churn), and a lease that became due during a
/// sweep cleared by it.
#[test]
fn paged_sweeps_never_remove_a_lease_a_record_names() {
    let range = only_seed().map_or(0..seeds(), |s| s..s + 1);
    let (mut removing, mut left_held, mut removed, mut carried) = (0, 0, 0, 0);
    for seed in range {
        let o = simulate(
            seed,
            Variant::Correct,
            Workload::PAGED,
            Duration::from_secs(120),
        );
        if let Some(why) = broken(&o) {
            panic!("seed {seed}: {why}: {o:?}");
        }
        removing += u64::from(o.removed_a > 0);
        removed += o.removed_a;
        left_held += o.left_held;
        carried += o.sweeps_carried;
    }
    eprintln!(
        "{} seeds, paged: {removed} leases of a removed (in {removing} seeds), \
         {left_held} releases whose answer was lost, {carried} rounds left a sweep for the next",
        seeds()
    );
    if only_seed().is_none() {
        // Fewer than in the plain runs: each page and read is one more
        // request to a bucket that is slow one time in eight, and a
        // failed request stops the round and pauses the next ones.
        assert!(
            removing * 20 >= seeds(),
            "{removing} of {} seeds removed a lease of a",
            seeds()
        );
        assert!(left_held > 0, "no release lost its answer");
        assert!(carried > 0, "no sweep spanned rounds");
    }
    for seed in only_seed().map_or(0..seeds(), |s| s..s + 1) {
        let o = simulate(
            seed,
            Variant::Correct,
            Workload::CHURNED,
            Duration::from_secs(120),
        );
        if let Some(why) = broken(&o) {
            panic!("seed {seed}, churned: {why}: {o:?}");
        }
    }
    for (variant, workload) in [
        (Variant::JudgmentsKept, Workload::CHURNED),
        (Variant::JoinsSweep, Workload::PAGED),
    ] {
        let caught = (0..seeds().max(500)).find_map(|seed| {
            broken(&simulate(seed, variant, workload, Duration::from_secs(120)))
                .map(|why| (seed, why))
        });
        eprintln!("{variant:?}: caught at {caught:?}");
        assert!(caught.is_some(), "{variant:?} was never caught");
    }
}

/// A crashed node that records still name (#600): `b` is named by two
/// records, of two apps, under the paged sweep of
/// [`paged_sweeps_never_remove_a_lease_a_record_names`]. A remover that
/// found `b` named reads what named it alone at each hold-back, with no
/// sweep, until that record is freed; then a sweep finds the other and
/// keeps the lease; once both are freed `b`'s lease is removed. Checked
/// besides the rules above: `b`'s lease is never removed while a record
/// names it (an orphaned record), and it is removed by the end. Rounds
/// must keep a lease by that one read. Broken on purpose, caught on some
/// seed: a lease cleared because what named it no longer does, with no
/// sweep. (What named it taken as unchanged whatever the read finds,
/// `Fault::BlockerKept`, is caught by the unit tests: the last remover
/// here starts with no memory and sweeps.)
#[test]
fn a_crashed_node_is_kept_by_one_read_and_removed_once_freed() {
    let range = only_seed().map_or(0..seeds(), |s| s..s + 1);
    let mut kept_alone = 0;
    for seed in range {
        let o = simulate(
            seed,
            Variant::Correct,
            Workload::FREES_B,
            Duration::from_secs(150),
        );
        if let Some(why) = broken(&o) {
            panic!("seed {seed}: {why}: {o:?}");
        }
        assert!(o.b_freed, "seed {seed}: the run never freed b: {o:?}");
        kept_alone += o.kept_alone;
    }
    eprintln!(
        "{} seeds, freeing b: {kept_alone} rounds kept a lease by one read",
        seeds()
    );
    if only_seed().is_none() {
        assert!(kept_alone > 0, "no round kept a lease by one read");
    }
    let caught = (0..seeds().max(500)).find_map(|seed| {
        broken(&simulate(
            seed,
            Variant::BlockerFreedClears,
            Workload::FREES_B,
            Duration::from_secs(150),
        ))
        .map(|why| (seed, why))
    });
    eprintln!("BlockerFreedClears: caught at {caught:?}");
    assert!(caught.is_some(), "BlockerFreedClears was never caught");
}

/// A fixed scenario (ADR 0020, amendment of 2026-11-27): two removers end
/// one mark that stayed. The first reads the mark, then is held 12 s
/// before its delete leaves the process; the second deletes the mark at
/// once, and node `a`, starting under that id, creates its lease. The
/// first's deadline (2.67 s, taken before its read) passed long before it
/// could send: it sends nothing, and `a` keeps its lease. Without the
/// deadline, its delete removes the lease `a` wrote.
fn held_remover(fault: Fault) -> bool {
    let rt = Runtime::with_seed_and_config(1, madsim::Config::default());
    let lost = Arc::new(AtomicBool::new(false));
    let out = Arc::clone(&lost);
    rt.block_on(async move {
        let _modified = bucket::reset_modified();
        bucket::clear_delays();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let store = Store::default();
        {
            let mut s = store.lock().unwrap();
            s.insert(
                format!("{NODES}a"),
                (encode_forgotten(EPOCH_MS - 60_000), SEEDED + 1),
            );
        }
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = Arc::clone(&store);
                move || bucket_node_with(Arc::clone(&store), bucket::Faults::default())
            })
            .build();
        let bound = forget_delete_bound_ms(&config());
        let remover = |name: &str, ip: &str, after_ms: u64, stall_ms: u64, fault: Fault| {
            handle
                .create_node()
                .name(name)
                .ip(ip.parse().unwrap())
                .init(move || async move {
                    sleep(Duration::from_millis(after_ms)).await;
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: 0,
                    };
                    let bucket = Removal {
                        ep: EpBucket::connect_with_timeout(Duration::from_millis(1_000)).await,
                        die_one_in: 0,
                        dies: Arc::new(AtomicBool::new(false)),
                        stall_ms,
                    };
                    let _ = Remover::with_fault(fault)
                        .round(
                            &bucket,
                            &clock,
                            APP,
                            &settings(),
                            || sleep(Duration::from_millis(bound)),
                            || true,
                        )
                        .await;
                })
                .build()
        };
        // Once the mark lists as old enough to be read (written at 0).
        let _held = remover("held", "10.0.2.1", 5_000, 12_000, fault);
        let _other = remover("other", "10.0.2.2", 5_500, 0, Fault::None);
        let a_lost = Arc::clone(&out);
        let _a = handle
            .create_node()
            .name("a")
            .ip("10.0.1.1".parse().unwrap())
            .init(move || {
                let lost = Arc::clone(&a_lost);
                async move {
                    sleep(Duration::from_millis(6_000)).await;
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: 0,
                    };
                    let setup = NodeSetup {
                        id: "a".into(),
                        peers: Vec::new(),
                        nodes_prefix: NODES.into(),
                        config: config(),
                        attempt_ms: ATTEMPT_MS,
                        breaks: Breaks::default(),
                    };
                    let client = async || {
                        EpBucket::connect_with_timeout(Duration::from_millis(ATTEMPT_MS)).await
                    };
                    let buckets = NodeBuckets {
                        lease: client().await,
                        task_records: client().await,
                        peers: client().await,
                        records: client().await,
                    };
                    let (node, task) =
                        LeaseNode::start(setup, "i2", clock, buckets, payload("a"), &env).await;
                    madsim::task::spawn_local(task.run(env));
                    for _ in 0..400 {
                        sleep(Duration::from_millis(50)).await;
                        if node.lost() {
                            lost.store(true, Ordering::SeqCst);
                        }
                    }
                }
            })
            .build();
        sleep(Duration::from_secs(30)).await;
        let s = store.lock().unwrap();
        let live = s.get(&format!("{NODES}a")).is_some_and(|(body, _)| {
            NodeLeaseObject::decode(body).is_some_and(|o| o.state == NodeState::Live)
        });
        if !live {
            out.store(true, Ordering::SeqCst);
        }
    });
    lost.load(Ordering::SeqCst)
}

#[test]
fn a_held_remover_never_deletes_a_lease_a_node_wrote_after_the_mark() {
    assert!(!held_remover(Fault::None), "the node lost its lease");
    assert!(
        held_remover(Fault::NoDeadline),
        "without the deadline the held delete was never caught"
    );
}

/// A node lease read as a script says: `bodies` in turn, `None` absent.
struct Scripted {
    record: Vec<u8>,
    bodies: Vec<Option<Vec<u8>>>,
    next: std::sync::atomic::AtomicUsize,
    acquired: Arc<AtomicBool>,
}

impl Bucket for &Scripted {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        if key == "owners/t/c/x" {
            return Ok(Some((self.record.clone(), Version("r1".into()))));
        }
        let i = self.next.fetch_add(1, Ordering::SeqCst);
        Ok(self.bodies[i % self.bodies.len()]
            .clone()
            .map(|b| (b, Version(format!("n{i}")))))
    }
    async fn create(&self, _key: &str, _body: Vec<u8>) -> Result<Version, BucketError> {
        self.acquired.store(true, Ordering::SeqCst);
        Ok(Version("r2".into()))
    }
    async fn replace(
        &self,
        _key: &str,
        _body: Vec<u8>,
        _expected: &Version,
    ) -> Result<Version, BucketError> {
        self.acquired.store(true, Ordering::SeqCst);
        Ok(Version("r2".into()))
    }
}

/// A fixed scenario (ADR 0020, amendment of 2026-11-27): node `b` runs as
/// `i2` and holds the actor; this process read `i2`'s live body once.
/// Then, for three times ttl plus grace, every read of `b`'s lease answers
/// absent or with `i1`'s last live body (a stale replica around a delete),
/// in turn, while this process tries to acquire the actor every 250 ms.
/// The stale bodies keep the absence from ever spanning the window, so
/// the newest held stays `i2`'s and the record is never judged free on
/// `i1`'s body. With only newer bodies ending the absence (the first form
/// of the pruning), the entry is dropped and the next stale body frees it;
/// with no table at all, at once.
fn stale_between_absent(fault: ReadFault) -> bool {
    let rt = Runtime::with_seed_and_config(1, madsim::Config::default());
    rt.block_on(async move {
        let env = SimEnv(Instant::now());
        let clock = SkewedClock {
            global: move || env.now(),
            skew_ms: 0,
        };
        let cfg = config();
        let live = |instance: &str, at: u64| {
            NodeLeaseObject {
                state: NodeState::Live,
                instance: Some(instance.into()),
                written_at_ms: at,
            }
            .encode_with(&payload("b"))
        };
        let record = OwnerRecord {
            holder: Some(("b".into(), "i2".into())),
            generation: 3,
            recorded: None,
        }
        .encode();
        let acquired = Arc::new(AtomicBool::new(false));
        let scripted = Scripted {
            record,
            bodies: vec![None, Some(live("i1", EPOCH_MS - 30_000))],
            next: std::sync::atomic::AtomicUsize::new(0),
            acquired: Arc::clone(&acquired),
        };
        let reads = Arc::new(wasmkeep_cluster::node_lease::NewestReads::with_fault(fault));
        let i2 = NodeLeaseObject::decode(&live("i2", EPOCH_MS - 10_000)).unwrap();
        reads.observe("b", &i2, &cfg);
        let owners = Owners::new(&scripted, clock, "a", "ia", NODES, cfg).with_reads(reads);
        let window = cfg.ttl_ms() + cfg.grace_ms();
        let until = env.now() + 3 * window;
        while env.now() < until && !acquired.load(Ordering::SeqCst) {
            let _ = owners
                .acquire("owners/t/c/x", || true, async || Ok(1))
                .await;
            sleep(Duration::from_millis(250)).await;
        }
        acquired.load(Ordering::SeqCst)
    })
}

#[test]
fn stale_bodies_between_absent_answers_never_free_a_held_record() {
    assert!(
        !stale_between_absent(ReadFault::None),
        "a held record was freed"
    );
    assert!(
        stale_between_absent(ReadFault::GoneIgnoresOlder),
        "the first form of the pruning was never caught"
    );
    assert!(
        stale_between_absent(ReadFault::Off),
        "no table was never caught"
    );
}

/// A listing shared by two removers must not give the second one a new
/// time budget when it resumes. The mark is old enough to end.
#[test]
fn a_shared_listing_keeps_its_original_removal_deadline() {
    use wasmkeep_cluster::lease_removal::NodeListing;
    let rt = Runtime::with_seed_and_config(1, madsim::Config::default());
    rt.block_on(async move {
        let _modified = bucket::reset_modified();
        bucket::clear_delays();
        let store = Store::default();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = store.clone();
                move || bucket_node_with(store.clone(), bucket::Faults::default())
            })
            .build();
        let finished = Arc::new(AtomicBool::new(false));
        let done = finished.clone();
        let _node = handle
            .create_node()
            .name("apps")
            .ip("10.0.2.1".parse().unwrap())
            .init(move || {
                let done = done.clone();
                async move {
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: 0,
                    };
                    let bucket = Removal {
                        ep: EpBucket::connect_with_timeout(Duration::from_secs(1)).await,
                        die_one_in: 0,
                        dies: Arc::new(AtomicBool::new(false)),
                        stall_ms: 0,
                    };
                    bucket
                        .create("nodes/a", encode_forgotten(EPOCH_MS - 60_000))
                        .await
                        .unwrap();
                    sleep(Duration::from_secs(5)).await;
                    let listed = NodeListing::read(&bucket, &clock).await;
                    assert!(listed.is_ok());
                    let give_up =
                        || sleep(Duration::from_millis(forget_delete_bound_ms(&config())));
                    let first = Remover::new()
                        .round_from(
                            listed.clone(),
                            &bucket,
                            &clock,
                            APP,
                            &settings(),
                            give_up,
                            || false,
                            || Some(()),
                        )
                        .await
                        .unwrap();
                    assert!(first.ended.is_empty());
                    // A sibling is ending marks. Leave this one to it.
                    let busy = Remover::new()
                        .round_from(
                            listed.clone(),
                            &bucket,
                            &clock,
                            APP,
                            &settings(),
                            give_up,
                            || true,
                            || None::<()>,
                        )
                        .await
                        .unwrap();
                    assert!(busy.ended.is_empty());
                    sleep(Duration::from_secs(5)).await;
                    let late = Remover::new()
                        .round_from(
                            listed,
                            &bucket,
                            &clock,
                            "acme/blog",
                            &settings(),
                            give_up,
                            || true,
                            || Some(()),
                        )
                        .await
                        .unwrap();
                    assert!(late.ended.is_empty());
                    assert!(bucket.get("nodes/a").await.unwrap().is_some());
                    let fresh = Remover::new()
                        .round(&bucket, &clock, APP, &settings(), give_up, || true)
                        .await
                        .unwrap();
                    assert_eq!(fresh.ended, ["a"]);
                    done.store(true, Ordering::SeqCst);
                }
            })
            .build();
        sleep(Duration::from_secs(15)).await;
        assert!(finished.load(Ordering::SeqCst));
    });
}
