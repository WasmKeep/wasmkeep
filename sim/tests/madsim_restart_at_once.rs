//! A node started again right after its stop (ADR 0020, amendment of 2026-12-24), under
//! madsim: one node id, stopped and started over and over, sometimes as two processes at
//! once, sometimes on a machine with another clock, and sometimes while the lease it
//! follows is being removed, and one bucket that applies one
//! request in ten late and answers another in ten only after its client gave up.
//!
//! Each process sends PUTs and DELETEs in the background as long as it runs, each under a
//! key of its own that names the process. At its stop some are under way, and some of
//! those are cut. It then asks the server's own rule ([`Unfinished`]) whether anything it
//! sent may still land, and says so in its `released` lease; a process with too little
//! time for its stop does not. The start check runs the server's rule too
//! ([`follows_at_once_from_ms`]).
//!
//! Checked: once a process wrote its first lease over that of a complete stop, nothing
//! that an earlier process sent lands any more; the bodies of successive processes are
//! dated in the order they were written; two processes never have a valid lease at once;
//! and a process does start at once after a complete stop, and only then. Each broken
//! variant must be caught: the stop that does not look at what is under way, the one that
//! forgets the requests nobody answered, a lease that says it whatever the stop did, and
//! a start that does not wait for the date.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::finishing::Unfinished;
use wasmkeep_cluster::lease::{Bucket, BucketError, LeaseConfig};
use wasmkeep_cluster::node_lease::{
    NodeLeaseObject, NodeState, encode_forgotten, is_stopped_complete,
};
use wasmkeep_sim::driver::{Env, SkewedClock};
use wasmkeep_sim::node::{Breaks, LeaseNode, NodeBuckets, NodeSetup, UNRESOLVED_WAIT_MS};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node_with};

const NODES: &str = "nodes/";
const EPOCH_MS: u64 = 1_000_000;
/// The bucket client's timeout (`EpBucket::connect`).
const ATTEMPT_MS: u64 = 300;

/// ttl 1 s, grace 500 ms, safety 200 ms, skew 300 ms.
fn config() -> LeaseConfig {
    LeaseConfig::new(1_000, 500, 200, 300).unwrap()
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

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Variant {
    Correct,
    /// The stop does not wait for what is under way, and says it is done.
    IgnoresUnderWay,
    /// The stop forgets the requests that ended without an answer.
    ForgetsUnknown,
    /// Every `released` lease says that its stop was complete.
    AlwaysSaysSo,
    /// The first write does not wait for the date of the lease it follows.
    WhateverTheDate,
}

/// What a process of the past left in the bucket when its successor wrote its lease.
struct Left {
    instance: String,
    keys: BTreeSet<String>,
}

#[derive(Default)]
struct Seen {
    left: Vec<Left>,
    /// The processes whose lease is valid now.
    valid: BTreeSet<String>,
    broken: Option<String>,
    at_once: u64,
    waited: u64,
    cut: u64,
    /// Released leases removed while a process started.
    removed: u64,
    /// Every process has stopped.
    done: bool,
}

impl Seen {
    fn breaks(&mut self, what: String) {
        self.broken.get_or_insert(what);
    }
}

/// The keys of `instance` that show what of it landed: the objects it put, and those it
/// has deleted (seeded before it ran) by their absence.
fn keys_of(store: &Store, instance: &str) -> BTreeSet<String> {
    let store = store.lock().unwrap();
    let mark = format!("/{instance}/");
    store
        .keys()
        .filter(|k| k.contains(&mark))
        .cloned()
        .collect()
}

fn lease_of(store: &Store) -> Option<Vec<u8>> {
    let store = store.lock().unwrap();
    store.get("nodes/n1").map(|(body, _)| body.clone())
}

/// A write under way: ended when dropped, without an answer if nothing said otherwise.
struct Writing {
    of: Rc<std::cell::RefCell<Unfinished>>,
    env: SimEnv,
    known: bool,
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.of.borrow_mut().end(self.known, self.env.now());
    }
}

/// One process of the node, from its start to its stop.
async fn one_life(
    env: SimEnv,
    skew_ms: i64,
    seed: u64,
    variant: Variant,
    store: Store,
    seen: Arc<Mutex<Seen>>,
) {
    let cfg = config();
    let mut rng = Rng::new(seed);
    let instance = format!("{:016x}", madsim::rand::random::<u64>());
    let clock = SkewedClock {
        global: move || env.now(),
        skew_ms,
    };
    let breaks = Breaks {
        follow_whatever_the_date: variant == Variant::WhateverTheDate,
        ..Breaks::default()
    };
    let setup = NodeSetup {
        id: "n1".to_owned(),
        peers: Vec::new(),
        nodes_prefix: NODES.to_owned(),
        config: cfg,
        attempt_ms: ATTEMPT_MS,
        breaks,
    };
    let buckets = NodeBuckets {
        lease: EpBucket::connect().await,
        task_records: EpBucket::connect().await,
        peers: EpBucket::connect().await,
        records: EpBucket::connect().await,
    };
    // What its DELETEs remove, there before it starts.
    for n in 0..200 {
        let key = format!("d/{instance}/{n}");
        store.lock().unwrap().insert(key, (Vec::new(), 1));
    }
    let before = lease_of(&store);
    let began = env.now();
    let Some((node, task)) =
        LeaseNode::try_start(setup, &instance, clock, buckets, Vec::new(), &env).await
    else {
        return;
    };
    {
        let mut s = seen.lock().unwrap();
        // The first write landed a moment ago at most: what the processes before had
        // landed by then. One that stopped without a word is waited for as ever, which
        // is not judged here.
        if let Some(prev) = before.as_deref().and_then(NodeLeaseObject::decode)
            && prev.state == NodeState::Released
        {
            let quick = env.now() - began < cfg.ttl_ms();
            let said = before.as_deref().is_some_and(is_stopped_complete);
            if said {
                s.at_once += u64::from(quick);
                let gone = prev.instance.unwrap();
                let keys = keys_of(&store, &gone);
                s.left.push(Left {
                    instance: gone,
                    keys,
                });
            } else {
                s.waited += 1;
                // Its date is up to a renewal old.
                if quick && env.now().saturating_add_signed(skew_ms) < prev.written_at_ms + 1_500 {
                    s.breaks(format!(
                        "{instance} did not wait over a stop without a word"
                    ));
                }
            }
        }
        // Not if another process wrote over it already.
        let mine = lease_of(&store)
            .as_deref()
            .and_then(NodeLeaseObject::decode)
            .filter(|o| o.instance.as_deref() == Some(instance.as_str()));
        if let Some(first) = mine.map(|o| o.written_at_ms) {
            // The last date of the one before it, whose body this one replaced.
            let last = before.as_deref().and_then(NodeLeaseObject::decode);
            if let Some(last) = last.map(|o| o.written_at_ms)
                && first <= last
            {
                s.breaks(format!(
                    "{instance}'s lease is dated {first}, the one before it {last}"
                ));
            }
        }
    }
    let node = Rc::new(node);
    madsim::task::spawn_local(task.run(env));
    // Its writes, each on a task of its own, until the stop.
    let writes: Rc<std::cell::RefCell<Unfinished>> = Rc::default();
    let client = Rc::new(EpBucket::connect().await);
    let stop_at = env.now() + 300 + rng.below(2_500);
    let mut sent = Vec::new();
    let mut n = 0;
    // Half of them write little, so that every request may well be answered.
    let most = if rng.chance(50) { rng.below(4) } else { 200 };
    while env.now() < stop_at && !node.lost() {
        {
            let mut s = seen.lock().unwrap();
            if node.lease_valid() {
                s.valid.insert(instance.clone());
            } else {
                s.valid.remove(&instance);
            }
            if s.valid.len() > 1 {
                let both = format!("{:?} are valid at once", s.valid);
                s.breaks(both);
            }
        }
        sleep(Duration::from_millis(20 + rng.below(60))).await;
        if n >= most {
            continue;
        }
        assert!(writes.borrow_mut().begin());
        let (client, id) = (Rc::clone(&client), instance.clone());
        let writing = Writing {
            of: Rc::clone(&writes),
            env,
            known: false,
        };
        let put = rng.chance(50);
        sent.push(madsim::task::spawn_local(async move {
            // The whole of it, not its one field used here: dropped with this task.
            let mut writing = writing;
            let done = if put {
                client.put(&format!("w/{id}/{n}"), Vec::new()).await
            } else {
                client.delete(&format!("d/{id}/{n}")).await
            };
            writing.known = !matches!(done, Err(BucketError::Unavailable(_)));
        }));
        n += 1;
    }
    seen.lock().unwrap().valid.remove(&instance);
    if node.lost() {
        return;
    }
    // Some of what is under way is cut, as a step past its stop's limit is.
    if rng.chance(30) {
        for task in &sent {
            if !task.is_finished() && rng.chance(50) {
                task.abort();
                seen.lock().unwrap().cut += 1;
            }
        }
    }
    writes.borrow_mut().close();
    let until = env.now() + rng.below(600);
    let finished = loop {
        let said = writes.borrow().finished(env.now(), UNRESOLVED_WAIT_MS);
        match said {
            Some(said) => break said,
            None if env.now() >= until => break false,
            None => sleep(Duration::from_millis(10)).await,
        }
    };
    let says = match variant {
        Variant::Correct | Variant::WhateverTheDate => finished,
        // Nothing unanswered before the stop, whatever is still under way.
        Variant::IgnoresUnderWay => {
            let mut unknown_only = writes.borrow().clone();
            while unknown_only
                .finished(env.now(), UNRESOLVED_WAIT_MS)
                .is_none()
            {
                unknown_only.end(true, env.now());
            }
            unknown_only.finished(env.now(), UNRESOLVED_WAIT_MS) == Some(true)
        }
        Variant::ForgetsUnknown => writes.borrow().finished(u64::MAX, 0).is_some(),
        Variant::AlwaysSaysSo => true,
    };
    node.stop(&env, says.then_some(instance.as_str())).await;
}

/// Removes the node's released lease as the live nodes do (a day after its release; here
/// right while its successor starts): the mark over the version read, then the delete.
async fn remove_released(env: SimEnv, after_ms: u64, seen: Arc<Mutex<Seen>>) {
    sleep(Duration::from_millis(after_ms)).await;
    let bucket = EpBucket::connect().await;
    let Ok(Some((body, version))) = bucket.get("nodes/n1").await else {
        return;
    };
    let released = NodeLeaseObject::decode(&body).is_some_and(|o| o.state == NodeState::Released);
    if !released {
        return;
    }
    let mark = encode_forgotten(env.now());
    // Without an answer it may land for a while yet: the command is run again, and ends
    // what it finds.
    let until = match bucket.replace("nodes/n1", mark.clone(), &version).await {
        Ok(_) => env.now(),
        Err(BucketError::Conflict) => return,
        Err(BucketError::Unavailable(_)) => env.now() + UNRESOLVED_WAIT_MS,
    };
    loop {
        match bucket.get("nodes/n1").await {
            Ok(Some((body, _))) if body == mark => {
                let _ = bucket.delete("nodes/n1").await;
            }
            Ok(_) if env.now() >= until => break,
            Ok(_) => {}
            Err(_) => {}
        }
        sleep(Duration::from_millis(100)).await;
    }
    seen.lock().unwrap().removed += 1;
}

/// The node's processes, one after the other, and now and then two at once.
async fn lives(env: SimEnv, seed: u64, variant: Variant, store: Store, seen: Arc<Mutex<Seen>>) {
    let mut rng = Rng::new(seed ^ 0x5E57_A271);
    let skew = |rng: &mut Rng| i64::try_from(rng.below(601)).unwrap() - 300;
    let mut skew_ms = skew(&mut rng);
    for life in 0..14u64 {
        // Now and then the id comes back on another machine, whose clock is often as far
        // off as allowed.
        if rng.chance(30) {
            skew_ms = match rng.below(3) {
                0 => -300,
                1 => 300,
                _ => skew(&mut rng),
            };
        }
        if rng.chance(15) {
            let after = rng.below(300);
            madsim::task::spawn_local(remove_released(env, after, Arc::clone(&seen)));
        }
        let both = rng.chance(20);
        let ends: Vec<_> = (0..=u64::from(both))
            .map(|salt| {
                madsim::task::spawn_local(one_life(
                    env,
                    skew_ms,
                    seed ^ (life << 32) ^ (salt << 20),
                    variant,
                    Arc::clone(&store),
                    Arc::clone(&seen),
                ))
            })
            .collect();
        for end in ends {
            end.await.unwrap();
        }
        if rng.chance(50) {
            sleep(Duration::from_millis(rng.below(300))).await;
        }
    }
    seen.lock().unwrap().done = true;
}

struct Outcome {
    broken: Option<String>,
    removed: u64,
    at_once: u64,
    waited: u64,
    cut: u64,
}

fn simulate(seed: u64, variant: Variant) -> Outcome {
    bucket::clear_delays();
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let seen = Arc::new(Mutex::new(Seen::default()));
    let out = Arc::clone(&seen);
    rt.block_on(async move {
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let store = Store::default();
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = Arc::clone(&store);
                move || {
                    let faults = bucket::Faults {
                        slow_one_in: 10,
                        late_reply_one_in: 10,
                    };
                    bucket_node_with(Arc::clone(&store), faults)
                }
            })
            .build();
        let _node = handle
            .create_node()
            .name("n1")
            .ip("10.0.1.1".parse().unwrap())
            .init({
                let (store, seen) = (Arc::clone(&store), Arc::clone(&seen));
                move || lives(env, seed, variant, Arc::clone(&store), Arc::clone(&seen))
            })
            .build();
        while !seen.lock().unwrap().done {
            sleep(Duration::from_millis(100)).await;
        }
        // Everything still on its way lands.
        sleep(Duration::from_secs(4)).await;
        let mut s = seen.lock().unwrap();
        let left = std::mem::take(&mut s.left);
        for l in left {
            let now = keys_of(&store, &l.instance);
            if now != l.keys {
                let landed: Vec<_> = now.symmetric_difference(&l.keys).collect();
                s.breaks(format!(
                    "requests of {} landed after its successor wrote its lease: {landed:?}",
                    l.instance
                ));
            }
        }
    });
    let s = out.lock().unwrap();
    Outcome {
        broken: s.broken.clone(),
        removed: s.removed,
        at_once: s.at_once,
        waited: s.waited,
        cut: s.cut,
    }
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

#[test]
fn nothing_of_a_stopped_process_lands_after_its_successor_began() {
    let (mut at_once, mut waited, mut cut, mut removed) = (0, 0, 0, 0);
    for seed in 0..seeds() {
        let o = simulate(seed, Variant::Correct);
        if let Some(broken) = o.broken {
            panic!("seed {seed}: {broken}");
        }
        at_once += o.at_once;
        waited += o.waited;
        cut += o.cut;
        removed += o.removed;
    }
    eprintln!(
        "{} seeds: {at_once} starts at once after a complete stop, {waited} after another \
         one, {cut} requests cut, {removed} leases removed during a start",
        seeds()
    );
    assert!(at_once >= seeds() * 2, "{at_once} starts at once");
    assert!(removed >= seeds() / 4, "{removed} leases removed");
    assert!(
        waited >= seeds(),
        "{waited} starts after a stop without a word"
    );
}

#[test]
fn each_broken_variant_is_caught() {
    for variant in [
        Variant::IgnoresUnderWay,
        Variant::ForgetsUnknown,
        Variant::AlwaysSaysSo,
        Variant::WhateverTheDate,
    ] {
        let caught = (0..seeds().max(200)).find(|seed| simulate(*seed, variant).broken.is_some());
        eprintln!("{variant:?}: caught at seed {caught:?}");
        assert!(caught.is_some(), "{variant:?} was never caught");
    }
}
