//! A node started again right after its stop (ADR 0020, amendment of 2026-12-24), under
//! madsim: one node id, stopped and started over and over, sometimes as two processes at
//! once, sometimes on a machine with another clock, and sometimes while the lease it
//! follows is being removed, and one bucket that applies one
//! request in ten late and answers another in ten only after its client gave up. The first
//! read of a start may hang, before the bucket looks or after, and the next one comes only
//! once the process has compiled its components: while another process of the id, on a
//! directory of its own, runs, renews its lease and stops, with the word or without.
//!
//! Each process has writers that send PUTs and DELETEs in the background, each request
//! under a key of its own that names the process, from its start until it is gone: also
//! while it stops, and after. Every other one is sent under the lease of the process, as
//! what writes an actor's history is (`NodeValidity::while_valid`), which is paused now and
//! then: nothing of it arrives that was sent after that lease ended. A client sends a request
//! that got no answer again, by itself, and says only how the last attempt ended. At the stop some requests are under way, and
//! some of those are cut. The stop closes the server's own gate ([`Unfinished`]), which
//! refuses the writers from then on, asks it whether anything sent may still land, and says
//! so in its `released` lease; one with too little time does not. The process then takes a
//! while to be gone, with its data directory, which it holds locked. The start check runs
//! the server's rule too ([`follows_at_once_from_ms`]).
//!
//! Checked: once a process wrote its first lease over that of a complete stop, nothing
//! that an earlier process sent lands any more; a lease that does not say so is replaced only
//! once it lapsed, also one that ended, or was renewed, after the first read; the bodies of successive processes are
//! dated in the order they were written; two processes never have a valid lease at once,
//! nor one data directory; and a process does start at once after a complete stop, and only
//! then. Each fault planted in the stop or the start must be caught ([`Variant`]).
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::finishing::Unfinished;
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig};
use wasmkeep_cluster::node_lease::{
    NodeLeaseObject, NodeState, encode_forgotten, is_stopped_complete,
};
use wasmkeep_sim::driver::{Env, SkewedClock, stall_by};
use wasmkeep_sim::node::{
    Breaks, LeaseNode, NodeBuckets, NodeSetup, Opening, PAYLOAD, UNRESOLVED_WAIT_MS,
};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node_with, take_sent_too_late};
#[path = "support/uploads.rs"]
mod uploads;
use uploads::terms;

const NODES: &str = "nodes/";
const EPOCH_MS: u64 = 1_000_000;
/// The bucket client's timeout (`EpBucket::connect`).
const ATTEMPT_MS: u64 = 300;
/// ttl plus grace: how long the lease of a process that did not say it was done is waited
/// for.
const LAPSE_MS: u64 = 1_500;

/// ttl 1 s, grace 500 ms, safety 200 ms, skew 300 ms.
fn config() -> LeaseConfig {
    LeaseConfig::new(1_000, 500, 200, 300).unwrap()
}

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
    /// The stop asks whether all is done, and closes the gate only then.
    AsksThenCloses,
    /// One of the writers does not go through the gate.
    Uncounted,
    /// The attempts that the client's own retries hide are not looked at.
    TrustsTheClient,
    /// A lease carries on the word of the one it replaced; the start looks at the
    /// instance, so nothing comes of it.
    CarriesTheWordOn,
    /// The same, and the start takes a word whichever instance it names.
    WordOfAnyInstance,
    /// The start does not wait for the lock on the data directory.
    WithoutTheLock,
    /// The start counts its wait from when it asked for the lease.
    FromTheQuestion,
    /// An end that came after the first read only shortens the wait that began before it.
    OnlyShortens,
    /// What is sent under the lease looks at it only before its first attempt.
    LooksOnce,
}

/// What a process of the past left in the bucket when its successor wrote its lease.
struct Left {
    instance: String,
    keys: BTreeSet<(String, u64)>,
}

#[derive(Default)]
struct Seen {
    left: Vec<Left>,
    /// The processes whose lease is valid now.
    valid: BTreeSet<String>,
    broken: Option<String>,
    at_once: u64,
    waited: u64,
    /// Starts over a stop that came after their first read, with the word and without.
    said_later: u64,
    ended_later: u64,
    cut: u64,
    /// Writes the gate refused, of a process that was stopping.
    refused: u64,
    /// The process that has the data directory.
    disk: Option<String>,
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

/// What shows which requests of `instance` landed: the objects it put, each at its
/// version (a copy that lands once more writes another), and those it deleted (seeded
/// before it ran) by their absence.
fn landed_of(store: &Store, instance: &str) -> BTreeSet<(String, u64)> {
    let store = store.lock().unwrap();
    let mark = format!("/{instance}/");
    store
        .iter()
        .filter(|(key, _)| key.contains(&mark))
        .map(|(key, (_, version))| (key.clone(), *version))
        .collect()
}

/// A write under way: ended when dropped, without an answer if nothing said otherwise.
struct Writing {
    of: Rc<RefCell<Unfinished>>,
    env: SimEnv,
    known: bool,
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.of.borrow_mut().end(self.known, self.env.now());
    }
}

/// One process of the node, from its start to its stop.
#[allow(clippy::too_many_arguments)]
async fn one_life(
    env: SimEnv,
    skew_ms: i64,
    seed: u64,
    variant: Variant,
    opening: Opening,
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
        word_of_any_instance: variant == Variant::WordOfAnyInstance,
        wait_from_the_question: variant == Variant::FromTheQuestion,
        end_only_shortens: variant == Variant::OnlyShortens,
        guard_looks_once: variant == Variant::LooksOnce,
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
    for n in 0..300 {
        let key = format!("d/{instance}/{n}");
        store.lock().unwrap().insert(key, (Vec::new(), 1));
    }
    // The lock on the data directory, before anything else. The other process of a pair
    // started at once is one with a directory of its own.
    let alone = seed & (1 << 20) == 0;
    while alone && variant != Variant::WithoutTheLock && seen.lock().unwrap().disk.is_some() {
        sleep(Duration::from_millis(20)).await;
    }
    if alone {
        let mut s = seen.lock().unwrap();
        if let Some(other) = s.disk.replace(instance.clone()) {
            s.breaks(format!("{instance} shares the data directory with {other}"));
        }
    }
    let gone = |seen: &Mutex<Seen>| {
        let mut s = seen.lock().unwrap();
        if s.disk.as_ref() == Some(&instance) {
            s.disk = None;
        }
    };
    let began = env.now();
    let payload = PAYLOAD.to_vec();
    let Some((node, task)) =
        LeaseNode::try_start_after(opening, setup, &instance, clock, buckets, payload, &env).await
    else {
        gone(&seen);
        return;
    };
    // The first lease of this process, the body it replaced, and when each of them landed.
    let writes = bucket::writes_watched();
    let is_mine = |body: &[u8]| {
        NodeLeaseObject::decode(body).is_some_and(|o| o.instance.as_deref() == Some(&instance))
    };
    let first = writes.iter().position(|w| is_mine(&w.now)).unwrap();
    let before = writes[first].was.clone();
    let landed = env.at(writes[first].at);
    let before_at = writes[..first].last().map_or(0, |w| env.at(w.at));
    if let Some(prev) = before.as_deref().and_then(NodeLeaseObject::decode) {
        let mut s = seen.lock().unwrap();
        let since = landed - before_at;
        // The first write landed a moment ago at most: what the processes before had
        // landed by then. One that stopped without a word is waited for as ever, which
        // is not judged here.
        if prev.state == NodeState::Released {
            let quick = since < cfg.ttl_ms();
            let said = before.as_deref().is_some_and(is_stopped_complete);
            // It ended after this process had its first answer.
            if before_at > began + opening.question_ms + opening.answer_ms + ATTEMPT_MS {
                if said {
                    s.said_later += 1;
                } else {
                    s.ended_later += 1;
                }
            }
            // By whatever it went on at once: what the one before it sent is over.
            if said || (quick && variant == Variant::WordOfAnyInstance) {
                s.at_once += u64::from(quick);
                let gone = prev.instance.clone().unwrap();
                let keys = landed_of(&store, &gone);
                s.left.push(Left {
                    instance: gone,
                    keys,
                });
            } else {
                s.waited += 1;
                // Its date is up to a renewal old; or it is ahead, and then the wait is
                // that of a live lease.
                if since < LAPSE_MS
                    && landed.saturating_add_signed(skew_ms) < prev.written_at_ms + LAPSE_MS
                {
                    s.breaks(format!(
                        "{instance} waited {since} ms over a stop without a word"
                    ));
                }
            }
        } else if since < LAPSE_MS {
            s.breaks(format!(
                "{instance} wrote over a live lease, {since} ms after it was written"
            ));
        }
        // The last date of the one before it, whose body this one replaced.
        let (first, last) = (
            NodeLeaseObject::decode(&writes[first].now)
                .unwrap()
                .written_at_ms,
            prev.written_at_ms,
        );
        if first <= last {
            s.breaks(format!(
                "{instance}'s lease is dated {first}, the one before it {last}"
            ));
        }
    }
    drop(writes);
    let node = Rc::new(node);
    madsim::task::spawn_local(task.run(env));
    // Its writers, until it is gone; their requests each on a task of its own.
    let writes: Rc<RefCell<Unfinished>> = Rc::default();
    let sent: Rc<RefCell<Vec<madsim::task::JoinHandle<()>>>> = Rc::default();
    // Half of the processes write little before the stop, so that every request may well
    // be answered; all of them try again at the stop.
    let most = if rng.chance(50) { rng.below(3) } else { 200 };
    let stop_at = env.now() + 300 + rng.below(2_500);
    let mut writers = Vec::new();
    for writer in 0..3u64 {
        writers.push(madsim::task::spawn_local(write_on(
            env,
            Rng::new(seed ^ (writer << 48) ^ 0x3A11),
            variant,
            Rc::clone(&node),
            instance.clone(),
            writer,
            (most, stop_at),
            Rc::clone(&writes),
            Rc::clone(&sent),
            Arc::clone(&seen),
        )));
    }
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
        sleep(Duration::from_millis(20)).await;
    }
    seen.lock().unwrap().valid.remove(&instance);
    if node.lost() {
        for writer in writers {
            writer.abort();
        }
        gone(&seen);
        return;
    }
    // Some of what is under way is cut, as a step past its stop's limit is.
    if rng.chance(30) {
        for task in sent.borrow().iter() {
            if !task.is_finished() && rng.chance(50) {
                task.abort();
                seen.lock().unwrap().cut += 1;
            }
        }
    }
    let until = env.now() + rng.below(600);
    let mut asked = None;
    if variant == Variant::AsksThenCloses {
        // As if it were closed, until it says so; and only then closed.
        while env.now() < until && asked != Some(true) {
            let mut as_closed = writes.borrow().clone();
            as_closed.close();
            asked = as_closed.finished(env.now(), UNRESOLVED_WAIT_MS);
            sleep(Duration::from_millis(10)).await;
        }
    }
    writes.borrow_mut().close();
    let finished = loop {
        let said = writes.borrow().finished(env.now(), UNRESOLVED_WAIT_MS);
        match said {
            Some(said) => break said,
            None if env.now() >= until => break false,
            None => sleep(Duration::from_millis(10)).await,
        }
    };
    let says = match variant {
        Variant::Correct
        | Variant::WhateverTheDate
        | Variant::Uncounted
        | Variant::TrustsTheClient
        | Variant::CarriesTheWordOn
        | Variant::WordOfAnyInstance
        | Variant::WithoutTheLock
        | Variant::FromTheQuestion
        | Variant::LooksOnce
        | Variant::OnlyShortens => finished,
        Variant::AsksThenCloses => asked == Some(true),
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
    let carried = before
        .as_deref()
        .filter(|_| {
            matches!(
                variant,
                Variant::CarriesTheWordOn | Variant::WordOfAnyInstance
            )
        })
        .filter(|body| is_stopped_complete(body))
        .and_then(NodeLeaseObject::decode)
        .and_then(|o| o.instance);
    let word = says.then(|| instance.clone()).or(carried);
    node.stop(&env, word.as_deref()).await;
    // The process is gone a moment later, and with it what still ran.
    let seen_later = Arc::clone(&seen);
    let last = Duration::from_millis(rng.below(400));
    madsim::task::spawn_local(async move {
        sleep(last).await;
        for writer in writers {
            writer.abort();
        }
        let mut s = seen_later.lock().unwrap();
        if s.disk.as_ref() == Some(&instance) {
            s.disk = None;
        }
    });
}

/// One writer of a process: a request now and then through the gate, until its task ends
/// with the process.
#[allow(clippy::too_many_arguments)]
async fn write_on(
    env: SimEnv,
    mut rng: Rng,
    variant: Variant,
    node: Rc<LeaseNode<EpBucket, impl Clock + Copy + Send + Sync + 'static>>,
    instance: String,
    writer: u64,
    (most, stop_at): (u64, u64),
    writes: Rc<RefCell<Unfinished>>,
    sent: Rc<RefCell<Vec<madsim::task::JoinHandle<()>>>>,
    seen: Arc<Mutex<Seen>>,
) {
    let client = Rc::new(EpBucket::connect().await);
    for n in (writer..).step_by(3) {
        sleep(Duration::from_millis(50 + rng.below(150))).await;
        if n / 3 >= most && env.now() + 100 < stop_at {
            continue;
        }
        let counted = variant != Variant::Uncounted || writer > 0;
        if counted && !writes.borrow_mut().begin() {
            seen.lock().unwrap().refused += 1;
            continue;
        }
        let writing = counted.then(|| Writing {
            of: Rc::clone(&writes),
            env,
            known: false,
        });
        let (client, id, put) = (Rc::clone(&client), instance.clone(), rng.chance(50));
        let (validity, epoch) = (Arc::clone(node.validity()), node.validity().epoch());
        let under = rng.chance(50).then(|| terms(&validity, epoch));
        sent.borrow_mut()
            .push(madsim::task::spawn_local(async move {
                let guarded = under.is_some();
                let request = async move {
                    // The whole of it, not its one field used here: dropped with this task.
                    let mut writing = writing;
                    // The client's own retries: up to three attempts, and the last one's answer.
                    for _ in 0..3 {
                        let done = if put {
                            let key = format!("w/{id}/{n}");
                            client.put_under(under.as_ref(), &key, Vec::new()).await
                        } else {
                            let key = format!("d/{id}/{n}");
                            client.delete_under(under.as_ref(), &key).await
                        };
                        let answered = !matches!(done, Err(BucketError::Unavailable(_)));
                        if let Some(writing) = &mut writing {
                            writing.known = answered;
                            if !answered && variant != Variant::TrustsTheClient {
                                writing.of.borrow_mut().unanswered(env.now());
                            }
                        }
                        if answered {
                            break;
                        }
                    }
                };
                if guarded {
                    validity.while_valid(epoch, request).await;
                } else {
                    request.await;
                }
            }));
    }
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
                // Sent again only once the first can no longer land, as the mark's age has
                // it: two on their way at once are a limit ADR 0020 names (amendment of
                // 2026-11-27), whatever the lease that was removed said.
                if bucket.delete("nodes/n1").await.is_err() {
                    sleep(Duration::from_millis(UNRESOLVED_WAIT_MS)).await;
                }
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
        let both = rng.chance(35);
        // The other of two begins at once, or while the first runs and later stops.
        let later = if rng.chance(70) { rng.below(2_500) } else { 0 };
        let mut openings = [(); 2].map(|()| Opening::default());
        for (opening, slow) in openings.iter_mut().zip([20, 70]) {
            if rng.chance(slow) {
                opening.question_ms = rng.below(2) * rng.below(2_500);
                opening.answer_ms = rng.below(2) * rng.below(1_000);
                opening.compile_ms = rng.below(2) * rng.below(4_000);
            }
        }
        let ends: Vec<_> = (0..=u64::from(both))
            .map(|salt| {
                let life = one_life(
                    env,
                    skew_ms,
                    seed ^ (life << 32) ^ (salt << 20),
                    variant,
                    openings[usize::from(salt > 0)],
                    Arc::clone(&store),
                    Arc::clone(&seen),
                );
                madsim::task::spawn_local(async move {
                    sleep(Duration::from_millis(salt * later)).await;
                    life.await;
                })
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
    refused: u64,
    removed: u64,
    at_once: u64,
    waited: u64,
    said_later: u64,
    ended_later: u64,
    cut: u64,
}

fn simulate(seed: u64, variant: Variant) -> Outcome {
    bucket::clear_delays();
    bucket::watch_key("nodes/n1");
    take_sent_too_late();
    let mut pauses = Rng::new(seed ^ 0x57A1_1ED0);
    let _stalls = stall_by(move |_| {
        if pauses.chance(10) {
            pauses.below(1_200)
        } else {
            0
        }
    });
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
            let now = landed_of(&store, &l.instance);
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
    let too_late = take_sent_too_late().into_iter().next();
    Outcome {
        broken: s.broken.clone().or(too_late),
        refused: s.refused,
        removed: s.removed,
        at_once: s.at_once,
        waited: s.waited,
        said_later: s.said_later,
        ended_later: s.ended_later,
        cut: s.cut,
    }
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

#[test]
fn nothing_of_a_stopped_process_lands_after_its_successor_began() {
    let (mut at_once, mut waited, mut cut, mut removed, mut refused) = (0, 0, 0, 0, 0);
    let (mut said_later, mut ended_later) = (0, 0);
    for seed in 0..seeds() {
        let o = simulate(seed, Variant::Correct);
        if let Some(broken) = o.broken {
            panic!("seed {seed}: {broken}");
        }
        at_once += o.at_once;
        waited += o.waited;
        said_later += o.said_later;
        ended_later += o.ended_later;
        cut += o.cut;
        removed += o.removed;
        refused += o.refused;
    }
    eprintln!(
        "{} seeds: {at_once} starts at once after a complete stop, {waited} after another \
         one ({said_later} and {ended_later} of them over a stop that came after their \
         first read), {cut} requests cut, {removed} leases removed during a start, \
         {refused} writes refused at a stop",
        seeds()
    );
    assert!(at_once >= seeds(), "{at_once} starts at once");
    assert!(said_later >= seeds() / 20, "{said_later} over a later word");
    assert!(
        ended_later >= seeds() / 20,
        "{ended_later} over a later stop"
    );
    assert!(removed >= seeds() / 4, "{removed} leases removed");
    assert!(refused >= seeds() * 5, "{refused} writes refused at a stop");
    assert!(
        waited >= seeds(),
        "{waited} starts after a stop without a word"
    );
}

/// The instance in the word: one that a lease carries on says nothing of its own.
#[test]
fn a_word_carried_on_starts_nobody_at_once() {
    for seed in 0..seeds() {
        if let Some(broken) = simulate(seed, Variant::CarriesTheWordOn).broken {
            panic!("seed {seed}: {broken}");
        }
    }
}

#[test]
fn each_broken_variant_is_caught() {
    for variant in [
        Variant::IgnoresUnderWay,
        Variant::ForgetsUnknown,
        Variant::AlwaysSaysSo,
        Variant::WhateverTheDate,
        Variant::AsksThenCloses,
        Variant::Uncounted,
        Variant::TrustsTheClient,
        Variant::WordOfAnyInstance,
        Variant::WithoutTheLock,
        Variant::FromTheQuestion,
        Variant::OnlyShortens,
        Variant::LooksOnce,
    ] {
        let caught =
            (0..seeds().max(200)).find_map(|seed| Some((seed, simulate(seed, variant).broken?)));
        eprintln!("{variant:?}: caught at seed {caught:?}");
        assert!(caught.is_some(), "{variant:?} was never caught");
    }
}
