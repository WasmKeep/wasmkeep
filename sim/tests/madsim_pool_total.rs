//! A pool limit for a whole cluster (ADR 0055) under simulation: nodes that
//! raise, lower, join, stop cleanly, are killed (they stop without closing
//! their connections), lose the bucket until their lease lapses, and are
//! fenced by a peer or by hand, over a bucket with the node lease's timings
//! (a write every 3 s, valid 8 s after it was sent, a silent node fenced
//! 15 s or more after its last write), clocks up to 1 s apart, lost replies
//! and late views (a node learns of a newcomer by a hello, or at its next
//! listing every ten periods).
//!
//! The decisions are the production ones (`wasmkeep_cluster::pool_total`:
//! the split, which leases count, the check of a raise, the claim words);
//! the node around them follows the record's rule: the claim its lease
//! shows is never below what it holds, it lowers at once and writes the
//! lower claim once it holds no more, and it raises by writing the higher
//! claim, waiting for the acknowledgement, listing every lease, and opening
//! only once the check confirmed it.
//!
//! The property is the record's section 7, first sentence, checked at every
//! open: the connections that processes holding a valid lease (by their own
//! clock) keep open never exceed the total. A killed process's connections
//! count until its own lease would have run out.
//!
//! Each of the record's mutations is seen failing: the check made on the
//! node's view instead of a listing; the listing read before the raised
//! claim is written; the node opening before the listing confirmed the
//! raise; a fenced lease's claim dropped at the fence instead of when its
//! node's actors are free. A silent claim dropped at the view instead of
//! at the fence keeps the bound (the view outlasts the lease's validity).
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --test madsim_pool_total --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
use wasmkeep_cluster::pool_total::{self, Listed, Verdict};
use wasmkeep_sim::rng::Rng;

const TOTAL: u32 = 12;
const BINDING: &str = "main";
/// The heartbeat period.
const PERIOD_MS: u64 = 3_000;
/// A lease is valid this long after its write was sent: ttl less margin.
const VALID_MS: u64 = 8_000;
/// A view's live nodes: written at most ttl plus skew ago.
const HORIZON_MS: u64 = 11_000;
/// A peer fences a silent node this long after its last write, at least.
const FENCE_AFTER_MS: u64 = 15_000;
/// Each clock within this of true time: any two within 1 s.
const SKEW_MS: u64 = 500;
const RUN_MS: u64 = 180_000;
const MAX_PROCS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutation {
    None,
    /// The raise is checked against the node's view, not a listing.
    View,
    /// The listing is read before the raised claim is written.
    ReadFirst,
    /// The node opens up to its raised claim before the listing confirms it.
    OpenFirst,
    /// A fenced lease's claim stops counting at the fence.
    FencedDropped,
    /// A live claim stops counting once its lease leaves the view (older
    /// than ttl and skew), instead of at its fence.
    SilentDropped,
    /// A raise is confirmed on its write's acknowledgement alone, though
    /// that acknowledgement may be of an earlier write of the process (one
    /// whose reply was lost, adopted when this one found it), which shows
    /// an older claim.
    TrustAck,
    /// The claim written is the bound alone, below what is held while a
    /// lowering's calls end (against section 2's rule).
    ClaimBelowHeld,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Stats {
    confirmed: u64,
    refused: u64,
    joins: u64,
    kills: u64,
    stops: u64,
    lapses: u64,
    fences: u64,
    most_held: u32,
}

#[derive(Debug)]
struct Proc {
    id: String,
    instance: String,
    /// Its clock's offset from true time, in ms, within ±[`SKEW_MS`].
    skew: i64,
    running: bool,
    stopping: bool,
    /// Connections open at the database: idle, in use, closing.
    held: u32,
    /// Of `held`, the ones whose close is under way.
    closing: u32,
    /// Bumped when the process drops every connection at once (a lapse):
    /// closes scheduled before it are void.
    epoch: u64,
    /// Its confirmed claim: it opens no connection past it.
    bound: u32,
    /// Its lease is valid until this, on its own clock.
    valid_until: Option<u64>,
    /// The bucket is out of its reach until this (true time).
    offline_until: u64,
    known: BTreeSet<String>,
    view: BTreeMap<String, Vec<u8>>,
}

struct World {
    rng: Rng,
    start: Instant,
    bucket: BTreeMap<String, Vec<u8>>,
    procs: Vec<Proc>,
    mutation: Mutation,
    stats: Stats,
    violation: Option<String>,
}

type Shared = Arc<Mutex<World>>;

fn config() -> LeaseConfig {
    LeaseConfig::default_safe()
}

impl World {
    fn now(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap()
    }

    fn clock(&self, i: usize) -> u64 {
        u64::try_from((i64::try_from(self.now()).unwrap() + self.procs[i].skew).max(0)).unwrap()
    }

    /// Whether process `i` holds a valid lease, by its own clock: what the
    /// property counts, a killed process's included.
    fn valid(&self, i: usize) -> bool {
        self.procs[i].valid_until.is_some_and(|v| self.clock(i) < v)
    }

    /// Section 7's first sentence.
    fn check(&mut self) {
        let sum: u32 = (0..self.procs.len())
            .filter(|&i| self.valid(i))
            .map(|i| self.procs[i].held)
            .sum();
        self.stats.most_held = self.stats.most_held.max(sum);
        if sum > TOTAL && self.violation.is_none() {
            let who: Vec<String> = self
                .procs
                .iter()
                .enumerate()
                .filter(|(i, _)| self.valid(*i))
                .map(|(_, p)| format!("{}={}/{}", p.id, p.held, p.bound))
                .collect();
            self.violation = Some(format!(
                "at {} ms valid leases hold {sum} > {TOTAL}: {}",
                self.now(),
                who.join(" ")
            ));
        }
    }
}

fn body(state: NodeState, instance: &str, written_at_ms: u64, id: &str, claim: u32) -> Vec<u8> {
    NodeLeaseObject {
        state,
        instance: Some(instance.to_owned()),
        written_at_ms,
    }
    .encode_with(format!("{id}\n{}\n", pool_total::claim_word(BINDING, claim)).as_bytes())
}

/// A lease as read: the object, and its claim for the binding.
fn decode(body: &[u8]) -> (NodeLeaseObject, Option<u32>) {
    let lease = NodeLeaseObject::decode(body).unwrap();
    let tail = std::str::from_utf8(wasmkeep_cluster::node_lease::tail(body)).unwrap();
    let words = tail.lines().nth(1).unwrap_or("");
    let claim = pool_total::claims(words.split_whitespace())
        .get(BINDING)
        .copied();
    (lease, claim)
}

async fn latency(w: &Shared) {
    let ms = w.lock().unwrap().rng.below(200) + 5;
    sleep(Duration::from_millis(ms)).await;
}

#[derive(Debug, PartialEq, Eq)]
enum Wrote {
    Acknowledged,
    /// No answer: it may have landed.
    NoAnswer,
    /// The lease is not this process's any more (fenced, or taken).
    Refused,
}

/// A conditional write of process `i`'s lease: `live` with `claim`, or
/// `released`. Valid from its send time once acknowledged.
async fn write_lease(w: &Shared, i: usize, state: NodeState, claim: u32) -> Wrote {
    let (send, offline) = {
        let w = w.lock().unwrap();
        (w.clock(i), w.procs[i].offline_until > w.now())
    };
    if offline {
        sleep(Duration::from_millis(1_000)).await;
        return Wrote::NoAnswer;
    }
    latency(w).await;
    let (landed, lost, adopted) = {
        let mut w = w.lock().unwrap();
        let (id, instance) = (w.procs[i].id.clone(), w.procs[i].instance.clone());
        let ours = match w.bucket.get(&id) {
            None => true,
            Some(b) => {
                let (lease, _) = decode(b);
                lease.instance.as_deref() == Some(instance.as_str())
                    && lease.state == NodeState::Live
            }
        };
        // The lease task adopts an earlier write of this process, whose
        // reply was lost, when this one finds it: acknowledged, and the
        // object shows that earlier write's claim (ADR 0020's re-read).
        let adopted =
            ours && state == NodeState::Live && w.bucket.contains_key(&id) && w.rng.chance(4);
        if ours && !adopted {
            let written_at = match state {
                NodeState::Live => send,
                _ => w
                    .bucket
                    .get(&id)
                    .map_or(send, |b| decode(b).0.written_at_ms),
            };
            let new = body(state, &instance, written_at, &id, claim);
            w.bucket.insert(id, new);
        }
        let lost = w.rng.chance(3);
        (ours, lost, adopted)
    };
    if adopted {
        latency(w).await;
        return Wrote::Acknowledged;
    }
    if lost {
        return Wrote::NoAnswer;
    }
    latency(w).await;
    if !landed {
        return Wrote::Refused;
    }
    if state == NodeState::Live {
        let mut w = w.lock().unwrap();
        let p = &mut w.procs[i];
        p.valid_until = Some(p.valid_until.unwrap_or(0).max(send + VALID_MS));
    }
    Wrote::Acknowledged
}

/// Whether the bucket is out of process `i`'s reach.
fn offline(w: &Shared, i: usize) -> bool {
    let w = w.lock().unwrap();
    w.procs[i].offline_until > w.now()
}

/// Every lease under `nodes/` (`None`: no answer).
async fn list(w: &Shared, i: usize) -> Option<BTreeMap<String, Vec<u8>>> {
    if offline(w, i) {
        sleep(Duration::from_millis(1_000)).await;
        return None;
    }
    latency(w).await;
    let listing = w.lock().unwrap().bucket.clone();
    latency(w).await;
    Some(listing)
}

/// The leases of the nodes `i` knows, one read each.
async fn read_known(w: &Shared, i: usize) -> Option<BTreeMap<String, Vec<u8>>> {
    if offline(w, i) {
        sleep(Duration::from_millis(1_000)).await;
        return None;
    }
    latency(w).await;
    let read = {
        let w = w.lock().unwrap();
        w.procs[i]
            .known
            .iter()
            .filter_map(|id| w.bucket.get(id).map(|b| (id.clone(), b.clone())))
            .collect()
    };
    latency(w).await;
    Some(read)
}

/// Whether `lease`'s claim counts, by the rule or by the mutation.
fn counts(w: &World, i: usize, lease: &NodeLeaseObject) -> bool {
    if w.mutation == Mutation::FencedDropped && lease.state == NodeState::Fenced {
        return false;
    }
    if w.mutation == Mutation::SilentDropped
        && lease.state == NodeState::Live
        && w.clock(i).saturating_sub(lease.written_at_ms) > HORIZON_MS
    {
        return false;
    }
    pool_total::counts(lease, w.clock(i), &config())
}

/// The process's part, from the live nodes of its view and itself.
fn part(w: &World, i: usize) -> (u32, usize) {
    let me = w.procs[i].id.clone();
    let now = w.clock(i);
    let mut live: BTreeSet<String> = w.procs[i]
        .view
        .iter()
        .filter(|(_, b)| {
            let (lease, _) = decode(b);
            lease.state == NodeState::Live && now.saturating_sub(lease.written_at_ms) <= HORIZON_MS
        })
        .map(|(id, _)| id.clone())
        .collect();
    live.insert(me.clone());
    let rank = live.iter().position(|id| *id == me).unwrap_or(0);
    (
        pool_total::part_of(live.iter().map(String::as_str), &me, TOTAL, 1),
        rank,
    )
}

/// A process whose lease write was refused: it stops, closing everything.
fn ended(w: &mut World, i: usize) {
    let p = &mut w.procs[i];
    p.running = false;
    p.held = 0;
    p.closing = 0;
    p.epoch += 1;
}

/// A raise from `old` to `asked`: write, acknowledgement, listing, check.
async fn raise(w: &Shared, i: usize, old: u32, asked: u32, rank: usize) -> Option<u32> {
    let mutation = w.lock().unwrap().mutation;
    if mutation == Mutation::OpenFirst {
        w.lock().unwrap().procs[i].bound = asked;
    }
    let undo = |w: &Shared| {
        if mutation == Mutation::OpenFirst {
            w.lock().unwrap().procs[i].bound = old;
        }
    };
    let listing = if mutation == Mutation::ReadFirst {
        let listing = list(w, i).await;
        match write_lease(w, i, NodeState::Live, asked).await {
            Wrote::Acknowledged => {}
            Wrote::NoAnswer => {
                undo(w);
                return None;
            }
            Wrote::Refused => {
                ended(&mut w.lock().unwrap(), i);
                return None;
            }
        }
        listing
    } else {
        match write_lease(w, i, NodeState::Live, asked).await {
            Wrote::Acknowledged => {}
            Wrote::NoAnswer => {
                undo(w);
                return None;
            }
            Wrote::Refused => {
                ended(&mut w.lock().unwrap(), i);
                return None;
            }
        }
        if mutation == Mutation::View {
            let w = w.lock().unwrap();
            let p = &w.procs[i];
            let mut view = p.view.clone();
            view.insert(
                p.id.clone(),
                body(NodeState::Live, &p.instance, w.clock(i), &p.id, asked),
            );
            Some(view)
        } else {
            list(w, i).await
        }
    };
    let Some(listing) = listing else {
        undo(w);
        return None;
    };
    let mut w = w.lock().unwrap();
    let decoded: Vec<(String, NodeLeaseObject, Option<u32>)> = listing
        .iter()
        .map(|(id, b)| {
            let (lease, claim) = decode(b);
            (id.clone(), lease, claim)
        })
        .collect();
    let listed: Vec<Listed<'_>> = decoded
        .iter()
        .map(|(id, lease, claim)| Listed {
            node: id,
            counts: counts(&w, i, lease),
            claim: *claim,
        })
        .collect();
    // This process's own lease must show the raised claim: the write
    // acknowledged may have been an earlier one, adopted. (The mutations
    // that skip a step of the raise skip this one too: it would refuse
    // them for another reason.)
    let shown = matches!(
        w.mutation,
        Mutation::TrustAck | Mutation::View | Mutation::ReadFirst
    ) || decoded.iter().any(|(id, lease, claim)| {
        *id == w.procs[i].id
            && lease.instance.as_deref() == Some(w.procs[i].instance.as_str())
            && lease.state == NodeState::Live
            && claim.is_some_and(|c| c >= asked)
    });
    let verdict = if shown {
        pool_total::check(listed, TOTAL)
    } else {
        Verdict::Refused { sum: 0 }
    };
    // What the listing showed becomes the view.
    w.procs[i].known = listing.keys().cloned().collect();
    w.procs[i].view = listing;
    match verdict {
        Verdict::Confirmed { .. } if w.valid(i) && w.procs[i].running => {
            w.procs[i].bound = asked;
            w.stats.confirmed += 1;
            None
        }
        _ => {
            if mutation == Mutation::OpenFirst {
                w.procs[i].bound = old;
            }
            w.stats.refused += 1;
            Some(pool_total::retry_periods(rank))
        }
    }
}

/// The lease writer of process `i`: one write a period, views, fences,
/// lowering and raising.
async fn heartbeat(w: Shared, i: usize) {
    // Started from a claim of 0.
    loop {
        if !w.lock().unwrap().procs[i].running {
            return;
        }
        match write_lease(&w, i, NodeState::Live, 0).await {
            Wrote::Acknowledged => break,
            Wrote::NoAnswer => sleep(Duration::from_millis(PERIOD_MS)).await,
            Wrote::Refused => {
                ended(&mut w.lock().unwrap(), i);
                return;
            }
        }
    }
    if let Some(listing) = list(&w, i).await {
        let mut w = w.lock().unwrap();
        w.procs[i].known = listing.keys().cloned().collect();
        w.procs[i].view = listing;
    }
    let (mut period, mut above, mut backoff) = (0u32, 0u32, 0u32);
    loop {
        {
            let w = w.lock().unwrap();
            if !w.procs[i].running {
                return;
            }
        }
        period += 1;
        // A clean stop: close everything, then write `released`.
        if w.lock().unwrap().procs[i].stopping {
            w.lock().unwrap().procs[i].bound = 0;
            while w.lock().unwrap().procs[i].held > 0 {
                sleep(Duration::from_millis(100)).await;
                if !w.lock().unwrap().procs[i].running {
                    return;
                }
            }
            match write_lease(&w, i, NodeState::Released, 0).await {
                Wrote::Acknowledged | Wrote::Refused => {
                    ended(&mut w.lock().unwrap(), i);
                    return;
                }
                Wrote::NoAnswer => {
                    sleep(Duration::from_millis(PERIOD_MS)).await;
                    continue;
                }
            }
        }
        // The view: the known nodes' leases every period, a listing every
        // ten.
        let read = if period % wasmkeep_cluster::membership::FULL_LISTING_EVERY == 0 {
            list(&w, i).await.map(|l| (l, true))
        } else {
            read_known(&w, i).await.map(|l| (l, false))
        };
        if let Some((read, full)) = read {
            let mut w = w.lock().unwrap();
            let p = &mut w.procs[i];
            if full {
                p.known = read.keys().cloned().collect();
                p.view = read;
            } else {
                for (id, b) in read {
                    p.view.insert(id, b);
                }
            }
        }
        // Silent peers fenced, conditionally on what was read.
        let to_fence: Vec<(String, Vec<u8>)> = {
            let mut w = w.lock().unwrap();
            let now = w.clock(i);
            let me = w.procs[i].id.clone();
            let view = w.procs[i].view.clone();
            view.into_iter()
                .filter(|(id, b)| {
                    let (lease, _) = decode(b);
                    *id != me
                        && lease.state == NodeState::Live
                        && now > lease.written_at_ms + FENCE_AFTER_MS + w.rng.below(6_000)
                })
                .collect()
        };
        for (id, read) in to_fence {
            latency(&w).await;
            let mut w = w.lock().unwrap();
            if w.bucket.get(&id) == Some(&read) {
                let (lease, claim) = decode(&read);
                let fenced = body(
                    NodeState::Fenced,
                    lease.instance.as_deref().unwrap(),
                    lease.written_at_ms,
                    &id,
                    claim.unwrap_or(0),
                );
                w.bucket.insert(id, fenced);
            }
        }
        // Lower at once; raise when the part has stayed above long enough
        // (at once from 0), never while backing off after a refusal.
        let (asked, old, rank, may_ask) = {
            let mut w = w.lock().unwrap();
            let (part, rank) = part(&w, i);
            let valid = w.valid(i);
            let p = &mut w.procs[i];
            if part < p.bound {
                p.bound = part;
            }
            if part > p.bound {
                above += 1;
            } else {
                above = 0;
            }
            let may_ask = valid
                && part > p.bound
                && backoff == 0
                && (p.bound == 0 || above >= pool_total::RAISE_WAIT_PERIODS);
            (part, p.bound, rank, may_ask)
        };
        backoff = backoff.saturating_sub(1);
        if may_ask {
            // A refusal does not start the ten periods again: the next ask
            // comes after one period plus one per rank.
            match raise(&w, i, old, asked, rank).await {
                Some(wait) => backoff = wait,
                None => above = 0,
            }
        } else {
            // The claim the lease shows: never below what is held.
            let claim = {
                let w = w.lock().unwrap();
                if w.mutation == Mutation::ClaimBelowHeld {
                    w.procs[i].bound
                } else {
                    w.procs[i].bound.max(w.procs[i].held)
                }
            };
            if write_lease(&w, i, NodeState::Live, claim).await == Wrote::Refused {
                ended(&mut w.lock().unwrap(), i);
                return;
            }
        }
        let jitter = w.lock().unwrap().rng.below(400);
        sleep(Duration::from_millis(PERIOD_MS - 200 + jitter)).await;
    }
}

/// The process's calls: it opens up to its bound while its lease is
/// valid, and closes as calls end; a lease that lapses closes everything
/// and leaves a bound of 0.
async fn usage(w: Shared, i: usize) {
    loop {
        let ms = w.lock().unwrap().rng.below(130) + 20;
        sleep(Duration::from_millis(ms)).await;
        let mut guard = w.lock().unwrap();
        let world = &mut *guard;
        if !world.procs[i].running {
            return;
        }
        // A lapsed lease holds a bound of 0: nothing more opens, and the
        // calls in flight end on their own, their connections closed then,
        // as the build does (it does not cut a front call).
        if !world.valid(i) {
            world.procs[i].bound = 0;
        }
        let open = world.rng.chance(60);
        let close = world.rng.chance(25);
        let p = &mut world.procs[i];
        if p.held < p.bound && open && !p.stopping {
            p.held += 1;
            world.check();
            continue;
        }
        let p = &mut world.procs[i];
        if p.held > p.closing && (p.held > p.bound || close) {
            p.closing += 1;
            let epoch = p.epoch;
            let ms = world.rng.below(2_000);
            let w = Arc::clone(&w);
            madsim::task::spawn(async move {
                sleep(Duration::from_millis(ms)).await;
                let mut w = w.lock().unwrap();
                let p = &mut w.procs[i];
                if p.running && p.epoch == epoch {
                    p.held -= 1;
                    p.closing -= 1;
                }
            });
        }
    }
}

fn start(w: &Shared) -> Option<usize> {
    let mut world = w.lock().unwrap();
    let n = world.procs.len();
    if n >= MAX_PROCS {
        return None;
    }
    let skew =
        i64::try_from(world.rng.below(2 * SKEW_MS + 1)).unwrap() - i64::try_from(SKEW_MS).unwrap();
    let id = format!("n{n}");
    let instance = format!("{:016x}", world.rng.next_u64());
    world.procs.push(Proc {
        id,
        instance,
        skew,
        running: true,
        stopping: false,
        held: 0,
        closing: 0,
        epoch: 0,
        bound: 0,
        valid_until: None,
        offline_until: 0,
        known: BTreeSet::new(),
        view: BTreeMap::new(),
    });
    world.stats.joins += 1;
    drop(world);
    madsim::task::spawn(heartbeat(Arc::clone(w), n));
    madsim::task::spawn(usage(Arc::clone(w), n));
    Some(n)
}

/// A newcomer says hello to some of the others, who then read its lease
/// every period; the rest find it at their next listing.
fn hello(w: &Shared, joined: usize) {
    let mut world = w.lock().unwrap();
    let id = world.procs[joined].id.clone();
    for j in 0..world.procs.len() {
        if j != joined && world.rng.chance(50) {
            world.procs[j].known.insert(id.clone());
        }
    }
}

#[derive(Debug)]
struct Outcome {
    stats: Stats,
    violation: Option<String>,
}

fn simulate(seed: u64, mutation: Mutation) -> Outcome {
    let runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
    runtime.block_on(async move {
        let w: Shared = Arc::new(Mutex::new(World {
            rng: Rng::new(seed),
            start: Instant::now(),
            bucket: BTreeMap::new(),
            procs: Vec::new(),
            mutation,
            stats: Stats::default(),
            violation: None,
        }));
        for _ in 0..3 {
            start(&w);
            sleep(Duration::from_millis(200)).await;
        }
        loop {
            let (now, wait, event) = {
                let mut world = w.lock().unwrap();
                (
                    world.now(),
                    world.rng.below(6_000) + 2_000,
                    world.rng.below(100),
                )
            };
            if now > RUN_MS {
                break;
            }
            sleep(Duration::from_millis(wait)).await;
            let running: Vec<usize> = {
                let world = w.lock().unwrap();
                (0..world.procs.len())
                    .filter(|&i| world.procs[i].running && !world.procs[i].stopping)
                    .collect()
            };
            let pick = |w: &Shared| -> Option<usize> {
                if running.len() <= 1 {
                    return None;
                }
                let k = w.lock().unwrap().rng.below(running.len() as u64);
                Some(running[usize::try_from(k).unwrap()])
            };
            match event {
                // A node joins.
                0..=34 => {
                    if let Some(n) = start(&w) {
                        let delay = w.lock().unwrap().rng.below(1_500) + 300;
                        let w2 = Arc::clone(&w);
                        madsim::task::spawn(async move {
                            sleep(Duration::from_millis(delay)).await;
                            hello(&w2, n);
                        });
                    }
                }
                // A node stops cleanly.
                35..=49 => {
                    if let Some(k) = pick(&w) {
                        let mut world = w.lock().unwrap();
                        world.procs[k].stopping = true;
                        world.stats.stops += 1;
                    }
                }
                // A process is killed: its connections stay open.
                50..=64 => {
                    if let Some(k) = pick(&w) {
                        let mut world = w.lock().unwrap();
                        world.procs[k].running = false;
                        world.stats.kills += 1;
                    }
                }
                // A node loses the bucket long enough to lapse, or not.
                65..=79 => {
                    if let Some(k) = pick(&w) {
                        let mut world = w.lock().unwrap();
                        let until = world.now() + 4_000 + world.rng.below(12_000);
                        world.procs[k].offline_until = until;
                        world.stats.lapses += 1;
                    }
                }
                // An operator fences a running node by hand.
                80..=89 => {
                    if let Some(k) = pick(&w) {
                        latency(&w).await;
                        let mut world = w.lock().unwrap();
                        let id = world.procs[k].id.clone();
                        if let Some(b) = world.bucket.get(&id).cloned() {
                            let (lease, claim) = decode(&b);
                            if lease.state == NodeState::Live {
                                let fenced = body(
                                    NodeState::Fenced,
                                    lease.instance.as_deref().unwrap(),
                                    lease.written_at_ms,
                                    &id,
                                    claim.unwrap_or(0),
                                );
                                world.bucket.insert(id, fenced);
                                world.stats.fences += 1;
                            }
                        }
                    }
                }
                _ => {}
            }
            if w.lock().unwrap().violation.is_some() {
                break;
            }
        }
        let world = w.lock().unwrap();
        Outcome {
            stats: world.stats,
            violation: world.violation.clone(),
        }
    })
}

#[test]
fn the_sum_of_valid_leases_connections_never_passes_the_total() {
    let mut total = Stats::default();
    for seed in 0..wasmkeep_sim::seeds() {
        let outcome = simulate(seed, Mutation::None);
        if let Some(v) = outcome.violation {
            panic!("seed {seed}: {v}");
        }
        let s = outcome.stats;
        total.confirmed += s.confirmed;
        total.refused += s.refused;
        total.joins += s.joins;
        total.kills += s.kills;
        total.stops += s.stops;
        total.lapses += s.lapses;
        total.fences += s.fences;
        total.most_held = total.most_held.max(s.most_held);
        assert!(
            s.confirmed > 0,
            "seed {seed}: no raise was confirmed: {s:?}"
        );
    }
    // Not vacuous: every kind of change happened, raises were refused, and
    // the total was reached.
    assert!(total.refused > 0, "{total:?}");
    assert!(total.joins > 3 * wasmkeep_sim::seeds(), "{total:?}");
    assert!(total.kills > 0 && total.stops > 0, "{total:?}");
    assert!(total.lapses > 0 && total.fences > 0, "{total:?}");
    assert_eq!(total.most_held, TOTAL, "{total:?}");
    eprintln!("{total:?}");
}

/// `mutation` passes the total on some seed of the first 400: shown.
fn seen_failing(mutation: Mutation) {
    let (seed, violation) = (0..400)
        .find_map(|seed| simulate(seed, mutation).violation.map(|v| (seed, v)))
        .unwrap_or_else(|| panic!("{mutation:?} never passed the total"));
    eprintln!("{mutation:?}, seed {seed}: {violation}");
}

#[test]
fn a_raise_checked_against_the_view_passes_the_total() {
    seen_failing(Mutation::View);
}

#[test]
fn a_listing_read_before_the_raised_claim_is_written_passes_the_total() {
    seen_failing(Mutation::ReadFirst);
}

#[test]
fn opening_before_the_listing_confirms_the_raise_passes_the_total() {
    seen_failing(Mutation::OpenFirst);
}

#[test]
fn a_raise_confirmed_on_an_adopted_earlier_write_passes_the_total() {
    seen_failing(Mutation::TrustAck);
}

#[test]
fn a_claim_written_below_what_is_held_passes_the_total() {
    seen_failing(Mutation::ClaimBelowHeld);
}

#[test]
fn a_fenced_claim_dropped_at_the_fence_passes_the_total() {
    seen_failing(Mutation::FencedDropped);
}

/// The record's third mutation (its Tests section), a silent node's claim
/// dropped when it leaves the view instead of at its fence, does not pass
/// the bound as section 7 states it: the view drops a lease older than ttl
/// and skew (11 s), and that node's own lease ran out 8 s after its last
/// write, so it holds nothing the property counts. Counting a silent claim
/// until the fence covers section 7's second sentence (a frozen process's
/// connections), not its first; the fence by hand is what fails
/// ([`a_fenced_claim_dropped_at_the_fence_passes_the_total`]).
#[test]
fn a_silent_claim_dropped_at_the_view_keeps_the_bound() {
    for seed in 0..wasmkeep_sim::seeds() {
        if let Some(v) = simulate(seed, Mutation::SilentDropped).violation {
            panic!("seed {seed}: {v}");
        }
    }
}

#[test]
fn a_schedule_replays_with_the_same_seed() {
    let (a, b) = (simulate(41, Mutation::None), simulate(41, Mutation::None));
    assert_eq!((a.stats, a.violation), (b.stats, b.violation));
}
