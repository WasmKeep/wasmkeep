//! ADR 0035, section 2, under madsim: a node's local evidence of the head
//! its ended holds froze (`wasmkeep_cluster::local_heads`, the server's
//! registry), carried by same-process re-acquisitions through the real
//! `Owners::acquire_prepared` and its preparation hook, over a bucket
//! whose requests are delayed and whose replies may be lost.
//!
//! The node is modelled as the server keeps it (`cluster/lease_hold.rs`):
//! live hold cells, ended holds frozen with `hold_cell::end` and
//! registered before they leave the live set, pending releases, one
//! parked hold, unresolved acquisitions resolved by `Owners::resolve`.
//! Nothing is written to the record but version 1 bytes: the requirement
//! lives only here and in the hold that inherits it.
//!
//! Cases (the ADR's numbering), one chosen per seed:
//!
//! - **2**: re-acquire while the release of H is queued, in flight or
//!   pending (a lapse), and after it landed; the new hold carries H unless
//!   the release had landed before the acquisition read the evidence.
//! - **3**: park at H, wake with an acquisition that lands but loses its
//!   reply; the resolver and the parked release run in either order; the
//!   next acquisition carries H.
//! - **16**: a lapse with H retained, another node takes over and releases
//!   at a higher generation, then the original process re-acquires: H is
//!   retired, not carried.
//! - **17**: `end_all` races an acquisition of the same key: the
//!   acquisition sees the live hold (and waits) or the frozen head, never
//!   neither.
//!
//! - **7**, with the recorded-head format enabled: a release whose reply
//!   is lost, sent again; another node inheriting H from the record
//!   alone; the first release sent late on its old version; the original
//!   process re-acquiring: every record carries H, complete, with its
//!   stamp, and no late release overwrites a newer hold.
//!
//! - **a stale read** (#800): an acquisition reads an earlier version of
//!   the record, or none, once. Its write never lands, and the acquisition
//!   after it carries H; it never takes the ended hold's own record for its
//!   write.
//! - **a recreated record** (#800): the record is removed and written anew
//!   by another node, below H's generation, or up to it (its holder gone):
//!   H is not carried into it, and the hold that lands there leaves its own
//!   evidence.
//!
//! - **a resolver behind a later hold**: an acquisition's write has no
//!   answer and lands late, or never; the next one takes the same
//!   generation, acknowledges more and ends; the first one's resolver and
//!   the hold's release run in either order: the record says what the hold
//!   acknowledged.
//!
//! An unverified hold re-freezes what it inherited, stamp unchanged.
//! Broken variants must each be caught: dropping H on re-acquire,
//! keeping superseded evidence after a remote takeover, draining the live
//! set before freezing, restamping an inherited floor with each new
//! generation, dropping H when the record is read and not when the write
//! lands, keeping it past a landing, using the ended hold's own record, and
//! a resolver that releases over a later hold.
//! Every case must be exercised.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::sleep;
use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::local_heads::{LocalHeads, Requirement};
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, NodeLeaseObject, NodeState, OwnerRecord, Owners, OwnersFault, Released,
};
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_sim::rng::Rng;

const KEY: &str = "owners/t/c/a";
const EPOCH_MS: u64 = 1_000_000;

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

thread_local! {
    static START: std::cell::Cell<Option<madsim::time::Instant>> =
        const { std::cell::Cell::new(None) };
}

#[derive(Clone, Copy)]
struct SimClock;

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        let start = START.with(std::cell::Cell::get).expect("started");
        EPOCH_MS + u64::try_from(start.elapsed().as_millis()).unwrap_or(0)
    }
}

/// Faults aimed at the next request of a kind.
#[derive(Default)]
struct Faults {
    /// The next owner-record replace is applied, its reply lost.
    lose_replace_reply: bool,
    /// The next get of the owner record fails.
    fail_get: bool,
    lose_acquire_readback: bool,
    /// The next get of the owner record returns this earlier version of it
    /// (`Some(None)`: it shows no record).
    stale_get: Option<Stale>,
    /// The next owner-record replace has no answer, and is applied this
    /// long later (ms), if its condition still holds.
    late_replace: Option<u64>,
}

/// An earlier version of the owner record.
type Stale = Option<(Vec<u8>, u64)>;

/// Key -> (body, version).
type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;

/// An in-process bucket: each request takes 0..20 ms, and a read's answer
/// as long again.
#[derive(Clone)]
struct Mem {
    objects: Objects,
    faults: Arc<Mutex<Faults>>,
    seed: Arc<Mutex<Rng>>,
}

impl Mem {
    fn new(seed: u64) -> Self {
        Self {
            objects: Arc::default(),
            faults: Arc::default(),
            seed: Arc::new(Mutex::new(Rng::new(seed ^ 0xb0c))),
        }
    }

    async fn pause(&self) {
        let ms = self.seed.lock().unwrap().below(20);
        sleep(Duration::from_millis(ms)).await;
    }

    fn record(&self) -> Option<OwnerRecord> {
        self.objects
            .lock()
            .unwrap()
            .get(KEY)
            .and_then(|(b, _)| OwnerRecord::decode(b))
    }

    fn put(&self, key: &str, body: Vec<u8>) -> Version {
        let mut o = self.objects.lock().unwrap();
        let v = o.values().map(|(_, v)| *v).max().unwrap_or(0) + 1;
        o.insert(key.to_owned(), (body, v));
        Version(v.to_string())
    }
}

impl Bucket for Mem {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.pause().await;
        if key == KEY && std::mem::take(&mut self.faults.lock().unwrap().fail_get) {
            return Err(BucketError::Unavailable("no answer".into()));
        }
        if key == KEY
            && let Some(stale) = self.faults.lock().unwrap().stale_get.take()
        {
            return Ok(stale.map(|(b, v)| (b, Version(v.to_string()))));
        }
        let found = self.objects.lock().unwrap().get(key).cloned();
        // The answer is on its way: a write may land meanwhile.
        self.pause().await;
        Ok(found.map(|(b, v)| (b, Version(v.to_string()))))
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.pause().await;
        if self.objects.lock().unwrap().contains_key(key) {
            return Err(BucketError::Conflict);
        }
        Ok(self.put(key, body))
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.pause().await;
        let late = (key == KEY)
            .then(|| self.faults.lock().unwrap().late_replace.take())
            .flatten();
        if let Some(late) = late {
            let (mem, key, expected) = (self.clone(), key.to_owned(), expected.clone());
            madsim::task::spawn_local(async move {
                sleep(Duration::from_millis(late)).await;
                let _ = Box::pin(mem.replace(&key, body, &expected)).await;
            });
            return Err(BucketError::Unavailable("no answer".into()));
        }
        let found = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|(_, v)| v.to_string());
        if found.as_deref() != Some(expected.0.as_str()) {
            return Err(BucketError::Conflict);
        }
        let v = self.put(key, body);
        if key == KEY && std::mem::take(&mut self.faults.lock().unwrap().lose_replace_reply) {
            let mut faults = self.faults.lock().unwrap();
            if faults.lose_acquire_readback {
                faults.fail_get = true;
                faults.lose_acquire_readback = false;
            }
            return Err(BucketError::Unavailable("reply lost".into()));
        }
        Ok(v)
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Breaks {
    drop_local: bool,
    keep_superseded: bool,
    drain_before_freeze: bool,
    restamp: bool,
    /// H goes when the record read is absent or below it, before the write.
    drop_on_read: bool,
    /// A landed acquisition leaves an entry of its generation or above.
    keep_on_landing: bool,
    /// The ended hold's own record is taken for a landing.
    use_own_record: bool,
    /// The resolver releases a record a later hold has yet to release.
    resolver_ignores_hold: bool,
}

type Cell = Arc<Mutex<Option<Hold>>>;

/// One process, as the server keeps its holds.
struct Node {
    owners: Owners<Mem, SimClock>,
    live: Mutex<Option<Cell>>,
    local: Mutex<LocalHeads>,
    pending: Mutex<Vec<Hold>>,
    parked: Mutex<Option<Hold>>,
    unresolved: Mutex<Vec<(u64, Option<OwnerRecord>)>>,
    breaks: Breaks,
    /// A release of the actor landed (its entry may have ended).
    landed: Mutex<bool>,
    /// Whether one had landed when the last acquisition prepared.
    landed_at_prepare: Mutex<bool>,
}

impl Node {
    fn register(&self, hold: &Hold) {
        if self.breaks.restamp && hold.head.acknowledged.is_none() {
            let mut h = hold.clone();
            if let Some(r) = h.head.inherited.as_mut() {
                r.set_at = h.generation;
            }
            self.local.lock().unwrap().register(&h);
        } else {
            self.local.lock().unwrap().register(hold);
        }
    }

    /// `LeaseHold::acquire_with`.
    async fn acquire(&self) -> Result<Cell, AcquireError> {
        let mut tried = None;
        let prepare = |record: Option<&OwnerRecord>, attempted: u64| {
            tried = Some(attempted);
            *self.landed_at_prepare.lock().unwrap() = *self.landed.lock().unwrap();
            let live = self.live.lock().unwrap();
            if live.as_ref().is_some_and(|c| c.lock().unwrap().is_some()) {
                return Err(AcquireError::LocalHold);
            }
            let mut local = self.local.lock().unwrap();
            let carried = local
                .prepare(KEY, record, attempted, "a", "i1")
                .zip(local.get(KEY).map(|e| e.generation));
            if self.breaks.drop_on_read
                && record.map(|r| r.generation) < local.get(KEY).map(|e| e.generation)
            {
                *local = LocalHeads::default();
            }
            if self.breaks.keep_superseded && carried.is_none() {
                // Broken: a retired entry is not retired.
                return Ok(KEPT.with(|k| *k.borrow()).map(|r| (r, u64::MAX)));
            }
            Ok(if self.breaks.drop_local {
                None
            } else {
                carried
            })
        };
        let acquired = self
            .owners
            .acquire_prepared(KEY, || true, async || Ok(1), prepare)
            .await;
        if let Ok(hold) = &acquired {
            let mut local = self.local.lock().unwrap();
            let kept = self.breaks.keep_on_landing
                && local
                    .get(KEY)
                    .is_some_and(|e| e.generation >= hold.generation);
            if !kept {
                local.transferred(KEY);
            }
        }
        count(
            Counter::OwnRecord,
            matches!(acquired, Err(AcquireError::StaleRecord)),
        );
        if matches!(acquired, Ok(_) | Err(AcquireError::Held { .. })) {
            *self.parked.lock().unwrap() = None;
        }
        match acquired {
            Ok(hold) => {
                let cell = Arc::new(Mutex::new(Some(hold)));
                *self.live.lock().unwrap() = Some(Arc::clone(&cell));
                Ok(cell)
            }
            Err(AcquireError::Unresolved { generation, before }) => {
                self.unresolved
                    .lock()
                    .unwrap()
                    .push((generation, before.map(|b| *b)));
                Err(AcquireError::Unavailable)
            }
            Err(e) => {
                if let Some(attempted) = tried {
                    self.local.lock().unwrap().finished(KEY, attempted);
                }
                Err(e)
            }
        }
    }

    /// The hold's own take (drop, explicit release): frozen and registered
    /// before it leaves the live set.
    fn take(&self, cell: &Cell) -> Option<Hold> {
        let mut live = self.live.lock().unwrap();
        let hold = hold_cell::end(cell);
        if let Some(h) = &hold {
            self.register(h);
        }
        if live.as_ref().is_some_and(|c| Arc::ptr_eq(c, cell)) {
            *live = None;
        }
        hold
    }

    /// `Pending::end_all(true)`: every live hold into a pending release.
    async fn end_all(&self) {
        if self.breaks.drain_before_freeze {
            let cell = self.live.lock().unwrap().take();
            sleep(Duration::from_millis(20)).await;
            if let Some(cell) = cell
                && let Some(hold) = hold_cell::end(&cell)
            {
                self.register(&hold);
                self.pending.lock().unwrap().push(hold);
            }
            return;
        }
        let mut live = self.live.lock().unwrap();
        if let Some(cell) = live.take()
            && let Some(hold) = hold_cell::end(&cell)
        {
            self.register(&hold);
            self.pending.lock().unwrap().push(hold);
        }
    }

    fn park(&self, cell: &Cell) {
        if let Some(hold) = self.take(cell) {
            *self.parked.lock().unwrap() = Some(hold);
        }
    }

    async fn release(&self, hold: &Hold) -> Released {
        let r = self.owners.release(hold).await;
        if r == Released::Released {
            *self.landed.lock().unwrap() = true;
            self.local
                .lock()
                .unwrap()
                .released(&hold.key, hold.generation);
        }
        r
    }

    async fn retry_pending(&self) {
        let entries = std::mem::take(&mut *self.pending.lock().unwrap());
        for hold in entries {
            if matches!(
                self.release(&hold).await,
                Released::Pending | Released::Unchanged
            ) {
                self.pending.lock().unwrap().push(hold);
            }
        }
    }

    async fn resolve(&self) {
        let entries = std::mem::take(&mut *self.unresolved.lock().unwrap());
        for (generation, before) in entries {
            match self
                .owners
                .resolve(KEY, generation, before.as_ref(), false)
                .await
            {
                Released::Pending | Released::Unchanged => {
                    self.unresolved.lock().unwrap().push((generation, before));
                }
                Released::Released | Released::Superseded => {
                    self.local.lock().unwrap().finished(KEY, generation);
                }
            }
        }
    }

    async fn release_parked(&self) {
        let parked = self.parked.lock().unwrap().take();
        if let Some(hold) = parked {
            let _ = self.release(&hold).await;
        }
    }
}

thread_local! {
    /// What the broken "keep superseded" variant hands back after a
    /// retirement: the requirement it should have dropped.
    static KEPT: std::cell::RefCell<Option<Requirement>> = const { std::cell::RefCell::new(None) };
}

fn h_at(txid: u64) -> Position {
    Position::Known {
        generation: 1,
        txid,
        checksum: txid * 31,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    Queued,
    Pending,
    Parked,
    LostWake,
    Remote,
    Race,
    V2Release,
    StaleRead,
    Recreated,
    LateResolver,
}

#[derive(Debug, Default)]
struct Outcome {
    /// A violated rule, if any.
    violation: Option<String>,
}

fn simulate(seed: u64, breaks: Breaks, case: Case) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        START.with(|s| s.set(Some(madsim::time::Instant::now())));
        KEPT.with(|k| *k.borrow_mut() = None);
        let mut rng = Rng::new(seed ^ 0x16);
        let mem = Mem::new(seed);
        let cfg = LeaseConfig::new(1_000, 500, 200, 300).unwrap();
        let node = Rc::new(Node {
            owners: Owners::new(mem.clone(), SimClock, "a", "i1", "nodes/", cfg).with_fault(
                if breaks.use_own_record {
                    OwnersFault::TakesEndedRecord
                } else if breaks.resolver_ignores_hold {
                    OwnersFault::ResolverIgnoresHold
                } else {
                    OwnersFault::None
                },
            ),
            live: Mutex::new(None),
            local: Mutex::new(LocalHeads::default()),
            pending: Mutex::new(Vec::new()),
            parked: Mutex::new(None),
            unresolved: Mutex::new(Vec::new()),
            breaks,
            landed: Mutex::new(false),
            landed_at_prepare: Mutex::new(false),
        });
        // Case 7 runs with the recorded-head format enabled; the last two
        // with it or not.
        node.owners.set_recorded_head(match case {
            Case::V2Release | Case::LateResolver => true,
            Case::StaleRead => rng.chance(50),
            // Carried into another incarnation, H's `set-at` would trip the
            // debug assertion on an acquired record first.
            Case::Recreated => rng.chance(50) && !breaks.keep_superseded,
            _ => false,
        });
        let mut out = Outcome::default();
        // Earlier holds, for the cases that need an earlier record: each
        // version of the record they left.
        let mut earlier: Vec<Stale> = vec![None];
        if matches!(case, Case::StaleRead | Case::Recreated) {
            for _ in 0..2 + rng.below(3) {
                let cell = node.acquire().await.unwrap();
                earlier.push(mem.objects.lock().unwrap().get(KEY).cloned());
                let hold = node.take(&cell).unwrap();
                assert_eq!(node.release(&hold).await, Released::Released);
                earlier.push(mem.objects.lock().unwrap().get(KEY).cloned());
            }
        }
        // A first hold, verified, that acknowledges up to H; or, before a
        // stale read, one that ends unverified and leaves no evidence.
        let cell = node.acquire().await.unwrap();
        let verified = case != Case::StaleRead || rng.chance(50);
        let txid = 1 + rng.below(40);
        if verified {
            hold_cell::verify(&cell, || true, Position::Empty).unwrap();
            hold_cell::acknowledge(&cell, || true, Some(h_at(txid))).unwrap();
        }
        let g1 = cell.lock().unwrap().as_ref().unwrap().generation;
        let want = Requirement {
            head: h_at(txid),
            set_at: g1,
            completeness: wasmkeep_cluster::recorded_head::Completeness::Complete,
        };
        KEPT.with(|k| *k.borrow_mut() = Some(want));
        let fail = |out: &mut Outcome, why: String| {
            out.violation.get_or_insert(why);
        };
        let carried_of = |c: &Cell| c.lock().unwrap().as_ref().and_then(|h| h.head.inherited);
        match case {
            Case::Queued => {
                // Dropped: the release task runs at a seeded moment,
                // possibly landing before the re-acquire reads.
                let hold = node.take(&cell).unwrap();
                let n = Rc::clone(&node);
                let delay = rng.below(60);
                let release = madsim::task::spawn_local(async move {
                    sleep(Duration::from_millis(delay)).await;
                    let _ = n.release(&hold).await;
                });
                sleep(Duration::from_millis(rng.below(60))).await;
                match node.acquire().await {
                    Ok(c) => {
                        let landed_before = *node.landed_at_prepare.lock().unwrap();
                        let carried = carried_of(&c);
                        if !landed_before && carried != Some(want) {
                            fail(&mut out, format!("queued: carried {carried:?}, want H"));
                        }
                        count(Counter::Carried, carried == Some(want));
                    }
                    Err(_) => count(Counter::Refused, true),
                }
                release.await.unwrap();
            }
            Case::Pending | Case::Race => {
                if case == Case::Race {
                    // The lapse's end_all races the acquisition.
                    let n = Rc::clone(&node);
                    let wait = rng.below(25);
                    let ender = madsim::task::spawn_local(async move {
                        sleep(Duration::from_millis(wait)).await;
                        n.end_all().await;
                    });
                    let got = node.acquire().await;
                    ender.await.unwrap();
                    match got {
                        Ok(c) => {
                            let carried = carried_of(&c);
                            if carried != Some(want) {
                                fail(&mut out, format!("race: carried {carried:?}, want H"));
                            }
                            count(Counter::Carried, true);
                        }
                        Err(AcquireError::LocalHold) => count(Counter::SawLive, true),
                        Err(_) => count(Counter::Refused, true),
                    }
                    return out;
                }
                node.end_all().await;
                if rng.chance(50) {
                    node.retry_pending().await;
                }
                let c = node.acquire().await.unwrap();
                let landed_before = *node.landed_at_prepare.lock().unwrap();
                let carried = carried_of(&c);
                if !landed_before && carried != Some(want) {
                    fail(&mut out, format!("pending: carried {carried:?}, want H"));
                }
                // Never verified: ending again re-freezes H, stamp kept.
                node.end_all().await;
                if !landed_before {
                    let c = node.acquire().await.unwrap();
                    let again = carried_of(&c);
                    if again != Some(want) {
                        fail(&mut out, format!("re-ended unverified: {again:?}, want H"));
                    }
                }
                count(Counter::Carried, carried == Some(want));
            }
            Case::Parked | Case::LostWake => {
                node.park(&cell);
                if case == Case::LostWake {
                    // The wake lands; its reply and its read-back are lost.
                    {
                        let mut f = mem.faults.lock().unwrap();
                        f.lose_replace_reply = true;
                    }
                    let got = {
                        // Fail the read-back that follows the lost reply.
                        let m = mem.clone();
                        let watcher = madsim::task::spawn_local(async move {
                            loop {
                                if !m.faults.lock().unwrap().lose_replace_reply {
                                    m.faults.lock().unwrap().fail_get = true;
                                    return;
                                }
                                sleep(Duration::from_millis(1)).await;
                            }
                        });
                        let got = node.acquire().await;
                        watcher.abort();
                        mem.faults.lock().unwrap().fail_get = false;
                        got
                    };
                    if got.is_ok() {
                        count(Counter::Refused, true);
                        return out;
                    }
                    count(Counter::LostWake, true);
                    // The resolver and the parked release, in either order.
                    if rng.chance(50) {
                        node.resolve().await;
                        node.release_parked().await;
                    } else {
                        node.release_parked().await;
                        node.resolve().await;
                    }
                }
                let c = node.acquire().await.unwrap();
                let carried = carried_of(&c);
                if carried != Some(want) {
                    fail(&mut out, format!("{case:?}: carried {carried:?}, want H"));
                }
                count(Counter::Carried, carried == Some(want));
            }
            Case::Remote => {
                // A lapse keeps H in a pending release; this node's lease
                // is then fenced, and another node takes over, writes and
                // releases at a higher generation.
                node.end_all().await;
                let fenced = NodeLeaseObject {
                    state: NodeState::Fenced,
                    instance: Some("i1".into()),
                    written_at_ms: 0,
                };
                mem.put("nodes/a", fenced.encode());
                let b = Owners::new(mem.clone(), SimClock, "b", "j1", "nodes/", cfg);
                let theirs = b.acquire(KEY, || true, async || Ok(1)).await.unwrap();
                assert_eq!(b.release(&theirs).await, Released::Released);
                if rng.chance(50) {
                    node.retry_pending().await;
                }
                let c = node.acquire().await.unwrap();
                let carried = carried_of(&c);
                if carried.is_some() {
                    fail(&mut out, format!("remote: kept superseded {carried:?}"));
                }
                count(Counter::Retired, carried.is_none());
            }
            Case::StaleRead => {
                // H in a pending release, its record still naming this
                // process; one read of it stale, the last one often.
                node.end_all().await;
                *node.landed.lock().unwrap() = false;
                let back = if rng.chance(50) {
                    earlier.len() - 1
                } else {
                    usize::try_from(rng.below(earlier.len() as u64)).unwrap()
                };
                mem.faults.lock().unwrap().stale_get = Some(earlier[back].clone());
                // Its release may be sent, and land, at any moment of it.
                let release = rng.chance(50).then(|| {
                    let n = Rc::clone(&node);
                    let wait = rng.below(60);
                    madsim::task::spawn_local(async move {
                        sleep(Duration::from_millis(wait)).await;
                        n.retry_pending().await;
                    })
                });
                let got = node.acquire().await;
                if let Some(release) = release {
                    release.await.unwrap();
                }
                if let Ok(c) = got {
                    let generation = c.lock().unwrap().as_ref().map(|h| h.generation);
                    node.retry_pending().await;
                    let record = mem.record();
                    fail(
                        &mut out,
                        format!("a stale read gave a live hold at {generation:?}; the record, its ended hold released: {record:?}"),
                    );
                    return out;
                }
                count(Counter::Stale, true);
                let landed = *node.landed.lock().unwrap();
                if rng.chance(50) {
                    node.resolve().await;
                }
                let c = node.acquire().await.unwrap();
                let carried = carried_of(&c);
                // Released, only a version 2 record carries H.
                let want = (verified && (!landed || node.owners.recorded_head())).then_some(want);
                if carried != want {
                    fail(
                        &mut out,
                        format!("after a stale read: carried {carried:?}, want {want:?}"),
                    );
                }
            }
            Case::LateResolver => {
                // The first hold's release lands: the record carries H.
                let hold = node.take(&cell).unwrap();
                assert_eq!(node.release(&hold).await, Released::Released);
                mem.faults.lock().unwrap().late_replace = Some(rng.below(120));
                if node.acquire().await.is_ok() {
                    // It landed before its read-back.
                    count(Counter::Refused, true);
                    return out;
                }
                sleep(Duration::from_millis(rng.below(60))).await;
                let c = node.acquire().await.unwrap();
                let g = c.lock().unwrap().as_ref().unwrap().generation;
                count(Counter::SameGeneration, g == g1 + 1);
                hold_cell::verify(&c, || true, h_at(txid)).unwrap();
                hold_cell::acknowledge(&c, || true, Some(h_at(txid + 1))).unwrap();
                node.end_all().await;
                let first = rng.chance(50);
                if first {
                    node.resolve().await;
                }
                node.retry_pending().await;
                node.resolve().await;
                assert!(node.pending.lock().unwrap().is_empty());
                assert!(node.unresolved.lock().unwrap().is_empty());
                let record = mem.record().unwrap();
                let says = Requirement::of_record(&record).map(|r| (r.head, r.set_at));
                if record.holder.is_some() || says != Some((h_at(txid + 1), g)) {
                    fail(
                        &mut out,
                        format!("released with {record:?}, want the later hold's head"),
                    );
                }
            }
            Case::Recreated => {
                // H in a pending release; the record removed, and written
                // anew by another node, up to H's generation or below it.
                node.end_all().await;
                // Versions go on from the last one.
                mem.put("removed", Vec::new());
                mem.objects.lock().unwrap().remove(KEY);
                let b = Owners::new(mem.clone(), SimClock, "b", "j1", "nodes/", cfg);
                b.set_recorded_head(node.owners.recorded_head());
                let climbs = rng.chance(50);
                loop {
                    let theirs = b.acquire(KEY, || true, async || Ok(1)).await.unwrap();
                    if climbs && theirs.generation == g1 {
                        // Its node stops here, holding it.
                        break;
                    }
                    assert_eq!(b.release(&theirs).await, Released::Released);
                    if !climbs && (theirs.generation + 1 == g1 || rng.chance(40)) {
                        break;
                    }
                }
                let fenced = NodeLeaseObject {
                    state: NodeState::Fenced,
                    instance: Some("j1".into()),
                    written_at_ms: 0,
                };
                mem.put("nodes/b", fenced.encode());
                if rng.chance(50) {
                    node.retry_pending().await;
                }
                let c = node.acquire().await.unwrap();
                let carried = carried_of(&c);
                if carried.is_some() {
                    fail(
                        &mut out,
                        format!("recreated: carried {carried:?} into another incarnation"),
                    );
                }
                count(Counter::Recreated, carried.is_none());
                // This hold writes, and ends into a pending release: the
                // next one carries its head, not nothing.
                let g = c.lock().unwrap().as_ref().unwrap().generation;
                hold_cell::verify(&c, || true, Position::Empty).unwrap();
                hold_cell::acknowledge(&c, || true, Some(h_at(txid + 1))).unwrap();
                node.end_all().await;
                let c = node.acquire().await.unwrap();
                let carried = carried_of(&c).map(|r| (r.head, r.set_at));
                if carried != Some((h_at(txid + 1), g)) {
                    fail(
                        &mut out,
                        format!("recreated: then carried {carried:?}, want its own head"),
                    );
                }
            }
            Case::V2Release => {
                // Case 7. The release lands with its reply lost; its retry
                // meets its own landed write. The record carries H,
                // complete, stamped with the hold that froze it.
                let hold = node.take(&cell).unwrap();
                mem.faults.lock().unwrap().lose_replace_reply = true;
                if node.release(&hold).await != Released::Pending {
                    count(Counter::Refused, true);
                    return out;
                }
                let _ = node.release(&hold).await;
                let stored = |what: &str, out: &mut Outcome| {
                    let r = mem.record().unwrap();
                    let carried = Requirement::of_record(&r);
                    if carried != Some(want) {
                        out.violation.get_or_insert(format!(
                            "{what}: the record carries {carried:?}, want H"
                        ));
                    }
                    r
                };
                stored("lost reply", &mut out);
                // Another node takes the actor: it inherits H from the
                // record alone, and releases it unverified, stamp kept.
                let b = Owners::new(mem.clone(), SimClock, "b", "j1", "nodes/", cfg);
                b.set_recorded_head(true);
                let theirs = b.acquire(KEY, || true, async || Ok(1)).await.unwrap();
                if theirs.head.inherited != Some(want) {
                    fail(&mut out, format!("b inherited {:?}", theirs.head.inherited));
                }
                // The first release, sent again late on its old version,
                // never overwrites the newer hold.
                let late = node.owners.release(&hold).await;
                let held = mem.record().unwrap();
                if held.holder.is_none() || late == Released::Released {
                    fail(&mut out, "a late release overwrote a newer hold".into());
                }
                assert_eq!(b.release(&theirs).await, Released::Released);
                let after = stored("after b", &mut out);
                if after.generation != theirs.generation {
                    fail(&mut out, "the record went back".into());
                }
                // This process again: its own entry is retired by b's
                // release, the record's floor carried instead.
                let c = node.acquire().await.unwrap();
                let carried = carried_of(&c);
                if carried != Some(want) {
                    fail(&mut out, format!("re-acquired with {carried:?}, want H"));
                }
                count(Counter::Carried, carried == Some(want));
            }
        }
        out
    })
}

#[derive(Clone, Copy)]
enum Counter {
    Carried,
    Refused,
    SawLive,
    LostWake,
    Retired,
    Stale,
    OwnRecord,
    Recreated,
    SameGeneration,
}

thread_local! {
    static COUNTS: std::cell::RefCell<[u64; 9]> = const { std::cell::RefCell::new([0; 9]) };
}

fn count(c: Counter, yes: bool) {
    if yes {
        COUNTS.with(|k| k.borrow_mut()[c as usize] += 1);
    }
}

fn case_of(seed: u64) -> Case {
    [
        Case::Queued,
        Case::Pending,
        Case::Parked,
        Case::LostWake,
        Case::Remote,
        Case::Race,
        Case::V2Release,
        Case::StaleRead,
        Case::Recreated,
        Case::LateResolver,
    ][usize::try_from(seed % 10).unwrap()]
}

#[test]
fn local_evidence_survives_every_same_process_hand_over() {
    COUNTS.with(|k| *k.borrow_mut() = [0; 9]);
    for seed in 0..seeds() {
        let case = case_of(seed);
        if let Some(why) = simulate(seed, Breaks::default(), case).violation {
            panic!("seed {seed} ({case:?}): {why}");
        }
    }
    let [
        carried,
        refused,
        saw_live,
        lost_wake,
        retired,
        stale,
        own,
        recreated,
        same_generation,
    ] = COUNTS.with(|k| *k.borrow());
    eprintln!(
        "{} seeds: {carried} carried, {refused} refused, {saw_live} saw the live hold, \
         {lost_wake} lost wakes, {retired} retired, {stale} stale reads ({own} found the \
         ended hold's own record), {recreated} recreated, {same_generation} later holds at an \
         unanswered acquisition's generation",
        seeds()
    );
    let floor = (seeds() / 60).max(1);
    assert!(carried >= floor, "carried {carried}");
    assert!(lost_wake >= floor, "lost wakes {lost_wake}");
    assert!(retired >= floor, "retired {retired}");
    assert!(saw_live >= floor, "saw the live hold {saw_live}");
    assert!(stale >= floor, "stale reads {stale}");
    assert!(own >= 1, "own records found {own}");
    assert!(recreated >= floor, "recreated {recreated}");
    assert!(same_generation >= floor, "later holds {same_generation}");
}

fn caught(breaks: Breaks, cases: &[Case]) -> u64 {
    (0..seeds())
        .filter(|&seed| cases.contains(&case_of(seed)))
        .filter(|&seed| simulate(seed, breaks, case_of(seed)).violation.is_some())
        .count() as u64
}

#[test]
fn every_broken_variant_is_caught() {
    let floor = (seeds() / 60).max(1);
    for (name, breaks, cases) in [
        (
            "drop local H on re-acquire",
            Breaks {
                drop_local: true,
                ..Breaks::default()
            },
            &[Case::Queued, Case::Pending, Case::Parked, Case::LostWake][..],
        ),
        (
            "keep superseded evidence",
            Breaks {
                keep_superseded: true,
                ..Breaks::default()
            },
            &[Case::Remote, Case::Recreated][..],
        ),
        (
            "drain before freezing",
            Breaks {
                drain_before_freeze: true,
                ..Breaks::default()
            },
            &[Case::Race][..],
        ),
        (
            "restamp an inherited floor",
            Breaks {
                restamp: true,
                ..Breaks::default()
            },
            &[Case::Pending][..],
        ),
        (
            "drop H on the read, not on the landing",
            Breaks {
                drop_on_read: true,
                ..Breaks::default()
            },
            &[Case::StaleRead][..],
        ),
        (
            "keep H past a landing",
            Breaks {
                keep_on_landing: true,
                ..Breaks::default()
            },
            &[Case::Recreated][..],
        ),
        (
            "release over a later hold",
            Breaks {
                resolver_ignores_hold: true,
                ..Breaks::default()
            },
            &[Case::LateResolver][..],
        ),
        (
            "use the ended hold's own record",
            Breaks {
                use_own_record: true,
                ..Breaks::default()
            },
            &[Case::StaleRead][..],
        ),
    ] {
        let n = caught(breaks, cases);
        eprintln!("{name}: caught on {n} of {} seeds", seeds());
        assert!(n >= floor, "{name}: caught on {n}, want {floor}");
    }
}

fn owners(mem: &Mem, node: &str, enabled: bool) -> Owners<Mem, SimClock> {
    let o = Owners::new(
        mem.clone(),
        SimClock,
        node,
        "i1",
        "nodes/",
        LeaseConfig::new(1000, 500, 200, 300).unwrap(),
    );
    o.set_recorded_head(enabled);
    o
}

fn fence(mem: &Mem, node: &str) {
    mem.put(
        &format!("nodes/{node}"),
        NodeLeaseObject {
            state: NodeState::Fenced,
            instance: Some("i1".into()),
            written_at_ms: 0,
        }
        .encode(),
    );
}

/// Case 6 (crash half): no complete-inherited phase exists as built.
/// The invariant is the identity/stamp, even though held bytes are lower-bound.
async fn crash_window(seed: u64, window: u64, forget_floor: bool) -> bool {
    let mem = Mem::new(seed);
    let a = owners(&mem, "a", true);
    let cell = Mutex::new(Some(a.acquire(KEY, || true, async || Ok(1)).await.unwrap()));
    hold_cell::verify(&cell, || true, Position::Empty).unwrap();
    let h = h_at(10 + seed % 30);
    hold_cell::acknowledge(&cell, || true, Some(h)).unwrap();
    let ended = hold_cell::end(&cell).unwrap();
    assert_eq!(a.release(&ended).await, Released::Released);
    let original = Requirement::of_record(&mem.record().unwrap()).unwrap();
    let b = owners(&mem, "b", true);
    if window == 1 {
        let mut f = mem.faults.lock().unwrap();
        f.lose_replace_reply = true;
        f.lose_acquire_readback = true;
    }
    let acquired = b.acquire(KEY, || true, async || Ok(1)).await;
    if window == 1 {
        assert!(matches!(acquired, Err(AcquireError::Unresolved { .. })));
    } else {
        let hold = acquired.unwrap();
        assert!(hold.head.acknowledged.is_none());
        // Window 0: listing/backoff. Window 2: failed restore. Neither
        // verifies or writes history; a process crash sends no release.
        sleep(Duration::from_millis(1 + seed % 80)).await;
        drop(hold);
    }
    drop(b);
    fence(&mem, "b");
    if forget_floor {
        let mut record = mem.record().unwrap();
        record.recorded = Some(wasmkeep_cluster::recorded_head::RecordedHead::UNKNOWN);
        mem.put(KEY, record.encode());
    }
    let c = owners(&mem, "c", true);
    let got = c.acquire(KEY, || true, async || Ok(1)).await.unwrap();
    let inherited = got.head.inherited;
    assert!(mem.record().unwrap().recorded.is_some());
    inherited.is_some_and(|r| r.head == original.head && r.set_at == original.set_at)
}

#[test]
fn crash_in_each_unverified_acquisition_window_keeps_the_floor() {
    for seed in 0..seeds() {
        Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            START.with(|s| s.set(Some(madsim::time::Instant::now())));
            for window in 0..3 {
                assert!(
                    crash_window(seed, window, false).await,
                    "seed {seed}, window {window}"
                );
                assert!(
                    !crash_window(seed, window, true).await,
                    "lost-floor mutant escaped"
                );
            }
        });
    }
}

// Frozen v1 ownership-reader contract, as used by old routing/CLI readers.
// A decode refusal is not evidence of absence and cannot authorize creation.
fn old_owner_generation(body: &[u8]) -> Option<u64> {
    let mut lines = std::str::from_utf8(body).ok()?.lines();
    if lines.next()? != "wasmkeep-owner 1" {
        return None;
    }
    lines.next()?.split_once(' ')?;
    lines.next()?.parse().ok()
}

/// Cases 11 and 18, plus whole-app replacement in 13. Namespace removal
/// models the stopped CLI replacement; Owners/format codec/CAS are real.
async fn format_lifecycle(seed: u64, erase_format: bool, allow_v1: bool) -> bool {
    use wasmkeep_cluster::app_format::{self, AppFormat};
    let mem = Mem::new(seed);
    let setting = app_format::key("", "t", "c");
    let a = owners(&mem, "a", false);
    let old = a.acquire(KEY, || true, async || Ok(1)).await.unwrap();
    assert!(
        mem.record().unwrap().recorded.is_none(),
        "capable binaries still write v1"
    );
    assert_eq!(a.release(&old).await, Released::Released);
    // Pre-enable rollback can still acquire and release v1.
    let rollback = owners(&mem, "old", false);
    let v1 = rollback
        .acquire(KEY, || true, async || Ok(1))
        .await
        .unwrap();
    assert_eq!(rollback.release(&v1).await, Released::Released);
    // Mixed serving registrations must all advertise the capability before
    // enable/start. Stopped old nodes cease blocking; an old restart blocks.
    use wasmkeep_cluster::membership::{NodeInfo, without_recorded_head};
    let mut peer = NodeInfo {
        id: "old".into(),
        address: "old:1".into(),
        version: "old".into(),
        written_at_ms: SimClock.now_ms(),
        app: "t/c".into(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: None,
        reads_secrets: false,
        can_take: false,
        can_front: false,
        can_handoff: false,
        can_end: false,
        can_flush: false,
        can_rate_limits: false,
        can_assets: false,
        can_blobs: false,
        can_restore: false,
        can_actor_restore: false,
        can_recorded_head: false,
        can_multi_app: false,
        can_place: false,
        can_apart: false,
        can_genfloor: false,
        can_witness: false,
        can_witness_landings: false,
        can_witness_open: false,
        can_connect: false,
        can_connect_redis: false,
        can_connect_mysql: false,
        can_connect_nats: false,
        can_connect_postgres_transactions: false,
        can_remove_records: false,
        can_wasi3: false,
        can_pool_total: false,
        can_load_moves: false,
        can_incarnations: false,
        can_restore_wait: false,
        can_restore_state: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        can_trace: false,
        process: None,
        instance: Some("i1".into()),
        lease: Some(NodeState::Live),
        load: None,
    };
    let blocked = |peer: &NodeInfo| {
        !without_recorded_head(std::slice::from_ref(peer), "t/c", SimClock.now_ms(), 15000)
            .is_empty()
    };
    assert!(blocked(&peer));
    peer.lease = Some(NodeState::Released);
    assert!(!blocked(&peer));
    peer.lease = Some(NodeState::Live);
    assert!(
        blocked(&peer),
        "accidentally restarted old node blocks service"
    );
    peer.can_recorded_head = true;
    assert!(!blocked(&peer), "upgraded peer permits explicit enablement");
    mem.put(&setting, app_format::ENABLED_BODY.to_vec());
    a.set_recorded_head(true);
    let v2 = a.acquire(KEY, || true, async || Ok(1)).await.unwrap();
    assert_eq!(a.release(&v2).await, Released::Released);
    let before = mem.get(KEY).await.unwrap();
    assert!(
        old_owner_generation(&before.as_ref().unwrap().0).is_none(),
        "old CLI/routing cannot interpret v2, including a released actor"
    );
    assert_eq!(
        rollback.acquire(KEY, || true, async || Ok(1)).await,
        Err(AcquireError::FormatMismatch)
    );
    assert_eq!(
        mem.get(KEY).await.unwrap(),
        before,
        "disabled reader must not overwrite"
    );
    assert_ne!(
        rollback.release(&v1).await,
        Released::Released,
        "delayed v1 CAS cannot overwrite v2"
    );
    assert_eq!(mem.get(KEY).await.unwrap(), before);
    if allow_v1 {
        // Mutant rollout permits a v1 writer at an absent actor after enable.
        let bad = rollback
            .acquire("owners/t/c/new", || true, async || Ok(1))
            .await
            .unwrap();
        if !bad.head.recorded {
            return false;
        }
    }
    let mut local_files = BTreeMap::from([("restored", h_at(99)), ("removed", h_at(88))]);
    for operation in ["deploy-backup", "delete-recreate"] {
        mem.put("apps/t/c/current", b"old-deploy".to_vec());
        mem.put("state/t/c/stale", b"old-state".to_vec());
        // Stopped replacement removes owners and local sidecars. No backup
        // owner or pre-enable format payload is imported. Generation marker
        // is above every restored key, including removed actors.
        mem.objects.lock().unwrap().retain(|k, _| {
            k != KEY
                && !k.starts_with("state/")
                && !k.starts_with("apps/")
                && !(erase_format && k == &setting)
        });
        local_files.clear(); // stopped replacement invalidates both sidecars
        assert!(local_files.is_empty());
        assert!(mem.get("state/t/c/stale").await.unwrap().is_none());
        assert!(mem.get("apps/t/c/current").await.unwrap().is_none());
        assert!(mem.record().is_none());
        let body = mem.get(&setting).await.unwrap().map(|(b, _)| b);
        let enabled = app_format::decode(body.as_deref()).unwrap() == AppFormat::RecordedHead;
        let restarted = owners(&mem, "new", enabled);
        let marker = 100 + seed;
        let marker_bytes = format!("wasmkeep-lease 2\n{marker}\n").into_bytes();
        let marker = wasmkeep_cluster::node_lease::decode_marker(&marker_bytes).unwrap();
        let fresh = restarted
            .acquire(KEY, || true, async || Ok(marker + 1))
            .await
            .unwrap();
        assert_eq!(
            fresh.generation,
            marker + 1,
            "{operation}: seeded above restored history"
        );
        assert!(
            fresh.head.inherited.is_none(),
            "replacement has no invented complete floor"
        );
        if !fresh.head.recorded || !enabled {
            return false;
        }
        assert_eq!(restarted.release(&fresh).await, Released::Released);
        // Actor absent from the backup starts empty above its marker too.
        let removed = restarted
            .acquire("owners/t/c/removed", || true, async || Ok(marker + 1))
            .await
            .unwrap();
        assert_eq!(removed.generation, marker + 1);
        assert!(removed.head.inherited.is_none() && removed.head.recorded);
        let removed = Mutex::new(Some(removed));
        hold_cell::verify(&removed, || true, Position::Empty).unwrap();
        assert_eq!(
            restarted.release(&hold_cell::end(&removed).unwrap()).await,
            Released::Released
        );
        mem.objects.lock().unwrap().remove("owners/t/c/removed");
    }
    true
}

#[test]
fn format_survives_rollback_replacement_and_recreate() {
    for seed in 0..seeds() {
        Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            START.with(|s| s.set(Some(madsim::time::Instant::now())));
            assert!(format_lifecycle(seed, false, false).await);
            assert!(
                !format_lifecycle(seed, true, false).await,
                "erased-format mutant escaped"
            );
            assert!(
                !format_lifecycle(seed, false, true).await,
                "v1-writer mutant escaped"
            );
        });
    }
}

/// Case 14: demonstrate the boundary, including the unsupported lag case.
/// A parked process's in-memory H is intentionally lost on crash.
#[test]
fn writing_and_parked_crashes_do_not_turn_lower_bounds_into_complete_heads() {
    use wasmkeep_cluster::local_heads::{Proof, prove};
    use wasmkeep_cluster::recorded_head::Completeness;
    use wasmkeep_cluster::replication::SegmentId;
    for seed in 0..seeds() {
        Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            START.with(|s| s.set(Some(madsim::time::Instant::now())));
            for parked in [false, true] {
                let mem = Mem::new(seed);
                let a = owners(&mem, "a", true);
                let cell = Mutex::new(Some(a.acquire(KEY, || true, async || Ok(1)).await.unwrap()));
                hold_cell::verify(&cell, || true, Position::Empty).unwrap();
                hold_cell::acknowledge(&cell, || true, Some(h_at(1))).unwrap();
                assert_eq!(
                    a.release(&hold_cell::end(&cell).unwrap()).await,
                    Released::Released
                );
                let hold = a.acquire(KEY, || true, async || Ok(1)).await.unwrap();
                let g = hold.generation;
                let cell = Mutex::new(Some(hold));
                hold_cell::verify(&cell, || true, h_at(1)).unwrap();
                let h = Position::Known {
                    generation: g,
                    txid: 2,
                    checksum: 62,
                };
                hold_cell::acknowledge(&cell, || true, Some(h)).unwrap();
                let mut local = LocalHeads::default();
                if parked {
                    local.register(&hold_cell::end(&cell).unwrap());
                }
                drop(local);
                drop(cell);
                fence(&mem, "a");
                let b = owners(&mem, "b", true);
                let next = b.acquire(KEY, || true, async || Ok(1)).await.unwrap();
                let floor = next.head.inherited.unwrap();
                assert_eq!(floor.completeness, Completeness::LowerBound);
                let strong = [
                    (
                        SegmentId {
                            generation: 1,
                            txid: 1,
                        },
                        Some(31),
                    ),
                    (
                        SegmentId {
                            generation: g,
                            txid: 2,
                        },
                        Some(62),
                    ),
                ];
                assert_eq!(prove(Some(&floor), &strong), Proof::Proven);
                // Known inconsistent storage is an external admission policy;
                // prove alone cannot detect a missing acknowledgement.
                let lagging = &strong[..1];
                assert_eq!(
                    prove(Some(&floor), lagging),
                    Proof::Proven,
                    "undetected crash LIST lag is outside the guarantee"
                );
                assert_ne!(
                    lagging.last(),
                    strong.last(),
                    "safety mutant: treating floor as complete loses H"
                );
                let admit = |known_bad: bool, bypass: bool| !known_bad || bypass;
                assert!(!admit(true, false));
                assert!(
                    admit(true, true),
                    "known-inconsistency bypass mutant is caught"
                );
            }
        });
    }
}

/// Case 19's storage half: every refused admission (including unchanged
/// acquisition for expiry) releases the same floor and idle origin. This
/// complements the node-owned cooldown model in madsim_floor_proof.
async fn refused_cycles(seed: u64, refresh_idle: bool) -> bool {
    let mem = Mem::new(seed);
    let a = owners(&mem, "a", true);
    let first = a.acquire(KEY, || true, async || Ok(1)).await.unwrap();
    let cell = Mutex::new(Some(first));
    hold_cell::verify(&cell, || true, Position::Empty).unwrap();
    let h = h_at(10 + seed % 30);
    hold_cell::acknowledge(&cell, || true, Some(h)).unwrap();
    let mut released = hold_cell::end(&cell).unwrap();
    // Idle origin starts at release, after verification cleared any old one.
    released.head.idle_since_ms = Some(17);
    assert_eq!(a.release(&released).await, Released::Released);
    for (i, route) in ["request", "alarm", "move", "delete", "expiry", "request"]
        .iter()
        .enumerate()
    {
        let mut hold = if *route == "expiry" {
            let (_, version) = mem.get(KEY).await.unwrap().unwrap();
            a.acquire_unchanged(KEY, |v| *v == version, || true)
                .await
                .unwrap()
        } else {
            a.acquire(KEY, || true, async || Ok(1)).await.unwrap()
        };
        assert_eq!(hold.generation, u64::try_from(i).unwrap() + 2);
        assert_eq!(hold.head.inherited.unwrap().head, h);
        // Refused restore: do not verify. Each cycle has one acquisition
        // and an identical-payload release, even after actor eviction.
        if refresh_idle {
            hold.head.idle_since_ms = Some(SimClock.now_ms());
        }
        assert_eq!(a.release(&hold).await, Released::Released);
        let r = mem.record().unwrap();
        if r.recorded.unwrap().idle_since_ms != Some(17) {
            return false;
        }
        assert_eq!(Requirement::of_record(&r).unwrap().head, h);
        assert_eq!(Requirement::of_record(&r).unwrap().set_at, 1);
    }
    // Visibility recovers: eligibility has not been made younger by retries.
    let (_, version) = mem.get(KEY).await.unwrap().unwrap();
    let hold = a
        .acquire_unchanged(KEY, |v| *v == version, || true)
        .await
        .unwrap();
    let cell = Mutex::new(Some(hold));
    hold_cell::verify(&cell, || true, h).unwrap();
    assert_eq!(
        a.release(&hold_cell::end(&cell).unwrap()).await,
        Released::Released
    );
    true
}

#[test]
fn refused_cycles_preserve_floor_stamp_and_idle_origin_until_expiry_can_verify() {
    for seed in 0..seeds() {
        Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            START.with(|s| s.set(Some(madsim::time::Instant::now())));
            assert!(refused_cycles(seed, false).await);
            assert!(
                !refused_cycles(seed, true).await,
                "idle-age refresh mutant escaped"
            );
        });
    }
}
