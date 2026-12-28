//! Reading an actor's history while its owner is only suspected dead (ADR
//! 0007, amendment of 2026-12-24), under madsim: the real planner and the
//! real rule for what an early object may stand in for
//! (`wasmkeep_cluster::early_reads`), over a bucket whose requests take a
//! while and whose uploads may land long after their owner died. The early listing
//! is the server's: the snapshots, then the segments from the newest of them on.
//!
//! One actor. Its owner uploads a segment per event, snapshots now and then
//! and collects what the snapshot covers. A survivor suspects it, lists,
//! plans and reads early; much later it takes the actor, lists again, plans
//! again, and reads what the early objects do not give. Who may take the
//! actor is not modelled here (`madsim_node_lease.rs` is): the generations
//! simply follow each other. Drawn per seed:
//!
//! - the owner died, its last upload landing late: before the early listing,
//!   between the two, or after the second;
//! - it is alive, writes on, and lets the actor go later;
//! - another node takes the actor first, writes, and lets it go;
//! - an object is written again under its key between the two listings, with
//!   another body (an app's state written anew by an operator's command) or
//!   with the same one, in a bucket that names an object by its bytes or one
//!   that names each write: the same bytes may then differ by their date only.
//!
//! Checked: the restore applies the bytes that the bucket held as the second
//! listing was made, for the chain that listing gives, and every acknowledged
//! event is in it. Broken variants must be caught: an early object used
//! though the listings differ on it, and the early plan used in place of the
//! new one.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::Mutex;
use std::time::Duration;

use madsim::runtime::Runtime;
use madsim::time::sleep;
use wasmkeep_cluster::early_reads::{EarlyObjects, Shown};
use wasmkeep_cluster::listing::likely_start;
use wasmkeep_cluster::replication::{
    EMPTY, Listing, Plan, Segment, SegmentId, plan_restore, segment_key, snapshot_key,
};
use wasmkeep_sim::rng::Rng;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    Correct,
    /// An early object is used whatever the second listing says of it.
    NotCompared,
    /// The early plan is restored, not the one made after the acquisition.
    EarlyPlan,
}

/// What a segment or a snapshot holds: the events applied, and how many
/// times the object was written anew.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Body {
    events: Vec<u64>,
    written_anew: u32,
}

#[derive(Debug, Clone)]
struct Object {
    body: Body,
    shown: Shown,
}

type Objects = BTreeMap<String, Object>;

/// The bucket. A request takes effect somewhere within its time.
struct Bucket {
    /// Its `ETag` is the bytes', not the write's.
    by_content: bool,
    objects: Mutex<Objects>,
    rng: Mutex<Rng>,
    written: Mutex<u64>,
    start: madsim::time::Instant,
}

impl Bucket {
    async fn pause(&self) {
        let ms = self.rng.lock().unwrap().below(20);
        sleep(Duration::from_millis(ms)).await;
    }

    fn store(&self, key: &str, body: Body) {
        let mut n = self.written.lock().unwrap();
        *n += 1;
        let shown = Shown {
            size: 1_000 + body.events.len() as u64,
            // To the second, as buckets say it: two writes can share it.
            modified_ms: i64::try_from(self.start.elapsed().as_secs() * 1_000).unwrap(),
            etag: Some(if self.by_content {
                format!("{body:?}")
            } else {
                format!("e{n}")
            }),
        };
        let mut objects = self.objects.lock().unwrap();
        objects.insert(key.to_owned(), Object { body, shown });
    }

    /// Create-only, as every upload of a history is.
    async fn create(&self, key: &str, body: Body) -> bool {
        self.pause().await;
        if self.objects.lock().unwrap().contains_key(key) {
            return false;
        }
        self.store(key, body);
        self.pause().await;
        true
    }

    async fn list(&self) -> Objects {
        self.pause().await;
        let all = self.objects.lock().unwrap().clone();
        self.pause().await;
        all
    }

    async fn get(&self, key: &str) -> Option<Body> {
        self.pause().await;
        let found = self.objects.lock().unwrap().get(key).cloned();
        self.pause().await;
        found.map(|o| o.body)
    }

    async fn delete(&self, key: &str) {
        self.pause().await;
        self.objects.lock().unwrap().remove(key);
    }
}

fn plan_of(listed: &Objects) -> Plan {
    plan_restore(&Listing::from_keys(listed.keys().map(String::as_str))).unwrap()
}

/// The keys of `plan`, in the order they are applied.
fn keys_of(plan: &Plan, listed: &Objects) -> Vec<String> {
    let wals: HashMap<SegmentId, &String> = listed
        .keys()
        .filter_map(|k| {
            let listing = Listing::from_keys([k.as_str()]);
            listing.segments.first().map(|s| (s.id, k))
        })
        .collect();
    let snapshot = plan.snapshot.map(snapshot_key);
    let segments = plan.segments.iter().map(|id| wals[id].clone());
    snapshot.into_iter().chain(segments).collect()
}

/// An owner at `generation`, from what `events` it restored at `head`.
struct Owner {
    bucket: Rc<Bucket>,
    generation: u64,
    head: SegmentId,
    events: Vec<u64>,
}

impl Owner {
    /// One event: its key and segment.
    fn event(&mut self, id: u64) -> (String, Body) {
        let at = SegmentId {
            generation: self.generation,
            txid: self.head.txid + 1,
        };
        let key = segment_key(&Segment {
            id: at,
            parent_generation: self.head.generation,
        });
        self.head = at;
        self.events.push(id);
        let body = Body {
            events: vec![id],
            written_anew: 0,
        };
        (key, body)
    }

    /// Writes `n` events, each acknowledged once it is in the bucket.
    async fn write(&mut self, n: u64, next: &Mutex<u64>, acknowledged: &Mutex<BTreeSet<u64>>) {
        for _ in 0..n {
            let id = {
                let mut next = next.lock().unwrap();
                *next += 1;
                *next
            };
            let (key, body) = self.event(id);
            assert!(self.bucket.create(&key, body).await);
            acknowledged.lock().unwrap().insert(id);
            if self.head.txid.is_multiple_of(7) {
                self.snapshot().await;
            }
        }
    }

    /// A snapshot at the head, then the collection of what is below it.
    async fn snapshot(&self) {
        let body = Body {
            events: self.events.clone(),
            written_anew: 0,
        };
        self.bucket.create(&snapshot_key(self.head), body).await;
        let old: Vec<String> = {
            let objects = self.bucket.objects.lock().unwrap();
            let below = |k: &&String| {
                let listing = Listing::from_keys([k.as_str()]);
                let segment = listing.segments.first().map(|s| s.id.txid);
                let snapshot = listing.snapshots.first().map(|s| s.txid);
                segment.or(snapshot).is_some_and(|t| t < self.head.txid)
            };
            objects.keys().filter(below).cloned().collect()
        };
        for key in old {
            self.bucket.delete(&key).await;
        }
    }
}

#[derive(Debug, Default, Clone)]
struct Outcome {
    problem: Option<String>,
    used: u64,
    /// Read early and not used: gone, on no chain, or written anew.
    dropped: u64,
    written_anew: bool,
    /// So that the two listings differ on it by the date alone.
    by_date_only: bool,
    /// The dead owner's last upload is in the second listing, not in the
    /// first.
    late_in_second: bool,
    late_after_second: bool,
    other_first: bool,
    alive: bool,
}

fn simulate(seed: u64, variant: Variant) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let mut rng = Rng::new(seed ^ 0xea51);
        let bucket = Rc::new(Bucket {
            objects: Mutex::default(),
            by_content: rng.chance(50),
            rng: Mutex::new(Rng::new(seed ^ 0xb0c)),
            written: Mutex::new(0),
            start: madsim::time::Instant::now(),
        });
        let mut out = Outcome::default();
        let next = Mutex::new(0);
        let acknowledged = Mutex::new(BTreeSet::new());
        let mut owner = Owner {
            bucket: Rc::clone(&bucket),
            generation: 1,
            head: EMPTY,
            events: Vec::new(),
        };
        owner.write(3 + rng.below(20), &next, &acknowledged).await;

        // Dead, its last upload on its way for a while yet; or alive.
        out.alive = rng.chance(30);
        let late = (!out.alive).then(|| {
            let id = 1_000_000;
            let (key, body) = owner.event(id);
            let bucket = Rc::clone(&bucket);
            let wait = rng.below(3_000);
            let landing = madsim::task::spawn_local(async move {
                sleep(Duration::from_millis(wait)).await;
                bucket.create(&key, body).await
            });
            (id, landing)
        });

        // The survivor suspects it: a listing, a plan, and its objects.
        sleep(Duration::from_millis(rng.below(200))).await;
        let reader = Rc::clone(&bucket);
        // Now and then it is cut short.
        let most = if rng.chance(30) { rng.below(8) } else { 1_000 };
        let reading = madsim::task::spawn_local(async move {
            // As the server guesses what the restore will need: the snapshots, and
            // then what follows the newest.
            let mut listed = reader.list().await;
            listed.retain(|key, _| key.starts_with("snapshot/"));
            let snapshots: Vec<&str> = listed.keys().map(String::as_str).collect();
            let from = likely_start(&snapshots).unwrap_or_default();
            let after = reader.list().await.into_iter();
            listed.extend(after.filter(|(key, _)| key.starts_with("wal/") && *key > from));
            // A snapshot that landed between the two may leave no chain: then nothing
            // is read early.
            let keys = Listing::from_keys(listed.keys().map(String::as_str));
            let plan = plan_restore(&keys).unwrap_or_default();
            let mut early = EarlyObjects::new();
            let mut keys = keys_of(&plan, &listed);
            if !plan.segments.is_empty() {
                keys.pop();
            }
            for (n, key) in (0..).zip(keys) {
                if n >= most {
                    break;
                }
                // Collected meanwhile: not there any more.
                if let Some(body) = reader.get(&key).await {
                    early.insert(key.clone(), listed[&key].shown.clone(), body);
                }
            }
            (listed, plan, early)
        });

        let mut generation = 1;
        if out.alive {
            // It writes on, beside the reads, then lets the actor go.
            owner.write(rng.below(25), &next, &acknowledged).await;
        }
        let (early_listing, early_plan, mut early) = reading.await.unwrap();
        out.other_first = rng.chance(30);
        if out.other_first {
            sleep(Duration::from_millis(rng.below(1_500))).await;
            let listed = bucket.list().await;
            let plan = plan_of(&listed);
            let events = keys_of(&plan, &listed)
                .iter()
                .flat_map(|key| listed[key].body.events.clone())
                .collect();
            generation += 1;
            let mut other = Owner {
                bucket: Rc::clone(&bucket),
                generation,
                head: plan.head(),
                events,
            };
            other.write(1 + rng.below(12), &next, &acknowledged).await;
        }
        // Some object is written anew, before the actor is taken.
        out.written_anew = rng.chance(30);
        if out.written_anew {
            sleep(Duration::from_millis(rng.below(3_000))).await;
            let keys: Vec<String> = bucket.objects.lock().unwrap().keys().cloned().collect();
            let key = &keys[usize::try_from(rng.below(keys.len() as u64)).unwrap()];
            let mut body = bucket.objects.lock().unwrap()[key].body.clone();
            let before = bucket.objects.lock().unwrap()[key].shown.clone();
            let same = rng.chance(50);
            body.written_anew += u32::from(!same);
            bucket.store(key, body);
            let now = &bucket.objects.lock().unwrap()[key].shown;
            out.by_date_only = now.etag == before.etag && *now != before;
        }
        sleep(Duration::from_millis(rng.below(3_000))).await;

        // The actor is taken: a listing, a new plan, and its objects, those
        // read early standing in where the rule lets them.
        let listed = bucket.list().await;
        let plan = plan_of(&listed);
        let (from, restored) = if variant == Variant::EarlyPlan {
            (&early_listing, &early_plan)
        } else {
            (&listed, &plan)
        };
        // The last segment of a chain is read, whatever was read early.
        let last = keys_of(restored, from).pop();
        if let Some(last) = last.filter(|_| !restored.segments.is_empty()) {
            early.leave(&last);
        }
        let mut applied = Vec::new();
        for key in keys_of(restored, from) {
            let now = if variant == Variant::NotCompared {
                early_listing.get(&key).map(|o| &o.shown)
            } else {
                Some(&from[&key].shown)
            };
            let body = match now.and_then(|now| early.take(&key, now)) {
                Some(body) => {
                    out.used += 1;
                    body
                }
                None => match bucket.get(&key).await {
                    Some(body) => body,
                    None => {
                        out.problem = Some(format!("{key} is gone"));
                        return out;
                    }
                },
            };
            applied.push((key, body));
        }
        out.dropped = early.len() as u64;

        // The bytes the bucket held, for the chain of that listing.
        let held: Vec<(String, Body)> = keys_of(&plan, &listed)
            .into_iter()
            .map(|key| (key.clone(), listed[&key].body.clone()))
            .collect();
        if applied != held {
            out.problem = Some(format!("applied {applied:?}, the bucket held {held:?}"));
        }
        let events: BTreeSet<u64> = applied
            .iter()
            .flat_map(|(_, b)| b.events.iter().copied())
            .collect();
        let lost: Vec<u64> = acknowledged
            .lock()
            .unwrap()
            .difference(&events)
            .copied()
            .collect();
        if !lost.is_empty() {
            out.problem = Some(format!("acknowledged, and not restored: {lost:?}"));
        }
        if let Some((id, landing)) = late {
            let shows = |l: &Objects| l.values().any(|o| o.body.events.contains(&id));
            out.late_in_second = shows(&listed) && !shows(&early_listing);
            out.late_after_second = !shows(&listed);
            landing.await.unwrap();
        }
        out
    })
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

#[test]
fn objects_read_early_never_change_what_is_restored() {
    let (mut used, mut dropped) = (0, 0);
    let mut date = 0u64;
    let (mut anew, mut second, mut after, mut other, mut alive) = (0u64, 0u64, 0u64, 0u64, 0u64);
    for seed in 0..seeds() {
        let o = simulate(seed, Variant::Correct);
        if let Some(why) = o.problem {
            panic!("seed {seed}: {why}");
        }
        used += o.used;
        dropped += o.dropped;
        anew += u64::from(o.written_anew);
        date += u64::from(o.by_date_only);
        second += u64::from(o.late_in_second);
        after += u64::from(o.late_after_second);
        other += u64::from(o.other_first);
        alive += u64::from(o.alive);
    }
    eprintln!(
        "{} seeds: {used} objects read early used, {dropped} dropped; {anew} runs with an \
         object written anew ({date} of them told by the date alone), {second} with an upload between the listings, {after} with one \
         after both, {other} with another node first, {alive} with the owner alive",
        seeds()
    );
    let floor = (seeds() / 20).max(1);
    assert!(used >= seeds(), "{used} used");
    assert!(dropped >= floor, "{dropped} dropped");
    for (what, n) in [
        ("written anew", anew),
        ("told by the date alone", date),
        ("an upload between the listings", second),
        ("an upload after both", after),
        ("another node first", other),
        ("the owner alive", alive),
    ] {
        assert!(n >= floor, "{what}: {n}, want {floor}");
    }
}

#[test]
fn an_object_used_uncompared_and_the_early_plan_are_caught() {
    for variant in [Variant::NotCompared, Variant::EarlyPlan] {
        let caught = (0..seeds().max(200)).find(|&s| simulate(s, variant).problem.is_some());
        eprintln!("{variant:?}: caught by {caught:?}");
        assert!(caught.is_some(), "{variant:?} was never caught");
    }
}
