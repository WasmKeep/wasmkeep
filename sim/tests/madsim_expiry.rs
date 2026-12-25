//! Idle expiry racing wakes and alarms ([ADR 0028], section 4), under
//! madsim: three nodes with skewed clocks, one bucket that applies one
//! request in 25 late and answers another in 25 only after its client gave
//! up, three actors of one class.
//!
//! Each node runs the simulations' shared node (`wasmkeep_sim::node`, the
//! server's rules). Now and then it wakes an actor as an event does: an
//! ordinary acquisition, a few events that run its code (each acknowledged
//! only while the hold may act), sometimes setting or clearing its alarm
//! (in the actor's database, then in the alarm index, best effort), then a
//! release, as a hibernation. Now and then it runs an expiry pass as the
//! collecting node does: a window of two records of `owners/` (versions and
//! last-modified times) from the node's cursor, a part of `alarms/` (one
//! entry, from where the node's previous pass stopped, wrapping: the
//! server reads a bounded part a pass, #479), the due records of the
//! window (`wasmkeep_cluster::expiry::due`), one
//! visited a pass, in key order, the cursor moved on as the server moves it
//! (`wasmkeep_cluster::expiry::next_cursor`), and for each, after a pause (the
//! job waits in the actor's mailbox), the expiry's own acquisition
//! (`Owners::acquire_unchanged`: released, and the version listed), a
//! check of the restored database for an alarm, and the delete, recorded
//! only if the hold may still act. Every node runs passes, not only the
//! lowest id: the rules must hold whoever collects.
//!
//! Checked: no actor is expired while active (an event of an earlier
//! generation acknowledged less than the limit, less the clocks' skew,
//! before the expiry acquired it: a wake lost), and none whose database
//! holds an alarm. The correct run must expire actors and must see
//! expiries refused because the record changed since the listing, and
//! expiries kept by the restored database's alarm (the index part read
//! missed it). Three broken variants must be caught on some seed: an
//! expiry that acquires as an event does (ignoring the listing), one that
//! ignores alarms, and one that trusts the part of the index it read and
//! skips the restored database's alarm.
//!
//! `an_alarm_set_during_a_pass_keeps_the_actor` scripts the race: an event
//! sets the alarm after the pass listed the record and the index, before
//! the expiry acquires. The record changed, so the acquisition is refused;
//! and once the index entry is lost, the restored database keeps it.
//!
//! With idle passes on (ADR 0042, section 3), a node also remembers each
//! release of a hold that ran events (the version the release wrote) and,
//! a while later, takes the record again with the same acquisition
//! (`acquire_unchanged` on that version), as the server's idle pass does.
//! A pass and an expiry then race for one record: checked, no two
//! acquisitions succeed on the same version of one record (the version
//! decides), and some seed has both try the same version. A broken pass
//! that acquires as an event does is caught taking a version an expiry
//! already took. `a_pass_keeps_the_idle_origin_on_a_version_2_record`
//! scripts the version 2 case: the pass's rewrites carry the idle origin,
//! so the expiry still judges by the release.
//!
//! [ADR 0028]: ../../docs/adr/0028-actors-that-end.md
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::expiry::{Listed, candidates, due, next_cursor, surely_idle_ms};
use wasmkeep_cluster::lease::{Bucket as _, Clock, LeaseConfig};
use wasmkeep_cluster::node_lease::{AcquireError, OwnerRecord, Owners, Released};
use wasmkeep_sim::driver::{Env, SkewedClock};
use wasmkeep_sim::node::{Breaks, LeaseNode, NodeBuckets, NodeSetup};
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node_with, reset_modified};

const OWNERS: &str = "owners/t/c/";
const ALARMS: &str = "alarms/";
const NODES: &str = "nodes/";
const EPOCH_MS: u64 = 1_000_000;
const ATTEMPT_MS: u64 = 300;
/// The class's limit.
const IDLE_MS: u64 = 1_500;
/// An idle pass's delay after the release (the retention window and the
/// skew bound, scaled down).
const PASS_DELAY_MS: u64 = 400;
/// Actors: the first is woken often, the others seldom.
const ACTORS: [&str; 3] = ["a0", "a1", "a2"];
/// Entries of the alarm index a pass reads, at most (the server's
/// `ALARM_PAGES_PER_PASS` pages, scaled down): fewer than the actors.
const ALARM_PART: usize = 1;

/// ttl 1 s, grace 500 ms, safety 200 ms: tolerates 350 ms of skew.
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

/// What the expiry does wrong, for the broken variants.
#[derive(Debug, Clone, Copy, Default)]
struct Wrong {
    /// It acquires as an event does, whatever the listing showed.
    plain_acquire: bool,
    /// It skips the alarm listing and the restored database's alarm.
    ignore_alarms: bool,
    /// It takes the part of the alarm index it read as complete and skips
    /// the restored database's alarm.
    trust_index: bool,
    /// Not a fault: nodes also run idle passes (ADR 0042).
    idle_passes: bool,
    /// The idle pass acquires as an event does, whatever its release
    /// wrote.
    pass_plain: bool,
}

/// An acquisition that took a record on the version it was given: by an
/// expiry (the version listed) or an idle pass (the version its release
/// wrote).
#[derive(Debug, Clone)]
#[allow(dead_code)] // read in failure messages
struct Take {
    actor: String,
    version: String,
    generation: u64,
    by: &'static str,
}

/// An idle pass a node remembers: the actor, the version its release
/// wrote, when it is due (global ms).
struct Due {
    name: String,
    version: String,
    due_ms: u64,
}

/// An event that ran the actor's code, acknowledged while its hold could
/// act (global ms).
#[derive(Debug, Clone, Copy)]
struct Act {
    generation: u64,
    at_ms: u64,
}

/// An expiry recorded: the actor, the hold's generation, when its
/// acquisition returned (global ms), and whether the database it deleted
/// held an alarm.
#[derive(Debug, Clone)]
struct Expiry {
    actor: String,
    generation: u64,
    acquired_ms: u64,
    alarm: bool,
}

#[derive(Default)]
struct Shared {
    acts: HashMap<String, Vec<Act>>,
    /// Each actor's database as its holders acknowledged it: whether an
    /// alarm is set.
    alarm: HashMap<String, bool>,
    expiries: Vec<Expiry>,
    /// Expiries whose acquisition found the record changed since the listing.
    changed: u64,
    /// Expiries that found an alarm in the restored database and kept the
    /// actor.
    kept_for_alarm: u64,
    /// Every acquisition on a given version that succeeded.
    takes: Vec<Take>,
    /// Versions of one record an expiry or an idle pass tried:
    /// (actor, version) -> (an expiry tried, a pass tried).
    tried: HashMap<(String, String), (bool, bool)>,
    /// Idle passes that took their record, and that found it changed.
    passes: u64,
    passes_changed: u64,
}

impl Shared {
    fn tried(&mut self, actor: &str, version: &str, by: &'static str) {
        let e = self
            .tried
            .entry((actor.to_owned(), version.to_owned()))
            .or_default();
        if by == "expiry" {
            e.0 = true;
        } else {
            e.1 = true;
        }
    }
}

/// Two acquisitions that succeeded on the same version of one record.
fn taken_twice(s: &Shared) -> Option<(Take, Take)> {
    s.takes.iter().enumerate().find_map(|(i, a)| {
        s.takes[i + 1..]
            .iter()
            .find(|b| b.actor == a.actor && b.version == a.version)
            .map(|b| (a.clone(), b.clone()))
    })
}

/// An expiry of an actor active within the limit, by the time of the run and no
/// clock: the event and the expiry.
fn active_expired(s: &Shared) -> Option<(Act, Expiry)> {
    s.expiries.iter().find_map(|e| {
        s.acts.get(&e.actor)?.iter().find_map(|a| {
            (a.generation < e.generation && a.at_ms + IDLE_MS > e.acquired_ms)
                .then(|| (*a, e.clone()))
        })
    })
}

/// One node's lives: a process starts, then wakes actors and runs expiry
/// passes until its lease is lost; the next one starts.
async fn run_node(
    i: u32,
    env: SimEnv,
    skew_ms: i64,
    seed: u64,
    wrong: Wrong,
    shared: Arc<Mutex<Shared>>,
) {
    let id = format!("n{i}");
    let mut rng = Rng::new(seed);
    loop {
        let instance = format!("{:08x}", madsim::rand::random::<u32>());
        let clock = SkewedClock {
            global: move || env.now(),
            skew_ms,
        };
        let setup = NodeSetup {
            id: id.clone(),
            peers: (1..=3u32)
                .filter(|&p| p != i)
                .map(|p| format!("n{p}"))
                .collect(),
            nodes_prefix: NODES.to_owned(),
            config: config(),
            attempt_ms: ATTEMPT_MS,
            breaks: Breaks::default(),
        };
        let buckets = NodeBuckets {
            lease: EpBucket::connect().await,
            task_records: EpBucket::connect().await,
            peers: EpBucket::connect().await,
            records: EpBucket::connect().await,
        };
        let Some((node, task)) =
            LeaseNode::try_start(setup, &instance, clock, buckets, Vec::new(), &env).await
        else {
            // The start found this instance's own lease ended: the
            // process exits, and the next one has a new instance.
            sleep(Duration::from_millis(200)).await;
            continue;
        };
        let node = Rc::new(node);
        madsim::task::spawn_local(task.run(env));
        let client = EpBucket::connect().await;
        // In memory: lost with the process.
        let mut queue: Vec<Due> = Vec::new();
        let mut cursor: Option<String> = None;
        let mut alarms_from: Option<String> = None;
        while !node.lost() {
            match rng.below(100) {
                0..=39 => {
                    // a0 three times as often as each of the others.
                    let k = match rng.below(5) {
                        0..=2 => 0,
                        n => usize::try_from(n).unwrap() - 2,
                    };
                    let due = wake(&node, &client, ACTORS[k], env, &mut rng, &shared).await;
                    if wrong.idle_passes {
                        queue.extend(due);
                    }
                }
                40..=54 => {
                    let pass = Pass { clock, env, wrong };
                    let cursors = (&mut cursor, &mut alarms_from);
                    expiry_pass(&node, &client, pass, cursors, &mut rng, &shared).await;
                }
                55..=64 if wrong.idle_passes => {
                    idle_passes(&node, env, &mut rng, wrong, &mut queue, &shared).await;
                }
                _ => {}
            }
            sleep(Duration::from_millis(50 + rng.below(400))).await;
        }
        sleep(Duration::from_millis(200 + rng.below(800))).await;
    }
}

/// An event wakes actor `name`: acquired, a few events, maybe its alarm set
/// or cleared, then released (a hibernation). Returns the idle pass its
/// release leaves, if an event ran and the release landed with its version.
async fn wake(
    node: &LeaseNode<EpBucket, SkewedClock<impl Fn() -> u64 + Copy>>,
    client: &EpBucket,
    name: &str,
    env: SimEnv,
    rng: &mut Rng,
    shared: &Mutex<Shared>,
) -> Option<Due> {
    let Ok(h) = node.acquire(&format!("{OWNERS}{name}"), 1).await else {
        return None; // held elsewhere, or no answer: the event is forwarded or refused
    };
    let mut ran = false;
    for _ in 0..=rng.below(3) {
        if !node.may_act(&h) {
            break;
        }
        sleep(Duration::from_millis(10 + rng.below(40))).await;
        if !node.may_act(&h) {
            break;
        }
        let at_ms = env.now();
        ran = true;
        shared
            .lock()
            .unwrap()
            .acts
            .entry(name.to_owned())
            .or_default()
            .push(Act {
                generation: h.generation,
                at_ms,
            });
        if rng.chance(30) {
            // The alarm, in the database, then the index (best effort: an
            // entry may be missing, the database is what counts).
            let set = rng.chance(50);
            sleep(Duration::from_millis(5 + rng.below(20))).await;
            if node.may_act(&h) {
                shared.lock().unwrap().alarm.insert(name.to_owned(), set);
                let key = format!("{ALARMS}{name}");
                let _ = if set {
                    client.put(&key, b"x".to_vec()).await
                } else {
                    client.delete(&key).await
                };
            }
        }
    }
    match node.release_written(&h).await {
        Some((Released::Released, Some(version))) if ran => Some(Due {
            name: name.to_owned(),
            version: version.0,
            due_ms: env.now() + PASS_DELAY_MS,
        }),
        _ => None,
    }
}

/// The idle passes due on this node: each one's job waits in the actor's
/// mailbox a while, then takes the record only on the version its release
/// wrote, deletes (a pause), and releases.
async fn idle_passes(
    node: &LeaseNode<EpBucket, SkewedClock<impl Fn() -> u64 + Copy>>,
    env: SimEnv,
    rng: &mut Rng,
    wrong: Wrong,
    queue: &mut Vec<Due>,
    shared: &Mutex<Shared>,
) {
    let now = env.now();
    let (due, later): (Vec<Due>, Vec<Due>) = queue.drain(..).partition(|d| d.due_ms <= now);
    *queue = later;
    for d in due {
        sleep(Duration::from_millis(rng.below(300))).await;
        let key = format!("{OWNERS}{}", d.name);
        shared.lock().unwrap().tried(&d.name, &d.version, "pass");
        let acquired = if wrong.pass_plain {
            node.acquire(&key, 1).await
        } else {
            node.acquire_unchanged(&key, &d.version).await
        };
        let h = match acquired {
            Ok(h) => h,
            Err(AcquireError::Changed) => {
                shared.lock().unwrap().passes_changed += 1;
                continue;
            }
            Err(_) => continue,
        };
        {
            let mut s = shared.lock().unwrap();
            s.passes += 1;
            s.takes.push(Take {
                actor: d.name.clone(),
                version: d.version.clone(),
                generation: h.generation,
                by: "pass",
            });
        }
        // The listing and the deletes.
        sleep(Duration::from_millis(10 + rng.below(40))).await;
        let _ = node.release(&h).await;
    }
}

/// Records an expiry pass lists, from its cursor: a window of two of the
/// three actors, so passes take the class over cycles (ADR 0054, section
/// 6).
const WINDOW: usize = 2;

/// Expiries a pass starts, at most: fewer than a window may hold, so some
/// passes are cut short and go on from the last actor they visited.
const PER_PASS: usize = 1;

/// What an expiry pass runs with.
struct Pass<C> {
    clock: C,
    env: SimEnv,
    wrong: Wrong,
}

/// The part of the alarm index a pass reads: at most [`ALARM_PART`]
/// entries after `from`, and where the next pass starts (`None`: the
/// index's end was reached).
fn alarm_part(mut names: Vec<String>, from: Option<&str>) -> (BTreeSet<String>, Option<String>) {
    names.sort();
    names.retain(|n| from.is_none_or(|f| n.as_str() > f));
    let next = (names.len() > ALARM_PART).then(|| names[ALARM_PART - 1].clone());
    names.truncate(ALARM_PART);
    (names.into_iter().collect(), next)
}

/// An expiry pass: the listings, a window of the records from `cursor`,
/// a part of the alarm index from `alarms_from`, its due records in key
/// order, then each one's expiry, and the cursors moved on as the server
/// moves them (`next_cursor`).
async fn expiry_pass<F: Fn() -> u64 + Copy>(
    node: &LeaseNode<EpBucket, SkewedClock<F>>,
    client: &EpBucket,
    pass: Pass<SkewedClock<F>>,
    (cursor, alarms_from): (&mut Option<String>, &mut Option<String>),
    rng: &mut Rng,
    shared: &Mutex<Shared>,
) {
    let Pass { clock, env, wrong } = pass;
    let Ok(owners) = client.list_versions(OWNERS).await else {
        return;
    };
    let alarmed: BTreeSet<String> = if wrong.ignore_alarms {
        BTreeSet::new()
    } else {
        let Ok(alarms) = client.list_versions(ALARMS).await else {
            return;
        };
        let names = alarms
            .into_iter()
            .filter_map(|(k, _, _)| k.strip_prefix(ALARMS).map(str::to_owned))
            .collect();
        let (part, next) = alarm_part(names, alarms_from.as_deref());
        *alarms_from = next;
        part
    };
    let mut listed: Vec<Listed> = owners
        .into_iter()
        .filter_map(|(k, version, modified_ms)| {
            Some(Listed {
                name: k.strip_prefix(OWNERS)?.to_owned(),
                // A bucket lists whole seconds.
                modified_ms: modified_ms / 1_000 * 1_000,
                version,
                idle_since_ms: None,
            })
        })
        .filter(|l| cursor.as_ref().is_none_or(|c| &l.name > c))
        .collect();
    listed.sort_by(|a, b| a.name.cmp(&b.name));
    // The window, and where it stopped if not at the class's end.
    let listed_to = (listed.len() > WINDOW).then(|| listed[WINDOW - 1].name.clone());
    listed.truncate(WINDOW);
    // The listing's times are the bucket's (since the start); this node's
    // clock is skewed.
    let now = clock.now_ms().saturating_sub(EPOCH_MS);
    let limit = surely_idle_ms(IDLE_MS, config().max_skew_ms());
    let due = due(listed, &alarmed, |_| false, now, limit);
    let cut = due.len() > PER_PASS;
    let chosen: Vec<Listed> = due.into_iter().take(PER_PASS).collect();
    let from = cursor.take();
    *cursor = next_cursor(from, listed_to, chosen.last().map(|l| l.name.clone()), cut);
    for c in chosen {
        // The job waits in the actor's mailbox a while.
        sleep(Duration::from_millis(rng.below(300))).await;
        let key = format!("{OWNERS}{}", c.name);
        shared.lock().unwrap().tried(&c.name, &c.version, "expiry");
        let acquired = if wrong.plain_acquire {
            node.acquire(&key, 1).await
        } else {
            node.acquire_unchanged(&key, &c.version).await
        };
        let h = match acquired {
            Ok(h) => h,
            Err(AcquireError::Changed) => {
                shared.lock().unwrap().changed += 1;
                continue;
            }
            Err(_) => continue,
        };
        let acquired_ms = env.now();
        shared.lock().unwrap().takes.push(Take {
            actor: c.name.clone(),
            version: c.version.clone(),
            generation: h.generation,
            by: "expiry",
        });
        // The restored database: an alarm keeps the actor.
        let alarm = shared
            .lock()
            .unwrap()
            .alarm
            .get(&c.name)
            .copied()
            .unwrap_or(false);
        if alarm && !wrong.ignore_alarms && !wrong.trust_index {
            shared.lock().unwrap().kept_for_alarm += 1;
            let _ = node.release(&h).await;
            continue;
        }
        // The reset uploaded, recorded only while the hold may act.
        sleep(Duration::from_millis(10 + rng.below(40))).await;
        if node.may_act(&h) {
            let mut s = shared.lock().unwrap();
            s.expiries.push(Expiry {
                actor: c.name.clone(),
                generation: h.generation,
                acquired_ms,
                alarm,
            });
            s.alarm.insert(c.name.clone(), false);
        }
        let _ = node.release(&h).await;
    }
}

struct Outcome {
    active_expired: Option<(Act, Expiry)>,
    alarmed_expired: Option<Expiry>,
    taken_twice: Option<(Take, Take)>,
    expiries: u64,
    changed: u64,
    kept_for_alarm: u64,
    passes: u64,
    passes_changed: u64,
    /// Versions both an expiry and a pass tried.
    contested: u64,
}

fn simulate(seed: u64, wrong: Wrong, duration: Duration) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let shared = Arc::new(Mutex::new(Shared::default()));
    let out = Arc::clone(&shared);
    rt.block_on(async move {
        let _timestamps = reset_modified();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0x0E1D_1E57);
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init({
                let store = Store::default();
                move || {
                    bucket_node_with(
                        Arc::clone(&store),
                        bucket::Faults {
                            slow_one_in: 25,
                            late_reply_one_in: 25,
                        },
                    )
                }
            })
            .build();
        let max_skew = config().max_skew_ms();
        for i in 1..=3u32 {
            let skew_ms = i64::try_from(rng.below(max_skew * 2 + 1)).unwrap()
                - i64::try_from(max_skew).unwrap();
            let shared = Arc::clone(&shared);
            let node_seed = seed ^ (u64::from(i) << 40);
            handle
                .create_node()
                .name(format!("n{i}"))
                .ip(format!("10.0.1.{i}").parse().unwrap())
                .init(move || run_node(i, env, skew_ms, node_seed, wrong, Arc::clone(&shared)))
                .build();
        }
        sleep(duration).await;
    });
    let s = out.lock().unwrap();
    Outcome {
        active_expired: active_expired(&s),
        alarmed_expired: s.expiries.iter().find(|e| e.alarm).cloned(),
        taken_twice: taken_twice(&s),
        expiries: s.expiries.len() as u64,
        changed: s.changed,
        kept_for_alarm: s.kept_for_alarm,
        passes: s.passes,
        passes_changed: s.passes_changed,
        contested: s.tried.values().filter(|(e, p)| *e && *p).count() as u64,
    }
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

#[test]
fn an_expiry_never_loses_a_wake_nor_an_alarm() {
    let (mut expiries, mut changed, mut kept) = (0, 0, 0);
    for seed in 0..seeds() {
        let o = simulate(seed, Wrong::default(), Duration::from_secs(20));
        if let Some(pair) = o.active_expired {
            panic!("seed {seed}: an active actor expired: {pair:?}");
        }
        if let Some(e) = o.alarmed_expired {
            panic!("seed {seed}: an actor with an alarm expired: {e:?}");
        }
        expiries += o.expiries;
        changed += o.changed;
        kept += o.kept_for_alarm;
    }
    eprintln!(
        "{} seeds: {expiries} expiries, {changed} refused (the record changed since the \
         listing), {kept} kept for an alarm",
        seeds()
    );
    let floor = (seeds() / 4).max(1);
    assert!(expiries >= floor, "{expiries} expiries, want {floor}");
    // Fewer since the limit is never cut short by a clock: an actor used just before its
    // listing is not due yet (4,781 of 20,000 seeds).
    let floor = (seeds() / 5).max(1);
    assert!(
        changed >= floor,
        "{changed} refused as changed, want {floor}"
    );
    assert!(kept >= 1, "no expiry kept for the database's alarm");
}

#[test]
fn an_expiry_that_acquires_as_an_event_does_is_caught() {
    caught(
        Wrong {
            plain_acquire: true,
            ..Wrong::default()
        },
        "plain acquire",
    );
}

#[test]
fn an_expiry_that_ignores_alarms_is_caught() {
    caught(
        Wrong {
            ignore_alarms: true,
            ..Wrong::default()
        },
        "alarms ignored",
    );
}

#[test]
fn an_expiry_that_trusts_the_part_of_the_index_it_read_is_caught() {
    caught(
        Wrong {
            trust_index: true,
            ..Wrong::default()
        },
        "index part trusted",
    );
}

fn caught(wrong: Wrong, what: &str) {
    let caught = (0..seeds().max(200)).find_map(|seed| {
        let o = simulate(seed, wrong, Duration::from_secs(20));
        if o.active_expired.is_some() {
            Some((seed, "an active actor expired"))
        } else if o.alarmed_expired.is_some() {
            Some((seed, "an actor with an alarm expired"))
        } else if wrong.idle_passes && o.taken_twice.is_some() {
            Some((seed, "one version taken twice"))
        } else {
            None
        }
    });
    eprintln!("{what}: caught by {caught:?}");
    assert!(
        caught.is_some(),
        "{what}: never caught in {} seeds",
        seeds().max(200)
    );
}

/// ADR 0042, section 3, against idle expiry: a pass and an expiry race for
/// one record, and the version decides. No version of a record is taken
/// twice (by two expiries, two passes, or one of each); no active actor or
/// one with an alarm is expired. Not vacuous: passes take records, some
/// find them changed, and some versions are tried by both.
#[test]
fn an_idle_pass_and_an_expiry_race_and_the_version_decides() {
    let wrong = Wrong {
        idle_passes: true,
        ..Wrong::default()
    };
    let (mut expiries, mut passes, mut changed, mut contested) = (0, 0, 0, 0);
    for seed in 0..seeds() {
        let o = simulate(seed, wrong, Duration::from_secs(20));
        if let Some(pair) = o.taken_twice {
            panic!("seed {seed}: one version taken twice: {pair:?}");
        }
        if let Some(pair) = o.active_expired {
            panic!("seed {seed}: an active actor expired: {pair:?}");
        }
        if let Some(e) = o.alarmed_expired {
            panic!("seed {seed}: an actor with an alarm expired: {e:?}");
        }
        expiries += o.expiries;
        passes += o.passes;
        changed += o.passes_changed;
        contested += o.contested;
    }
    eprintln!(
        "{} seeds: {expiries} expiries, {passes} idle passes took their record, {changed} \
         found it changed, {contested} versions tried by both",
        seeds()
    );
    let floor = (seeds() / 4).max(1);
    assert!(passes >= floor, "{passes} passes, want {floor}");
    assert!(changed >= 1, "no pass found its record changed");
    assert!(
        contested >= 1,
        "no version tried by both a pass and an expiry"
    );
    assert!(expiries >= 1, "no expiry");
}

#[test]
fn an_idle_pass_that_acquires_as_an_event_does_is_caught() {
    caught(
        Wrong {
            idle_passes: true,
            pass_plain: true,
            ..Wrong::default()
        },
        "idle pass, plain acquire",
    );
}

/// ADR 0042, constraint 8, a version 2 record (ADR 0035): the idle pass
/// takes the released record with the idle origin it judged (the release's
/// last-modified time), so its two rewrites carry `idle-since`, and an
/// expiry listing it afterwards judges the actor by its release, not by
/// the pass. Without the origin (`None`), the record carries none and the
/// expiry judges by the pass's release: the actor's idle clock restarted,
/// which this checks too.
#[test]
fn a_pass_keeps_the_idle_origin_on_a_version_2_record() {
    for (origin, kept) in [(true, true), (false, false)] {
        for seed in 0..seeds().min(50) {
            assert_eq!(
                idle_origin_after_a_pass(seed, origin),
                kept,
                "seed {seed}, origin given: {origin}"
            );
        }
    }
}

/// One scripted life: a release, a pass a while later, an expiry's
/// judgement. Whether the actor is a candidate, judged from its release.
fn idle_origin_after_a_pass(seed: u64, give_origin: bool) -> bool {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let result = Arc::new(Mutex::new(None));
    let out = Arc::clone(&result);
    rt.block_on(async move {
        let _timestamps = reset_modified();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(|| bucket_node_with(Store::default(), bucket::Faults::default()))
            .build();
        let _node = handle
            .create_node()
            .name("n1")
            .ip("10.0.1.1".parse().unwrap())
            .init(move || {
                let out = Arc::clone(&result);
                async move {
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: 0,
                    };
                    let client = EpBucket::connect().await;
                    let owners = Owners::new(
                        EpBucket::connect().await,
                        clock,
                        "n1",
                        "i1",
                        NODES,
                        config(),
                    );
                    owners.set_recorded_head(true);
                    let key = format!("{OWNERS}a0");
                    let hold = owners.acquire(&key, || true, async || Ok(1)).await.unwrap();
                    let (released, written) = owners.release_written(&hold).await;
                    assert_eq!(released, Released::Released);
                    let written = written.unwrap();
                    let listed = |l: Vec<(String, String, u64)>| {
                        l.into_iter().find(|(k, _, _)| *k == key).unwrap()
                    };
                    let (_, _, released_ms) = listed(client.list_versions(OWNERS).await.unwrap());
                    // A while later, the pass: its acquisition, then its
                    // release (never verified, it keeps what it carried).
                    sleep(Duration::from_millis(IDLE_MS / 2)).await;
                    let pass = owners
                        .acquire_unchanged_prepared(
                            &key,
                            |v| *v == written,
                            give_origin.then_some(released_ms),
                            || true,
                            |_, _| Ok(None),
                        )
                        .await
                        .unwrap();
                    assert_eq!(owners.release(&pass).await, Released::Released);
                    let (body, _) = client.get(&key).await.unwrap().unwrap();
                    let carried = OwnerRecord::decode(&body)
                        .and_then(|r| r.recorded)
                        .and_then(|r| r.idle_since_ms);
                    let (name, version, modified_ms) =
                        listed(client.list_versions(OWNERS).await.unwrap());
                    assert!(modified_ms > released_ms, "the pass rewrote the record");
                    // Past the limit from the release, not from the pass.
                    sleep(Duration::from_millis(IDLE_MS / 2 + 200)).await;
                    let now = clock.now_ms().saturating_sub(EPOCH_MS);
                    let chosen = candidates(
                        vec![Listed {
                            name: name.strip_prefix(OWNERS).unwrap().to_owned(),
                            modified_ms,
                            version,
                            idle_since_ms: carried,
                        }],
                        &BTreeSet::new(),
                        |_| false,
                        now,
                        IDLE_MS,
                        10,
                    );
                    *out.lock().unwrap() = Some(!chosen.is_empty());
                }
            })
            .build();
        sleep(Duration::from_secs(10)).await;
    });
    let r = *out.lock().unwrap();
    r.expect("the script did not finish")
}

/// #479: the race of an alarm set during a pass, scripted. The pass lists
/// the record and its part of the alarm index (no entry); an event then
/// takes the actor, sets its alarm (database, then index) and releases;
/// the expiry's acquisition on the listed version is refused: the record
/// changed. Then the index entry is lost (it is best effort, and a pass
/// reads only part of the index anyway): the next pass finds the record
/// due and no entry, and its acquisition succeeds: only the restored
/// database's alarm stands between it and the delete, which is why the
/// expiry checks it (`an_expiry_that_trusts_the_part_of_the_index_it_read_is_caught`
/// catches one that does not).
#[test]
fn an_alarm_set_during_a_pass_keeps_the_actor() {
    for seed in 0..seeds().min(50) {
        assert_eq!(
            alarm_during_a_pass(seed),
            (true, true),
            "seed {seed}: (the first acquisition refused as changed, the second \
             reaching the database's alarm)"
        );
    }
}

/// One scripted life: whether the expiry listed before the event found the
/// record changed, and whether the next pass's expiry, with no index entry
/// read, acquired the actor whose database holds the alarm.
fn alarm_during_a_pass(seed: u64) -> (bool, bool) {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let result = Arc::new(Mutex::new(None));
    let out = Arc::clone(&result);
    rt.block_on(async move {
        let _timestamps = reset_modified();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let _bucket = handle
            .create_node()
            .name("bucket")
            .ip("10.0.0.1".parse().unwrap())
            .init(|| bucket_node_with(Store::default(), bucket::Faults::default()))
            .build();
        let _node = handle
            .create_node()
            .name("n1")
            .ip("10.0.1.1".parse().unwrap())
            .init(move || {
                let out = Arc::clone(&result);
                async move {
                    let clock = SkewedClock {
                        global: move || env.now(),
                        skew_ms: 0,
                    };
                    let client = EpBucket::connect().await;
                    let owners = Owners::new(
                        EpBucket::connect().await,
                        clock,
                        "n1",
                        "i1",
                        NODES,
                        config(),
                    );
                    let key = format!("{OWNERS}a0");
                    let alarm_key = format!("{ALARMS}a0");
                    let hold = owners.acquire(&key, || true, async || Ok(1)).await.unwrap();
                    assert_eq!(owners.release(&hold).await, Released::Released);
                    sleep(Duration::from_millis(IDLE_MS + 200)).await;
                    // A pass: the window and its part of the index, then
                    // the due records.
                    let pass = async || {
                        let owners = client.list_versions(OWNERS).await.unwrap();
                        let alarms = client.list_versions(ALARMS).await.unwrap();
                        let names = alarms
                            .into_iter()
                            .filter_map(|(k, _, _)| k.strip_prefix(ALARMS).map(str::to_owned))
                            .collect();
                        let (part, _) = alarm_part(names, None);
                        let listed = owners
                            .into_iter()
                            .filter_map(|(k, version, modified_ms)| {
                                Some(Listed {
                                    name: k.strip_prefix(OWNERS)?.to_owned(),
                                    modified_ms,
                                    version,
                                    idle_since_ms: None,
                                })
                            })
                            .collect();
                        let now = clock.now_ms().saturating_sub(EPOCH_MS);
                        due(listed, &part, |_| false, now, IDLE_MS)
                    };
                    let first = pass().await;
                    assert_eq!(first.len(), 1, "idle past the limit, no entry");
                    // The event, during the pass: the alarm in the actor's
                    // database, then in the index.
                    let event = owners.acquire(&key, || true, async || Ok(1)).await.unwrap();
                    client.put(&alarm_key, b"x".to_vec()).await.unwrap();
                    assert_eq!(owners.release(&event).await, Released::Released);
                    // The expiry's acquisition, on the version listed: the
                    // event rewrote the record.
                    let changed = matches!(
                        owners
                            .acquire_unchanged(&key, |v| v.0 == first[0].version, || true)
                            .await,
                        Err(AcquireError::Changed)
                    );
                    // The entry is lost; idle past the limit again.
                    client.delete(&alarm_key).await.unwrap();
                    sleep(Duration::from_millis(IDLE_MS + 200)).await;
                    let second = pass().await;
                    assert_eq!(second.len(), 1, "no entry read: due again");
                    // Acquired: the restored database's alarm decides.
                    let reached = match owners
                        .acquire_unchanged(&key, |v| v.0 == second[0].version, || true)
                        .await
                    {
                        Ok(expiry) => {
                            let _ = owners.release(&expiry).await;
                            true
                        }
                        Err(_) => false,
                    };
                    *out.lock().unwrap() = Some((changed, reached));
                }
            })
            .build();
        sleep(Duration::from_secs(10)).await;
    });
    let r = *out.lock().unwrap();
    r.expect("the script did not finish")
}
