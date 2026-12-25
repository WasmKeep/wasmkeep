//! One `actor restore` request under madsim (ADR 0033, amendment of
//! 2026-12-24): what the command is told of it, and what the actor's history
//! says happened. A client writes the request, again when it gets no answer,
//! and waits for its state. Nodes hold the actor one after the other, each for
//! a random time, and are gone in the middle of whatever they do. A write of
//! theirs, or of the client's, that got no answer may land seconds later,
//! after its sender and the next one are gone.
//!
//! A node does as the server does (`actor/restores.rs`), on the real
//! `restore_state`, `actor_restore::replay` and `plan_restore`: it answers a
//! request that its marker says was carried out, drops one that has ended,
//! refuses or finds a conflict, or fences, claims, looks whether the request is
//! still there, and replaces. A hold whose upload got no answer is given up,
//! and the actor taken again, in a new generation as always.
//!
//! Checked at the end, once everything that was sent has landed:
//!
//! - "done" was read: the history has the replacement, once;
//! - any other word was read: it has none;
//! - it never has two, and every acknowledged write is in it.
//!
//! Broken on purpose, each is caught on some seed: words written without a
//! condition and no claim (as before 0.19), no fence before a refusal that
//! finds a claim, and a replay that goes by the request's time, with a request
//! that is written over itself.
//!
//! Not modelled: a second restore of the same actor, clocks and leases (a hold ends before the next begins, as
//! `madsim_replication` checks), deletes, collection, expiry of the request.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --test madsim_restore_request --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::time::{Instant, sleep, timeout};
use wasmkeep_cluster::actor_restore::replay;
use wasmkeep_cluster::lease::{Bucket as _, BucketError, Version};
use wasmkeep_cluster::replication::{
    EMPTY, Listing, PlanError, Segment, SegmentId, plan_restore, segment_key,
};
use wasmkeep_cluster::restore_state::{self, State};

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

const EPOCH_MS: u64 = 1_700_000_000_000;
const REQUEST: &str = "restores/x";
const ID: &str = "0123456789abcdef";
/// How long the sender of a write waits for its answer.
const ANSWER: Duration = Duration::from_millis(200);
/// A write that gets no answer lands within this.
const LATE_MS: u64 = 3_000;
const RUN_MS: u64 = 4_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    Production,
    /// Unsafe: how it ended is written over whatever is there, and nobody
    /// claims the request.
    WordsWithoutCondition,
    /// Unsafe: a node that finds a claim says that nothing was restored
    /// without a segment of its own.
    NoFenceAtAClaim,
    /// Unsafe: a request is known by its time and id together, and one sent
    /// again is written over the first.
    ReplayByTime,
}

fn random(below: u64) -> u64 {
    madsim::rand::random::<u64>() % below
}
fn chance(percent: u64) -> bool {
    random(100) < percent
}

#[derive(Default)]
struct World {
    start: Option<Instant>,
    /// Body and time of each object. Its version is its body, as on a bucket that
    /// makes it of the content: the same bytes written again have the same.
    objects: BTreeMap<String, (Vec<u8>, u64)>,
    /// Of the last hold.
    generation: u64,
    in_flight: usize,
    /// How often the request was written.
    requests: usize,
    acked: Vec<SegmentId>,
}

#[derive(Clone)]
struct Bucket(Arc<Mutex<World>>);

enum Op {
    Create(Vec<u8>),
    Replace(Vec<u8>, Version),
    Put(Vec<u8>),
    Delete,
}

fn version(body: &[u8]) -> Version {
    Version(String::from_utf8(body.to_vec()).unwrap())
}

impl World {
    fn now(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.start.unwrap().elapsed().as_millis()).unwrap()
    }
    fn apply(&mut self, key: &str, op: Op) -> Result<Version, BucketError> {
        let there = self.objects.get(key).map(|o| version(&o.0));
        let body = match op {
            Op::Create(_) if there.is_some() => return Err(BucketError::Conflict),
            Op::Replace(_, seen) if there.as_ref() != Some(&seen) => {
                return Err(BucketError::Conflict);
            }
            Op::Delete => {
                self.objects.remove(key);
                return Ok(Version(String::new()));
            }
            Op::Create(body) | Op::Replace(body, _) | Op::Put(body) => body,
        };
        self.requests += usize::from(key == REQUEST);
        let written = version(&body);
        let object = (body, self.now());
        self.objects.insert(key.to_owned(), object);
        Ok(written)
    }
}

impl Bucket {
    /// Sent by a task of its own: it lands whatever becomes of its sender.
    async fn send(&self, key: &str, op: Op) -> Result<Version, BucketError> {
        let (world, key) = (Arc::clone(&self.0), key.to_owned());
        world.lock().unwrap().in_flight += 1;
        let delay = if chance(15) {
            random(LATE_MS)
        } else {
            random(30)
        };
        let sent = madsim::task::spawn(async move {
            sleep(Duration::from_millis(delay)).await;
            let mut world = world.lock().unwrap();
            world.in_flight -= 1;
            world.apply(&key, op)
        });
        match timeout(ANSWER, sent).await {
            Ok(answer) => answer.unwrap(),
            Err(_) => Err(BucketError::Unavailable("no answer".into())),
        }
    }
    async fn read(&self, key: &str) -> Option<(Vec<u8>, u64)> {
        sleep(Duration::from_millis(random(20))).await;
        self.0.lock().unwrap().objects.get(key).cloned()
    }
}

impl wasmkeep_cluster::lease::Bucket for Bucket {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        let read = self.read(key).await;
        Ok(read
            .map(|(body, _)| (version(&body), body))
            .map(|(v, b)| (b, v)))
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.send(key, Op::Create(body)).await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.send(key, Op::Replace(body, expected.clone())).await
    }
}

/// The segments of the actor's history from the empty database on, and what
/// each says: `<kind> <the marker in the database after it>`.
fn history(world: &World) -> Result<Vec<(SegmentId, String)>, PlanError> {
    let wal = || world.objects.iter().filter(|(k, _)| k.starts_with("wal/"));
    let listing = Listing::from_keys(wal().map(|(k, _)| k.as_str()));
    let plan = plan_restore(&listing)?;
    let said = |id: SegmentId| {
        let place = format!("wal/{:016x}-{:016x}-", id.txid, id.generation);
        let (_, object) = wal().find(|(k, _)| k.starts_with(&place)).unwrap();
        String::from_utf8(object.0.clone()).unwrap()
    };
    Ok(plan.segments.iter().map(|id| (*id, said(*id))).collect())
}

/// A hold of the actor.
struct Hold {
    bucket: Bucket,
    rule: Rule,
    generation: u64,
    head: SegmentId,
    /// The head but for this hold's own fence: what a conflict is judged by.
    kept: SegmentId,
    marker: String,
}

/// The hold is given up, or the pass tries again later.
struct Again;

impl Hold {
    async fn take(bucket: &Bucket, rule: Rule, generation: u64) -> Self {
        sleep(Duration::from_millis(random(20))).await;
        let last = history(&bucket.0.lock().unwrap()).unwrap().pop();
        let (head, said) = last.unwrap_or((EMPTY, String::new()));
        Self {
            bucket: bucket.clone(),
            rule,
            generation,
            head,
            kept: head,
            marker: said
                .split_once(' ')
                .map_or_else(String::new, |s| s.1.into()),
        }
    }

    async fn upload(&mut self, kind: &str) -> Result<(), Again> {
        let segment = Segment {
            id: SegmentId {
                generation: self.generation,
                txid: self.head.txid + 1,
            },
            parent_generation: self.head.generation,
        };
        let body = format!("{kind} {}", self.marker).into_bytes();
        let key = segment_key(&segment);
        let sent = self.bucket.create(&key, body);
        sent.await.map_err(|_| Again)?;
        self.bucket.0.lock().unwrap().acked.push(segment.id);
        self.head = segment.id;
        if kind != "fence" {
            self.kept = self.head;
        }
        Ok(())
    }

    async fn fence(&mut self) -> Result<(), Again> {
        if self.head.generation == self.generation {
            return Ok(());
        }
        self.upload("fence").await
    }

    /// Writes how the request ended, and deletes it.
    async fn end(&mut self, outcome: &str) -> Result<(), Again> {
        let state = State::Ended {
            outcome: outcome.into(),
            said: format!("{}:{}", self.head.generation, self.head.txid),
        };
        if self.rule == Rule::WordsWithoutCondition {
            let key = restore_state::key(REQUEST);
            let word = Op::Put(state.encode());
            self.bucket.send(&key, word).await.map_err(|_| Again)?;
        } else {
            let read = restore_state::read(&self.bucket, REQUEST).await;
            let read = read.map_err(|_| Again)?;
            let version = match read {
                None => None,
                Some((State::Ended { .. }, _)) => return self.drop_request().await,
                Some((State::Claimed { .. }, version)) => {
                    if outcome != "done" && self.rule != Rule::NoFenceAtAClaim {
                        self.fence().await?;
                    }
                    Some(version)
                }
            };
            let written = restore_state::write(&self.bucket, REQUEST, version.as_ref(), &state);
            written.await.map_err(|_| Again)?;
        }
        self.drop_request().await
    }

    async fn drop_request(&self) -> Result<(), Again> {
        let deleted = self.bucket.send(REQUEST, Op::Delete).await;
        deleted.map(|_| ()).map_err(|_| Again)
    }

    /// Whether its database says that the request was carried out.
    fn carried_out(&self, at: u64) -> bool {
        if self.rule == Rule::ReplayByTime {
            return self.marker == format!("{at} {ID}");
        }
        let marker = Some(self.marker.as_str()).filter(|m| !m.is_empty());
        replay(marker, None, at, ID) == Some("done")
    }

    /// One pass of the request, as the server's `restore_pass` and
    /// `finish_restore`.
    async fn pass(&mut self) -> Result<(), Again> {
        let Some((asked, at)) = self.bucket.read(REQUEST).await else {
            return Ok(());
        };
        if self.carried_out(at) {
            self.fence().await?;
            return self.end("done").await;
        }
        let claimed = self.rule != Rule::WordsWithoutCondition;
        let read = restore_state::read(&self.bucket, REQUEST).await;
        let version = match read.map_err(|_| Again)? {
            Some((State::Ended { .. }, _)) => return self.drop_request().await,
            read => read.map(|(_, version)| version),
        };
        let kept = format!("{}:{}", self.kept.generation, self.kept.txid);
        if asked != b"-" && asked != kept.as_bytes() {
            return self.end("conflict").await;
        }
        // For a reason of this node's own.
        if chance(25) {
            return self.end("refused").await;
        }
        self.fence().await?;
        let mut claim = None;
        if claimed {
            let state = State::Claimed {
                generation: self.generation,
                node: "n".into(),
            };
            let written = restore_state::write(&self.bucket, REQUEST, version.as_ref(), &state);
            claim = Some(written.await.map_err(|_| Again)?);
        }
        if self.bucket.read(REQUEST).await.is_none() {
            return Ok(());
        }
        self.marker = format!("{at} {ID}");
        self.upload("reset").await?;
        if !claimed {
            return self.end("done").await;
        }
        let done = State::Ended {
            outcome: "done".into(),
            said: format!("{}:{}", self.head.generation, self.head.txid),
        };
        let written = restore_state::write(&self.bucket, REQUEST, claim.as_ref(), &done);
        written.await.map_err(|_| Again)?;
        self.drop_request().await
    }
}

/// A node, for as long as it lives: a write now and then, and the request.
async fn node(bucket: Bucket, rule: Rule) {
    loop {
        let generation = {
            let mut world = bucket.0.lock().unwrap();
            world.generation += 1;
            world.generation
        };
        let mut hold = Hold::take(&bucket, rule, generation).await;
        loop {
            sleep(Duration::from_millis(random(120))).await;
            // The first writes make the actor; few later, so that what lands
            // late often finds nothing after it.
            let write = hold.head.txid < 2 || chance(12);
            let did = if write {
                hold.upload("write").await
            } else {
                hold.pass().await
            };
            if did.is_err() {
                break;
            }
        }
    }
}

/// Writes the request, waits for how it ended, and says it.
async fn client(bucket: Bucket, rule: Rule) -> Option<String> {
    sleep(Duration::from_millis(200 + random(600))).await;
    let head = history(&bucket.0.lock().unwrap()).unwrap().pop();
    let asked = match head {
        Some((head, _)) if chance(40) => format!("{}:{}", head.generation, head.txid),
        _ => "-".to_owned(),
    };
    for _ in 0..4 {
        let body = asked.clone().into_bytes();
        let sent = if rule == Rule::ReplayByTime {
            bucket.send(REQUEST, Op::Put(body)).await
        } else {
            bucket.create(REQUEST, body).await
        };
        if !matches!(sent, Err(BucketError::Unavailable(_))) {
            break;
        }
    }
    while bucket.0.lock().unwrap().now() < EPOCH_MS + RUN_MS {
        sleep(Duration::from_millis(random(100))).await;
        let read = restore_state::read(&bucket, REQUEST).await.unwrap();
        if let Some((State::Ended { outcome, .. }, _)) = read {
            return Some(outcome);
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Outcome {
    told: Option<String>,
    history: Result<Vec<(SegmentId, String)>, PlanError>,
    /// Replacements that landed, in the history or not.
    replacements: usize,
    requests: usize,
    acked: Vec<SegmentId>,
}

fn simulate(seed: u64, rule: Rule) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(async move {
        let bucket = Bucket(Arc::new(Mutex::new(World {
            start: Some(Instant::now()),
            ..World::default()
        })));
        let asking = madsim::task::spawn(client(bucket.clone(), rule));
        while bucket.0.lock().unwrap().now() < EPOCH_MS + RUN_MS {
            let life = Duration::from_millis(100 + random(1_100));
            let _ = timeout(life, node(bucket.clone(), rule)).await;
        }
        let told = asking.await.unwrap();
        while bucket.0.lock().unwrap().in_flight > 0 {
            sleep(Duration::from_millis(50)).await;
        }
        let world = bucket.0.lock().unwrap();
        let resets = |(key, object): &(&String, &(Vec<u8>, u64))| {
            key.starts_with("wal/") && object.0.starts_with(b"reset ")
        };
        Outcome {
            told,
            history: history(&world),
            replacements: world.objects.iter().filter(resets).count(),
            requests: world.requests,
            acked: world.acked.clone(),
        }
    })
}

/// Which promise `o` breaks, if any.
fn broken(o: &Outcome) -> Option<String> {
    let history = match &o.history {
        Ok(history) => history,
        Err(e) => return Some(e.to_string()),
    };
    let restored = history.iter().filter(|s| s.1.starts_with("reset ")).count();
    if restored > 1 {
        return Some("carried out twice".into());
    }
    if let Some(told) = &o.told
        && restored != usize::from(told == "done")
    {
        return Some(format!("told {told}, with {restored} replacements"));
    }
    let lost = o.acked.iter().find(|a| !history.iter().any(|s| s.0 == **a));
    lost.map(|lost| format!("acknowledged {lost:?} is gone"))
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds_or(200)
}

#[test]
fn what_is_said_of_a_restore_is_what_happened() {
    let seeds = seeds();
    assert!(seeds > 0, "this simulation needs at least one seed");
    let mut told: BTreeMap<String, u64> = BTreeMap::new();
    let (mut shut_out, mut twice) = (0, 0);
    for seed in 0..seeds {
        let o = simulate(seed, Rule::Production);
        if let Some(why) = broken(&o) {
            panic!("seed {seed}: {why}: {o:?}");
        }
        let word = o.told.clone().unwrap_or_else(|| "nothing".into());
        let not = ["refused", "conflict"].contains(&word.as_str());
        *told.entry(word).or_default() += 1;
        shut_out += u64::from(not && o.replacements > 0);
        twice += u64::from(o.requests > 1);
    }
    eprintln!(
        "restore request: {seeds} seeds: told {told:?}; {shut_out} replacements landed \
         and are not in the history of a restore that was said not to have happened; \
         {twice} requests written again after they were gone"
    );
    if seeds >= 200 {
        for word in ["done", "refused", "conflict"] {
            assert!(told.contains_key(word), "never told {word}");
        }
        assert!(shut_out > 0, "no replacement landed after a refusal");
        assert!(twice > 0, "no request came back");
    }
}

#[test]
fn each_rule_that_is_left_out_is_caught() {
    let seeds = seeds().max(4_000);
    for rule in [
        Rule::WordsWithoutCondition,
        Rule::NoFenceAtAClaim,
        Rule::ReplayByTime,
    ] {
        let found = (0..seeds).find_map(|seed| broken(&simulate(seed, rule)).map(|w| (seed, w)));
        let (seed, why) = found.unwrap_or_else(|| panic!("{rule:?} never caught in {seeds} seeds"));
        eprintln!("restore request: {rule:?} caught at seed {seed}: {why}");
        assert_eq!(
            broken(&simulate(seed, Rule::Production)),
            None,
            "seed {seed}"
        );
    }
}

#[test]
fn a_run_replays_with_the_same_seed() {
    assert_eq!(simulate(7, Rule::Production), simulate(7, Rule::Production));
}
