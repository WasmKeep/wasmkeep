//! The removal of an ended actor's ownership record and last history (ADR
//! 0054, sections 4 and 5) under madsim: one actor, one bucket that
//! applies one request in eight up to 2.5 s late and answers one in twenty
//! only after its client gave up, and processes with skewed clocks.
//!
//! - A **remover** (node `r`) takes the released record with
//!   `Owners::acquire_unchanged`, lists the history, and runs
//!   `wasmkeep_cluster::removal::remove` (the floor, the mark, the
//!   history's deletes, the mark's delete, the entries), each request
//!   fenced by its lease, renewed while the process runs. Now and then its
//!   lease lapses during a removal and another node takes the actor over;
//!   now and then it is paused right after its mark, past its lease and
//!   the mark's age, and comes back; now and then it dies after a few
//!   requests and starts again as a new process.
//!   As the pass's rounds do (amendment 26), half its removals are
//!   preceded by a raise of the floor to the generation the removal will
//!   hold, read from the record, which the removal then does not repeat;
//!   the other half rely on an earlier round's raise, below their own
//!   generation once the actor was taken since, and raise it themselves.
//!   Now and then the process stops right after a round's raise and starts
//!   again, remembering none.
//! - Two **acquirers** (`a`, `b`) wake the actor as an event does
//!   (`Owners::acquire`, seeding a first record from the history's keys
//!   and the generation floor as the server does), finish a stale mark
//!   they meet (`removal::finish`) and try again, write a segment of their
//!   generation now and then, and release. A hold that wrote then clears
//!   the entries at or below its generation, as the server's release of a
//!   hold that wrote over an ended actor does (amendment 16); one that did
//!   not writes the entry of its generation, once its release landed. A
//!   release that comes back superseded is read back (`released_at`): only
//!   a record naming nobody at its generation is its own, landed with its
//!   answer lost (#718), and no acquisition above it may have landed
//!   before the read. Both race the removals' and the finishers' deletes of entries.
//! - Two **finishers** (`f1`, `f2`) finish a stale mark they find, as the
//!   removal pass does; `f2` is paused now and then between its read of
//!   the mark and its claim.
//! - A node `l` kept the database of the actor from before its delete. It
//!   wakes the actor once a removal has run: over an empty history it
//!   adopts its local file only if `removal::adopts_local` says so.
//!
//! Checked: every acquisition's generation is above every generation
//! acquired before it (none reused, ADR 0045); no event's hold is lost
//! (nobody acquires while one is in its tenure: its record was neither
//! deleted nor written over); `l` never serves its old file.
//! The correct run must remove, finish marks, see a removal's mark refused
//! after a takeover, and leave marks unfinished. Each broken variant must
//! be caught on some seed: the floor raised after the mark (once it is
//! deleted), a finisher that deletes without claiming the mark, a remover
//! that sends past its lease and its deadline, today's adoption of a
//! local file over an empty history, a remover that trusts any raise of its
//! round, even one below its generation, and a mark's delete sent through a
//! client that repeats it. Every fifth DELETE takes effect and is answered
//! with a 502, after which the bucket's client sends it again.
//!
//! Timings: ttl 6 s, grace 2 s, safety 1 s, 200 ms of skew. A mark's
//! delete is given up 5.3 s after the timer made before its write, and a
//! mark is stale 45.5 s after its date (the late-request bound of 40 s
//! added): a delete the bucket holds (2.5 s at most here) lands long
//! before any finisher can claim the mark. A paused remover is held past
//! that.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --test madsim_removal --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::runtime::Handle;
use madsim::time::{Instant, sleep};
use wasmkeep_cluster::generation_floor::{self as gf, GenerationFloor, Markers};
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::node_lease::{
    AcquireError, Hold, NodeLeaseObject, NodeState, OwnerRecord, Owners, ReadBack, Released,
};
use wasmkeep_cluster::removal::{self, Fault, Keys, Mark, Removed};
use wasmkeep_cluster::replication::{Listing, Segment, SegmentId, segment_key, snapshot_key};
use wasmkeep_cluster::store::{ObjectMeta, Page};
use wasmkeep_sim::driver::SkewedClock;
use wasmkeep_sim::rng::Rng;

#[path = "support/runtime.rs"]
mod runtime;
use runtime::Runtime;

#[path = "support/bucket.rs"]
mod bucket;
use bucket::{EpBucket, Store, bucket_node_with};

const EPOCH_MS: u64 = 1_000_000;
const NODES: &str = "nodes/";
const RECORD: &str = "state/acme/shop/owners/c/x";
const HISTORY: &str = "state/acme/shop/actors/c/x/";
const ENDED: &str = "state/acme/shop/ended/c/x/";

/// The bound of each request of a removal or a finish (#612). The
/// client's own timeout (300 ms) already bounds a request here; this one
/// is above the pauses the simulation puts inside a request (up to 22 s),
/// so a remover paused in a request it already sent still sends it past
/// its lease, the case the fence must cover. The bound itself is tested
/// in `wasmkeep_cluster::removal`.
const REQUEST_BOUND: Duration = Duration::from_secs(60);
const FLOOR: &str = "state/acme/shop/generation-floor";
/// One request's limit.
const ATTEMPT_MS: u64 = 1_500;
/// How long a lease stays valid after its last renewal: ttl less safety.
const VALID_MS: u64 = 5_000;
/// `ended_record_age` here: longer than any request is applied after it
/// was sent (2.5 s), and the skew. A first record's create, sent on a seed
/// read before a removal, lands before the removal can take the record
/// (ADR 0054, section 2: the age bounds late writes, an acquisition's
/// included).
const AGE_MS: u64 = 3_000;
/// Versions of the objects written before the run: far above the bucket's.
const SEEDED: u64 = 1 << 40;

fn config() -> LeaseConfig {
    LeaseConfig::new(6_000, 2_000, 1_000, 200).unwrap()
}

fn keys() -> Keys {
    Keys {
        record: RECORD.into(),
        floor: FLOOR.into(),
        history: HISTORY.into(),
        ended: ENDED.into(),
    }
}

fn seeds() -> u64 {
    wasmkeep_sim::seeds_or(200)
}

fn only_seed() -> Option<u64> {
    std::env::var("WASMKEEP_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
}

#[derive(Clone, Copy)]
struct SimEnv(Instant);

impl SimEnv {
    fn now(&self) -> u64 {
        EPOCH_MS + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }
}

/// What the simulation breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    Correct,
    FloorAfterMark,
    Unclaimed,
    Unfenced,
    AdoptsLocal,
    CoverTrusted,
    MarkRepeated,
}

impl Variant {
    fn fault(self) -> Fault {
        match self {
            Self::FloorAfterMark => Fault::FloorAfterMark,
            Self::Unclaimed => Fault::Unclaimed,
            Self::Unfenced => Fault::Unfenced,
            Self::CoverTrusted => Fault::CoverTrusted,
            Self::MarkRepeated => Fault::MarkRepeated,
            Self::Correct | Self::AdoptsLocal => Fault::None,
        }
    }
}

/// A process's client of the bucket: dies (every request hangs) once
/// `dies` reaches zero, and is paused once before its next delete when
/// `pause_ms` is set.
struct Client {
    ep: EpBucket,
    dies: Arc<AtomicU64>,
    pause_ms: Arc<AtomicU64>,
    frozen: Arc<AtomicBool>,
    /// The generation of the removal this client sends for (`u64::MAX`:
    /// none), and where a delete of a history key above it is told.
    removing: Arc<AtomicU64>,
    out: Option<Arc<Mutex<Outcome>>>,
    /// DELETEs sent: every fifth that takes effect is answered with a 502.
    deletes: AtomicU64,
}

impl Client {
    /// Whether the gateway answers the DELETE just done with a 502.
    fn answer_lost(&self) -> bool {
        self.deletes.fetch_add(1, Ordering::SeqCst) % 5 == 2
    }

    /// The pause of the bucket's client before it sends a request again.
    async fn backoff(&self) {
        let sent = self.deletes.load(Ordering::SeqCst);
        sleep(Duration::from_millis(300 + sent % 7 * 400)).await;
    }

    async fn new(dies: Arc<AtomicU64>, pause_ms: Arc<AtomicU64>, frozen: Arc<AtomicBool>) -> Self {
        Self {
            ep: EpBucket::connect_with_timeout(Duration::from_millis(ATTEMPT_MS)).await,
            dies,
            pause_ms,
            frozen,
            removing: Arc::new(AtomicU64::new(u64::MAX)),
            out: None,
            deletes: AtomicU64::new(0),
        }
    }

    async fn plain() -> Self {
        Self::new(
            Arc::new(AtomicU64::new(u64::MAX)),
            Arc::default(),
            Arc::default(),
        )
        .await
    }

    /// Before each request: a death, counted down.
    async fn step(&self) {
        let left = self.dies.load(Ordering::SeqCst);
        if left == 0 {
            std::future::pending::<()>().await;
        }
        if left != u64::MAX {
            self.dies.store(left - 1, Ordering::SeqCst);
        }
    }
}

impl Bucket for Client {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.step().await;
        self.ep.get(key).await
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.step().await;
        self.ep.create(key, body).await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        let pause = self.pause_ms.load(Ordering::SeqCst);
        if pause & BEFORE_MARK != 0 && Mark::decode(&body).is_some() {
            // Held with its mark's write sent (its lease checked before):
            // its renewals stop, another node takes the actor over.
            self.pause_ms.store(0, Ordering::SeqCst);
            self.frozen.store(true, Ordering::SeqCst);
            sleep(Duration::from_millis(pause & !BEFORE_MARK)).await;
        }
        self.step().await;
        self.ep.replace(key, body, expected).await
    }
}

/// A pause before the mark's write, not before the next delete.
const BEFORE_MARK: u64 = 1 << 63;

impl wasmkeep_cluster::store::Store for Client {
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError> {
        self.step().await;
        Ok(self
            .ep
            .list_versions(prefix)
            .await?
            .into_iter()
            .map(|(key, v, m)| ObjectMeta {
                key,
                size: 0,
                modified_ms: m + EPOCH_MS,
                etag: Some(v),
            })
            .collect())
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<Page, BucketError> {
        let listed = wasmkeep_cluster::store::Store::list(self, prefix).await?;
        Ok(wasmkeep_cluster::store::page_of(listed, after, max))
    }
    async fn list_dirs(&self, _prefix: &str) -> Result<Vec<String>, BucketError> {
        Err(BucketError::Unavailable("no folders here".into()))
    }
    async fn copy(&self, _from: &str, _to: &str) -> Result<(), BucketError> {
        Err(BucketError::Unavailable("no copy here".into()))
    }
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.step().await;
        self.ep.put(key, body).await
    }
    /// As the bucket's client sends one: again after a 502, though the first took
    /// effect.
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        self.sent(key).await?;
        while self.answer_lost() {
            self.backoff().await;
            self.step().await;
            self.ep.delete(key).await?;
        }
        Ok(())
    }
    async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
        self.sent(key).await?;
        if self.answer_lost() {
            return Err(BucketError::Unavailable("502".into()));
        }
        Ok(())
    }
}

impl Client {
    /// The first request of a DELETE.
    async fn sent(&self, key: &str) -> Result<(), BucketError> {
        let pause = self.pause_ms.load(Ordering::SeqCst);
        if pause > 0 && pause & BEFORE_MARK == 0 {
            self.pause_ms.store(0, Ordering::SeqCst);
            // Paused right after its mark (before its first delete): its
            // renewals stop too.
            self.frozen.store(true, Ordering::SeqCst);
            sleep(Duration::from_millis(pause)).await;
        }
        self.step().await;
        // No delete of a removal or a finish names a history key above its
        // generation: the next incarnation's are all above it.
        let g = self.removing.load(Ordering::SeqCst);
        if let (Some(rel), Some(out), true) = (key.strip_prefix(HISTORY), &self.out, g != u64::MAX)
        {
            let one = Listing::from_keys([rel]);
            let above = one
                .segments
                .iter()
                .any(|s| s.id.generation > g || s.parent_generation > g)
                || one.snapshots.iter().any(|s| s.generation > g);
            if above {
                out.lock()
                    .unwrap()
                    .violations
                    .push(format!("a removal at {g} deleted {rel}"));
            }
        }
        // Nor of an entry above it: a removal's, a finish's or a clear's
        // (amendment 16) are all at or below the generation it acts for,
        // so the entry a later hold wrote stays.
        if let (Some(rel), Some(out), true) = (key.strip_prefix(ENDED), &self.out, g != u64::MAX)
            && rel.parse::<u64>().is_ok_and(|entry| entry > g)
        {
            out.lock().unwrap().violations.push(format!(
                "a delete of entries at {g} deleted the entry {rel}"
            ));
        }
        self.ep.delete(key).await
    }
}

#[derive(Debug, Default)]
struct Outcome {
    /// Generations acquired, in order, by whom.
    acquired: Vec<(String, u64)>,
    violations: Vec<String>,
    removed: u64,
    unfinished: u64,
    changed: u64,
    fenced: u64,
    finished: u64,
    lapses: u64,
    pauses: u64,
    deaths: u64,
    local_checked: u64,
    /// Clears of the ended entries sent by acquirers that wrote.
    cleared: u64,
    /// Releases that came back superseded and were read back as landed,
    /// their answer lost (#718).
    read_back: u64,
    /// Removals done whose round had raised the floor to their
    /// generation, so they sent no request for it (amendment 26).
    covered: u64,
    /// Processes of the remover that stopped inside a round, after its
    /// raise of the floor.
    round_restarts: u64,
    /// The holds of `a`, `b` and `l` in their tenure: from the acquisition
    /// until their release is sent. Another acquisition then means their
    /// record was deleted or written over under them.
    holding: Vec<(String, u64)>,
}

impl Outcome {
    /// An event's hold acquired: no other one is in its tenure.
    fn holds(&mut self, who: &str, generation: u64) {
        if let Some((other, g)) = self.holding.first() {
            self.violations.push(format!(
                "{who} acquired generation {generation} while {other} held {g}: its record \
                 was deleted or written over"
            ));
        }
        self.holding.push((who.to_owned(), generation));
        self.acquired(who, generation);
    }

    /// An event's hold ends: its release is sent.
    fn releases(&mut self, who: &str) {
        self.holding.retain(|(w, _)| w != who);
    }

    fn acquired(&mut self, who: &str, generation: u64) {
        if let Some((by, last)) = self
            .acquired
            .iter()
            .max_by_key(|(_, g)| *g)
            .filter(|(_, g)| *g >= generation)
        {
            self.violations.push(format!(
                "{who} acquired generation {generation}, not above {by}'s {last}"
            ));
        }
        self.acquired.push((who.to_owned(), generation));
    }
}

/// A node lease object's bytes, written as `state` for `instance` at
/// `at_ms`.
fn lease(state: NodeState, instance: &str, at_ms: u64) -> Vec<u8> {
    NodeLeaseObject {
        state,
        instance: Some(instance.into()),
        written_at_ms: at_ms,
    }
    .encode()
}

/// An acquisition's first generation, as the server seeds it: the
/// history's keys, then the app's generation floor.
async fn first_generation(client: &Client) -> Result<u64, AcquireError> {
    let listed = wasmkeep_cluster::store::Store::list(client, HISTORY)
        .await
        .map_err(|_| AcquireError::Unavailable)?;
    let listing = Listing::from_keys(listed.iter().filter_map(|m| m.key.strip_prefix(HISTORY)));
    let (floor, _) = gf::read(client, FLOOR)
        .await
        .map_err(|_| AcquireError::Unavailable)?;
    gf::seed_from(floor, listing.highest_generation())
        .and_then(|g| g.checked_add(1))
        .ok_or(AcquireError::Corrupt)
}

/// Finishes the stale mark `mark` read at `version`, with a deadline made
/// now.
async fn finish<C: Clock>(
    client: &Client,
    clock: &C,
    mark: Mark,
    version: &Version,
    fault: Fault,
) -> Result<Removed, removal::RemovalError> {
    let give_up = sleep(Duration::from_millis(removal::delete_bound_ms(&config())));
    client.removing.store(mark.generation, Ordering::SeqCst);
    removal::finish(
        client,
        clock,
        &config(),
        &keys(),
        mark,
        version,
        || true,
        give_up,
        || sleep(REQUEST_BOUND),
        fault,
    )
    .await
}

/// Releases `hold`, again while it has no answer, and tells whether it
/// landed. A release that landed with its answer lost is then superseded
/// by itself: as the server does (#718, #724), it is judged on the read
/// the release made after its conflict, and only a record naming nobody
/// at the hold's generation is that release. Read so, no acquisition
/// above that generation may have landed before the release was sent
/// (the record's generation never goes down, and the read follows the
/// release's write): checked. One that lands while the release is on its
/// way may be recorded first; the read still proves the release landed.
async fn release<C: Clock>(
    owners: &Owners<Client, C>,
    hold: &Hold,
    who: &str,
    out: &Mutex<Outcome>,
) -> bool {
    for _ in 0..20 {
        // Acquisitions that landed before the release is sent: its read
        // cannot find the record below any of them. One that lands
        // between the release's write and its read is not checked (the
        // read is sent inside `release_answer`): a weaker check than a
        // snapshot taken just before the read, still sound.
        let above = out
            .lock()
            .unwrap()
            .acquired
            .iter()
            .find(|(_, g)| *g > hold.generation)
            .cloned();
        let answer = owners.release_answer(hold).await;
        match answer.released {
            Released::Released => return true,
            Released::Superseded => {
                let Some(ReadBack::ReleasedAt(_)) = answer.read_back else {
                    return false;
                };
                let mut out = out.lock().unwrap();
                out.read_back += 1;
                if let Some((by, g)) = above {
                    let violation = format!(
                        "{who}'s release at {} read back as landed after {by} acquired {g}",
                        hold.generation
                    );
                    out.violations.push(violation);
                }
                return true;
            }
            Released::Pending | Released::Unchanged => sleep(Duration::from_millis(300)).await,
        }
    }
    false
}

#[allow(clippy::too_many_lines)]
fn simulate(seed: u64, variant: Variant, duration: Duration) -> Outcome {
    let rt = Runtime::with_seed_and_config(seed, madsim::Config::default());
    let out = Arc::new(Mutex::new(Outcome::default()));
    let shared = Arc::clone(&out);
    rt.block_on(async move {
        let _modified = bucket::reset_modified();
        bucket::clear_delays();
        let handle = Handle::current();
        let env = SimEnv(Instant::now());
        let mut rng = Rng::new(seed ^ 0x0E4D_0054);
        let fault = variant.fault();
        let store = Store::default();
        {
            let mut s = store.lock().unwrap();
            let floor = GenerationFloor {
                generation: 0,
                markers: Markers::None,
            };
            s.insert(FLOOR.into(), (floor.encode(), SEEDED));
            // Deleted at generation 3 (its reset and the snapshot at it),
            // released at 4 after a second erase or a fence (#661).
            let reset = SegmentId {
                generation: 3,
                txid: 5,
            };
            s.insert(
                format!(
                    "{HISTORY}{}",
                    segment_key(&Segment {
                        id: reset,
                        parent_generation: 2
                    })
                ),
                (Vec::new(), SEEDED + 1),
            );
            s.insert(
                format!("{HISTORY}{}", snapshot_key(reset)),
                (Vec::new(), SEEDED + 2),
            );
            if seed.is_multiple_of(2) {
                let fence = Segment {
                    id: SegmentId {
                        generation: 4,
                        txid: 6,
                    },
                    parent_generation: reset.generation,
                };
                s.insert(
                    format!("{HISTORY}{}", segment_key(&fence)),
                    (Vec::new(), SEEDED + 5),
                );
            }
            s.insert(format!("{ENDED}{:020}", 3), (Vec::new(), SEEDED + 3));
            let record = OwnerRecord {
                holder: None,
                generation: 4,
                recorded: None,
            };
            s.insert(RECORD.into(), (record.encode(), SEEDED + 4));
            for (i, node) in ["a", "b", "l"].into_iter().enumerate() {
                s.insert(
                    format!("{NODES}{node}"),
                    (
                        lease(NodeState::Live, &format!("{node}0"), EPOCH_MS),
                        SEEDED + 10 + i as u64,
                    ),
                );
            }
        }
        shared.lock().unwrap().acquired.push(("setup".into(), 4));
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
                            slow_one_in: 8,
                            late_reply_one_in: 20,
                        },
                    )
                }
            })
            .build();
        let skew = |rng: &mut Rng| i64::try_from(rng.below(401)).unwrap() - 200;

        // The remover.
        let r_seed = rng.next_u64();
        let r_skew = skew(&mut rng);
        let r_out = Arc::clone(&shared);
        let _r = handle
            .create_node()
            .name("r")
            .ip("10.0.1.1".parse().unwrap())
            .init(move || {
                let out = Arc::clone(&r_out);
                async move {
                    remover(r_seed, r_skew, env, fault, out).await;
                }
            })
            .build();

        // The acquirers.
        for (i, who) in ["a", "b"].into_iter().enumerate() {
            let seed = rng.next_u64();
            let skew = skew(&mut rng);
            let out = Arc::clone(&shared);
            handle
                .create_node()
                .name(who)
                .ip(format!("10.0.2.{}", i + 1).parse().unwrap())
                .init(move || {
                    let out = Arc::clone(&out);
                    async move { acquirer(who, seed, skew, env, fault, out).await }
                })
                .build();
        }

        // The finishers.
        for (i, who) in ["f1", "f2"].into_iter().enumerate() {
            let seed = rng.next_u64();
            let skew = skew(&mut rng);
            let out = Arc::clone(&shared);
            handle
                .create_node()
                .name(who)
                .ip(format!("10.0.3.{}", i + 1).parse().unwrap())
                .init(move || {
                    let out = Arc::clone(&out);
                    async move { finisher(who, seed, skew, env, fault, out).await }
                })
                .build();
        }

        // The node that kept its file from before the delete.
        let l_seed = rng.next_u64();
        let l_skew = skew(&mut rng);
        let l_out = Arc::clone(&shared);
        handle
            .create_node()
            .name("l")
            .ip("10.0.4.1".parse().unwrap())
            .init(move || {
                let out = Arc::clone(&l_out);
                async move { local(l_seed, l_skew, env, variant, out).await }
            })
            .build();

        sleep(duration).await;
    });
    drop(rt);
    Arc::try_unwrap(out)
        .ok()
        .map_or_else(Outcome::default, |m| m.into_inner().unwrap())
}

/// The remover: a removal now and then, while the record is released.
async fn remover(seed: u64, skew: i64, env: SimEnv, fault: Fault, out: Arc<Mutex<Outcome>>) {
    let mut rng = Rng::new(seed);
    let clock = SkewedClock {
        global: move || env.now(),
        skew_ms: skew,
    };
    let mut incarnation = 0u32;
    loop {
        incarnation += 1;
        let instance = format!("r{incarnation}");
        // This process's lease: written live, renewed while it is not
        // frozen; valid until `VALID_MS` after its last renewal.
        let frozen = Arc::new(AtomicBool::new(false));
        let valid_until = Arc::new(AtomicU64::new(0));
        let dies = Arc::new(AtomicU64::new(u64::MAX));
        let pause = Arc::new(AtomicU64::new(0));
        let lease_client = Client::plain().await;
        while lease_client
            .ep
            .put(
                &format!("{NODES}r"),
                lease(NodeState::Live, &instance, clock.now_ms()),
            )
            .await
            .is_err()
        {}
        valid_until.store(env.now() + VALID_MS, Ordering::SeqCst);
        {
            let (frozen, valid_until) = (Arc::clone(&frozen), Arc::clone(&valid_until));
            let fenced = instance.clone();
            madsim::task::spawn(async move {
                while !frozen.load(Ordering::SeqCst) {
                    sleep(Duration::from_millis(500)).await;
                    if !frozen.load(Ordering::SeqCst) {
                        valid_until.store(env.now() + VALID_MS, Ordering::SeqCst);
                    }
                }
                // Stopped renewing: once the lease ran out, another node
                // fences it, as a takeover's fence does: only while the
                // lease is still this incarnation's, by a conditional
                // write. An unconditional one the bucket applied late
                // could land over the next incarnation's live lease, and a
                // record that incarnation holds would be taken from it.
                sleep(Duration::from_millis(config().ttl_ms())).await;
                let fencer = Client::plain().await;
                let key = format!("{NODES}r");
                if let Ok(Some((body, version))) = fencer.get(&key).await
                    && NodeLeaseObject::decode(&body)
                        .is_some_and(|l| l.instance.as_deref() == Some(fenced.as_str()))
                {
                    let _ = fencer
                        .replace(
                            &key,
                            NodeLeaseObject {
                                state: NodeState::Fenced,
                                instance: None,
                                written_at_ms: env.now(),
                            }
                            .encode(),
                            &version,
                        )
                        .await;
                }
            });
        }
        let mut client =
            Client::new(Arc::clone(&dies), Arc::clone(&pause), Arc::clone(&frozen)).await;
        client.out = Some(Arc::clone(&out));
        let owners = Owners::new(
            Client::new(Arc::clone(&dies), Arc::default(), Arc::default()).await,
            SkewedClock {
                global: move || env.now(),
                skew_ms: skew,
            },
            "r",
            instance.clone(),
            NODES,
            config(),
        );
        // What this process's last round raised the floor to, answered
        // (0: none): in its memory only, so a new process starts without
        // it, as a restarted collector does (amendment 26).
        let mut covered = 0u64;
        // Rounds while this process lives and may act.
        while !frozen.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(200 + rng.below(1_500))).await;
            let valid = {
                let valid_until = Arc::clone(&valid_until);
                move || env.now() < valid_until.load(Ordering::SeqCst)
            };
            // As the pass: the record listed, and taken only once it was
            // not written for the age (`AGE_MS`), at the version listed.
            let Ok(listed) = client.ep.list_versions(RECORD).await else {
                continue;
            };
            let Some((_, version, modified)) = listed.into_iter().find(|(k, _, _)| k == RECORD)
            else {
                continue;
            };
            if env.now() <= EPOCH_MS + modified + AGE_MS {
                continue;
            }
            // As the pass's round: the record read, and half the time the
            // floor raised to the generation its removal would hold, before
            // the acquisition. Otherwise the last round's raise stands,
            // below this removal's generation once the actor was taken
            // since: the removal must raise the floor itself.
            if rng.below(2) == 0 {
                let Ok(Some((body, _))) = client.ep.get(RECORD).await else {
                    continue;
                };
                let Some(record) = OwnerRecord::decode(&body) else {
                    continue;
                };
                let Some(g) = removal::round_floor([record.generation]) else {
                    continue;
                };
                // Only a floor already above 0, as the server's round.
                let raised = removal::raise_floor_above_zero(&client, FLOOR, g, &valid, &|| {
                    sleep(REQUEST_BOUND)
                })
                .await;
                if raised == Ok(true) {
                    covered = g;
                }
                // A restart inside the round: the floor raised, nothing of
                // the removal sent; the next process remembers no raise.
                if rng.below(8) == 0 {
                    out.lock().unwrap().round_restarts += 1;
                    frozen.store(true, Ordering::SeqCst);
                    break;
                }
            }
            let hold = match owners
                .acquire_unchanged(RECORD, |v| v.0 == version, &valid)
                .await
            {
                Ok(hold) => hold,
                Err(_) => continue,
            };
            out.lock().unwrap().acquired("r", hold.generation);
            let Ok(listed) = wasmkeep_cluster::store::Store::list(&client, HISTORY).await else {
                let _ = owners.release(&hold).await;
                continue;
            };
            let history: Vec<String> = listed
                .iter()
                .filter_map(|m| m.key.strip_prefix(HISTORY).map(str::to_owned))
                .collect();
            // Faults of this removal: a lapse at some point, a pause
            // right after the mark, one with the mark's write sent and a
            // takeover meanwhile, a death after a few requests.
            match rng.below(9) {
                0 => {
                    let at = rng.below(3_000);
                    let frozen = Arc::clone(&frozen);
                    out.lock().unwrap().lapses += 1;
                    madsim::task::spawn(async move {
                        sleep(Duration::from_millis(at)).await;
                        frozen.store(true, Ordering::SeqCst);
                    });
                }
                1 | 2 => {
                    pause.store(48_000 + rng.below(12_000), Ordering::SeqCst);
                    out.lock().unwrap().pauses += 1;
                }
                3 => {
                    dies.store(1 + rng.below(7), Ordering::SeqCst);
                    out.lock().unwrap().deaths += 1;
                }
                4 => {
                    pause.store(BEFORE_MARK | (16_000 + rng.below(6_000)), Ordering::SeqCst);
                    out.lock().unwrap().pauses += 1;
                }
                _ => {}
            }
            let may_send = valid.clone();
            let give_up = sleep(Duration::from_millis(removal::delete_bound_ms(&config())));
            client.removing.store(hold.generation, Ordering::SeqCst);
            let covers = hold.generation <= covered;
            let done = removal::remove(
                &client,
                &clock,
                &keys(),
                hold.generation,
                &hold.version,
                &history,
                covered,
                may_send,
                give_up,
                || sleep(REQUEST_BOUND),
                fault,
            )
            .await;
            let fenced = {
                let mut o = out.lock().unwrap();
                if covers && done == Ok(Removed::Done) {
                    o.covered += 1;
                }
                match done {
                    Ok(Removed::Done) => o.removed += 1,
                    Ok(Removed::Unfinished) => o.unfinished += 1,
                    Ok(Removed::Changed) => o.changed += 1,
                    Err(_) => o.fenced += 1,
                }
                done.is_err()
            };
            if fenced && valid() {
                let _ = owners.release(&hold).await;
            }
        }
        // Frozen (a lapse or a pause): a new process, once the old lease
        // is fenced and a removal's mark can no longer be this one's.
        sleep(Duration::from_millis(config().ttl_ms() + 2_000)).await;
    }
}

/// An acquirer: wakes the actor now and then.
async fn acquirer(
    who: &'static str,
    seed: u64,
    skew: i64,
    env: SimEnv,
    fault: Fault,
    out: Arc<Mutex<Outcome>>,
) {
    let mut rng = Rng::new(seed);
    let clock = SkewedClock {
        global: move || env.now(),
        skew_ms: skew,
    };
    let owners = Owners::new(
        Client::plain().await,
        SkewedClock {
            global: move || env.now(),
            skew_ms: skew,
        },
        who,
        format!("{who}0"),
        NODES,
        config(),
    );
    let mut client = Client::plain().await;
    client.out = Some(Arc::clone(&out));
    let mut txid = 1_000u64;
    loop {
        // Busy now and then, quiet for longer than the age now and then.
        let quiet = if rng.chance(25) {
            2_000 + rng.below(6_000)
        } else {
            50 + rng.below(800)
        };
        sleep(Duration::from_millis(quiet)).await;
        let acquired = owners
            .acquire(RECORD, || true, async || first_generation(&client).await)
            .await;
        let hold = match acquired {
            Ok(hold) => hold,
            Err(AcquireError::Removing { mark, version }) => {
                if mark.stale(clock.now_ms(), &config())
                    && let Ok(Removed::Done) = finish(&client, &clock, mark, &version, fault).await
                {
                    out.lock().unwrap().finished += 1;
                }
                continue;
            }
            Err(_) => continue,
        };
        out.lock().unwrap().holds(who, hold.generation);
        // Half the holds write: a segment of their own generation.
        let wrote = rng.chance(50);
        if wrote {
            txid += 1;
            let key = format!(
                "{HISTORY}{}",
                segment_key(&Segment {
                    id: SegmentId {
                        generation: hold.generation,
                        txid,
                    },
                    parent_generation: hold.generation,
                })
            );
            let _ = client.ep.put(&key, Vec::new()).await;
        }
        sleep(Duration::from_millis(rng.below(400))).await;
        out.lock().unwrap().releases(who);
        let landed = release(&owners, &hold, who, &out).await;
        if wrote {
            // ADR 0054, amendment 16: a hold that wrote over an ended
            // actor clears its entries at or below its generation after its
            // release (every writing hold here: a clear is only a hint's
            // delete, racing the removals' and the finishers' own).
            client.removing.store(hold.generation, Ordering::SeqCst);
            removal::delete_entries(&client, ENDED, hold.generation, &|| sleep(REQUEST_BOUND))
                .await;
            client.removing.store(u64::MAX, Ordering::SeqCst);
            out.lock().unwrap().cleared += 1;
        } else if landed {
            // The entry the release of an ended-shaped actor writes, once
            // it landed (or was read back so): never for a release
            // another write superseded.
            let _ = client
                .ep
                .put(&format!("{ENDED}{:020}", hold.generation), Vec::new())
                .await;
        }
    }
}

/// A finisher, as the removal pass: a stale mark it finds is finished;
/// `f2` is paused now and then between its read and its claim.
async fn finisher(
    who: &'static str,
    seed: u64,
    skew: i64,
    env: SimEnv,
    fault: Fault,
    out: Arc<Mutex<Outcome>>,
) {
    let mut rng = Rng::new(seed);
    let clock = SkewedClock {
        global: move || env.now(),
        skew_ms: skew,
    };
    let mut client = Client::plain().await;
    client.out = Some(Arc::clone(&out));
    loop {
        sleep(Duration::from_millis(200 + rng.below(1_500))).await;
        let Ok(Some((body, version))) = Bucket::get(&client, RECORD).await else {
            continue;
        };
        let Some(mark) = Mark::decode(&body) else {
            continue;
        };
        if !mark.stale(clock.now_ms(), &config()) {
            continue;
        }
        if who == "f2" && rng.chance(50) {
            sleep(Duration::from_millis(500 + rng.below(4_500))).await;
        }
        if let Ok(Removed::Done) = finish(&client, &clock, mark, &version, fault).await {
            out.lock().unwrap().finished += 1;
        }
    }
}

/// The node that kept the actor's database from before its delete: once
/// a removal has run, it wakes the actor, and over an empty history
/// decides whether to adopt its file.
async fn local(seed: u64, skew: i64, env: SimEnv, variant: Variant, out: Arc<Mutex<Outcome>>) {
    let mut rng = Rng::new(seed);
    let owners = Owners::new(
        Client::plain().await,
        SkewedClock {
            global: move || env.now(),
            skew_ms: skew,
        },
        "l",
        "l0",
        NODES,
        config(),
    );
    let client = Client::plain().await;
    loop {
        sleep(Duration::from_millis(300 + rng.below(1_000))).await;
        if out.lock().unwrap().removed == 0 {
            continue;
        }
        let Ok(hold) = owners
            .acquire(RECORD, || true, async || first_generation(&client).await)
            .await
        else {
            continue;
        };
        out.lock().unwrap().holds("l", hold.generation);
        let listed = wasmkeep_cluster::store::Store::list(&client, HISTORY).await;
        let floor = gf::read(&client, FLOOR).await;
        if let (Ok(listed), Ok((floor, _))) = (listed, floor)
            && listed.is_empty()
        {
            let adopts =
                variant == Variant::AdoptsLocal || removal::adopts_local(true, floor.generation);
            let mut o = out.lock().unwrap();
            o.local_checked += 1;
            if adopts {
                o.violations.push(format!(
                    "l adopted its database from before the delete over an empty history \
                     (generation floor {})",
                    floor.generation
                ));
            }
        }
        out.lock().unwrap().releases("l");
        release(&owners, &hold, "l", &out).await;
        // Its file is set aside or replaced by now: once is the case.
        return;
    }
}

fn broken(o: &Outcome) -> Option<String> {
    o.violations.first().cloned()
}

#[test]
fn removals_never_reuse_a_generation_or_lose_a_hold() {
    let range = only_seed().map_or(0..seeds(), |s| s..s + 1);
    let mut total = Outcome::default();
    for seed in range {
        let o = simulate(seed, Variant::Correct, Duration::from_secs(150));
        if let Some(why) = broken(&o) {
            panic!("seed {seed}: {why}; {:?}", o.acquired);
        }
        total.removed += o.removed;
        total.unfinished += o.unfinished;
        total.changed += o.changed;
        total.fenced += o.fenced;
        total.finished += o.finished;
        total.lapses += o.lapses;
        total.pauses += o.pauses;
        total.deaths += o.deaths;
        total.local_checked += o.local_checked;
        total.cleared += o.cleared;
        total.read_back += o.read_back;
        total.covered += o.covered;
        total.round_restarts += o.round_restarts;
    }
    eprintln!("totals: {total:?}");
    if only_seed().is_none() {
        assert!(total.removed > 0, "no removal finished: {total:?}");
        assert!(total.finished > 0, "no mark was finished: {total:?}");
        assert!(
            total.unfinished > 0,
            "no removal stopped after its mark: {total:?}"
        );
        assert!(
            total.changed > 0,
            "no mark was refused after a takeover: {total:?}"
        );
        assert!(
            total.fenced > 0,
            "no removal stopped at its fence: {total:?}"
        );
        assert!(
            total.pauses > 0 && total.deaths > 0 && total.lapses > 0,
            "{total:?}"
        );
        assert!(
            total.local_checked > 0,
            "l never woke the removed actor: {total:?}"
        );
        assert!(total.cleared > 0, "no acquirer cleared entries: {total:?}");
        assert!(
            total.read_back > 0,
            "no release was read back after its answer was lost: {total:?}"
        );
        assert!(
            total.covered > 0,
            "no removal relied on its round's raise of the floor: {total:?}"
        );
        assert!(
            total.round_restarts > 0,
            "the remover never restarted inside a round: {total:?}"
        );
    }
}

#[test]
fn each_broken_removal_rule_is_caught() {
    for variant in [
        Variant::FloorAfterMark,
        Variant::Unclaimed,
        Variant::Unfenced,
        Variant::AdoptsLocal,
        Variant::CoverTrusted,
        Variant::MarkRepeated,
    ] {
        let caught = (0..seeds().max(200)).find_map(|seed| {
            broken(&simulate(seed, variant, Duration::from_secs(150))).map(|why| (seed, why))
        });
        let Some((seed, why)) = caught else {
            panic!("{variant:?} was never caught");
        };
        eprintln!("{variant:?} caught on seed {seed}: {why}");
    }
}
