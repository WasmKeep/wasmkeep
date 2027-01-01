//! A tenure with a witness (ADR 0046) on the real replica: the fault store
//! as the bucket, the real witness store (over a disk in memory) behind a
//! test double of the calls.

use crate::replica::Frozen;
use std::collections::BTreeMap;
use std::sync::Mutex as SyncMutex;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use futures_util::future::BoxFuture;
use wasmkeep_cluster::recorded_head::{self as rh, Position};
use wasmkeep_cluster::witness::{self as wire, Answer, Disk, STORE_BYTES, Store, StoreId};
use wasmkeep_storage::ltx::DbChecksum;
use wasmkeep_storage::wal::Changes;

use super::{PutFaults, faulty};
use crate::cluster::LeaseView;
use crate::replica::WitnessAppend;
use crate::replica::{
    EMPTY, Outcome, PeerLevel, PeriodicOutcome, Replica, ReplicaError, Rewrite, Standing,
    UPLOAD_IDLE, Why, WitnessCalls,
};
use std::sync::Arc;

/// A disk that never fails: what the store's own tests cover is not
/// repeated here.
#[derive(Debug, Default)]
struct Memory(BTreeMap<String, Vec<u8>>);
impl Disk for Memory {
    fn files(&mut self) -> Result<BTreeMap<String, Vec<u8>>, wire::Error> {
        Ok(self.0.clone())
    }
    fn stage(&mut self, key: &str, bytes: &[u8]) -> Result<(), wire::Error> {
        self.0.insert(key.into(), bytes.to_vec());
        Ok(())
    }
    fn sync_file(&mut self, _: &str) -> Result<(), wire::Error> {
        Ok(())
    }
    fn sync_directory(&mut self) -> Result<(), wire::Error> {
        Ok(())
    }
    fn remove(&mut self, key: &str) -> Result<(), wire::Error> {
        self.0.remove(key);
        Ok(())
    }
}

const STORE: StoreId = StoreId([7; 16]);

/// How the double answers an append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// The real store's answer.
    Store,
    NoRoom,
    Error,
    Silent,
    /// The store holds the segment, and its answer never comes.
    HeldUnanswered,
}

/// The witness: the real store, answering as `mode` says; `on_append`
/// runs before each answer (the lease lapsing during the round trip).
#[derive(Default)]
struct Witness {
    store: SyncMutex<Option<Store<Memory>>>,
    mode: SyncMutex<Option<Mode>>,
    appends: std::sync::atomic::AtomicU32,
    landed: SyncMutex<Vec<u64>>,
    /// Every position a `landed` was told, with its tenure's generation.
    told: SyncMutex<Vec<(u64, wire::Position)>>,
    /// A store of 0.13.0: its node does not announce `witness-open`, and
    /// it refuses a landing at a position of an earlier generation than
    /// the tenure's.
    v0_13_0: std::sync::atomic::AtomicBool,
    /// How often the owner asked whether it announces `witness-open`.
    open_asked: std::sync::atomic::AtomicU32,
    /// `landed` never answers.
    landed_silent: std::sync::atomic::AtomicBool,
    /// `landed` answers only once this is not set.
    landed_waits: tokio::sync::watch::Sender<bool>,
    /// How often `landed` was asked, answered or not.
    landed_asked: std::sync::atomic::AtomicU32,
    /// A witness of 0.12.0: it does not announce `witness-landings`.
    old: std::sync::atomic::AtomicBool,
    on_append: SyncMutex<Option<Box<dyn Fn() + Send + Sync>>>,
    /// The owner's node tends its tenures (the app's floor allows it).
    tends: std::sync::atomic::AtomicBool,
    /// Its node publishes another store id.
    other_store: std::sync::atomic::AtomicBool,
    /// The rewrites the owner asked its node for.
    rewrites: SyncMutex<Vec<Why>>,
    /// What holds that ended left to the owner's node.
    kept: SyncMutex<Vec<Frozen>>,
}

impl std::fmt::Debug for Witness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Witness").finish_non_exhaustive()
    }
}

impl Witness {
    fn new() -> Arc<Self> {
        let w = Self::default();
        *w.store.lock().unwrap() =
            Some(Store::open(Memory::default(), STORE, STORE_BYTES).unwrap());
        *w.mode.lock().unwrap() = Some(Mode::Store);
        Arc::new(w)
    }
    fn set(&self, mode: Mode) {
        *self.mode.lock().unwrap() = Some(mode);
    }
    fn held_bytes(&self) -> usize {
        self.store.lock().unwrap().as_ref().unwrap().bytes()
    }
}

impl WitnessCalls for Arc<Witness> {
    fn takes_late_landings(&self, _: rh::Witness) -> bool {
        !self.old.load(SeqCst)
    }
    fn opens_earlier(&self, _: rh::Witness) -> bool {
        self.open_asked.fetch_add(1, SeqCst);
        !self.v0_13_0.load(SeqCst)
    }
    fn tends(&self) -> bool {
        self.tends.load(SeqCst)
    }
    fn may_resume(&self) -> BoxFuture<'static, bool> {
        let tends = self.tends.load(SeqCst);
        Box::pin(async move { tends })
    }
    fn keep(&self, frozen: Frozen) {
        self.kept.lock().unwrap().push(frozen);
    }
    fn standing(&self, _: rh::Witness) -> Standing {
        if self.other_store.load(SeqCst) {
            Standing::OtherStore
        } else {
            Standing::Here
        }
    }
    fn rewrite(&self, request: Rewrite) -> BoxFuture<'static, Outcome> {
        self.rewrites.lock().unwrap().push(request.why);
        Box::pin(async { Outcome::Not })
    }
    fn append(
        &self,
        _: rh::Witness,
        a: WitnessAppend,
    ) -> BoxFuture<'static, Result<Answer, String>> {
        let me = Arc::clone(self);
        let a = a.into_wire();
        Box::pin(async move {
            me.appends.fetch_add(1, SeqCst);
            if let Some(f) = me.on_append.lock().unwrap().as_ref() {
                f();
            }
            let mode = me.mode.lock().unwrap().unwrap();
            match mode {
                Mode::Store => me
                    .store
                    .lock()
                    .unwrap()
                    .as_mut()
                    .unwrap()
                    .append(STORE, a)
                    .map_err(|e| format!("{e:?}")),
                Mode::NoRoom => Ok(Answer::NoRoom),
                Mode::Error => Err("disk".into()),
                Mode::Silent => std::future::pending().await,
                Mode::HeldUnanswered => {
                    let held = me.store.lock().unwrap().as_mut().unwrap().append(STORE, a);
                    assert_eq!(held, Ok(Answer::Held));
                    std::future::pending().await
                }
            }
        })
    }
    fn landed(
        &self,
        _: rh::Witness,
        actor: String,
        generation: u64,
        at: wire::Position,
    ) -> BoxFuture<'static, Result<(), String>> {
        let me = Arc::clone(self);
        Box::pin(async move {
            me.landed_asked.fetch_add(1, SeqCst);
            if me.landed_silent.load(SeqCst) {
                return std::future::pending().await;
            }
            let mut waits = me.landed_waits.subscribe();
            let _ = waits.wait_for(|waits| !waits).await;
            me.landed.lock().unwrap().push(at.txid);
            me.told.lock().unwrap().push((generation, at));
            if me.v0_13_0.load(SeqCst) && at.generation != generation {
                return Err("Invalid".into());
            }
            me.store
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .landed(STORE, &actor, generation, at)
                .map_err(|e| format!("{e:?}"))
        })
    }
}

fn witness_ref() -> rh::Witness {
    rh::Witness {
        node: rh::NodeName::new("w").unwrap(),
        store: rh::StoreId(STORE.0),
    }
}

/// A replica at an empty history over the fault store, its hold naming
/// the witness, with the level started. Uploads get the default bounds,
/// so a bucket held still does not fail them within these tests.
async fn peer_held(
    dir: &std::path::Path,
    view: LeaseView,
) -> (Replica, Arc<PutFaults>, Arc<Witness>) {
    let (mut r, store) = faulty(dir, 0, 0).await;
    r.upload_idle = UPLOAD_IDLE;
    r.head = EMPTY;
    r.checksum = DbChecksum::from_value(0);
    r.db_path = dir.join("a.db");
    assert!(view.name_witness(witness_ref()));
    r.lease = view;
    let w = Witness::new();
    let level = PeerLevel {
        witness: witness_ref(),
        calls: Arc::new(Arc::clone(&w)),
    };
    assert!(r.start_peer_held(level));
    (r, store, w)
}

/// Changes after checksum `n`, to `n + 1`, of `kib` KiB in 64 KiB pages.
fn step(n: u64, kib: u32) -> Changes {
    let pages = kib.div_ceil(64).max(1);
    Changes {
        commit: pages,
        page_size: 65_536,
        pages: (1..=pages).map(|p| (p, noise(n, p))).collect(),
        pre_apply: DbChecksum::from_value(n),
        post_apply: DbChecksum::from_value(n + 1),
    }
}

/// A page that does not compress: an LTX file is about its pages' size.
fn noise(n: u64, page: u32) -> Vec<u8> {
    let mut x = (n << 32 | u64::from(page)) | 1;
    (0..65_536)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn at(txid: u64) -> Position {
    Position::Known {
        generation: 1,
        txid,
        checksum: DbChecksum::from_value(txid).value(),
    }
}

const PATIENCE: Duration = Duration::from_secs(25);

/// Asserts `fut` does not finish within `wait` (a write held at a bound,
/// a reset behind the backlog), then runs `release` and lets it finish.
async fn held_until<F: std::future::Future>(
    fut: F,
    wait: Duration,
    what: &str,
    release: impl FnOnce(),
) -> F::Output {
    tokio::pin!(fut);
    assert!(
        tokio::time::timeout(wait, &mut fut).await.is_err(),
        "{what}"
    );
    release();
    tokio::time::timeout(PATIENCE, fut).await.unwrap()
}

/// The segments the bucket holds.
async fn wal_keys(store: &PutFaults) -> Vec<String> {
    use futures_util::StreamExt as _;
    use object_store::ObjectStore as _;
    store
        .inner
        .list(None)
        .map(|m| m.unwrap().location.to_string())
        .filter(|k| std::future::ready(k.contains("/wal/")))
        .collect()
        .await
}

/// Many segments land while the witness has not answered the first landing: it is
/// asked nothing meanwhile, and once it answers it is told of the last alone. Told of
/// each at once, a node with some hundred actors took every connection of the witness's
/// port after its bucket had been away (#1130), and no other node reached it.
#[tokio::test]
async fn landings_are_told_one_at_a_time_and_the_last_counts() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.landed_waits.send_replace(true);
    for n in 0..8 {
        let step = step(n, 64);
        let shipped = tokio::time::timeout(PATIENCE, r.ship(&step)).await;
        shipped.unwrap().unwrap();
    }
    tokio::time::timeout(PATIENCE, async {
        while wal_keys(&store).await.len() < 8 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    // The uploader tells right after a landing; a call would have begun by then.
    assert!(r.drain_backlog(None).await.unwrap());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(w.landed_asked.load(SeqCst), 1, "asked beside the first");
    w.landed_waits.send_replace(false);
    tokio::time::timeout(PATIENCE, async {
        while w.held_bytes() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let told = w.landed.lock().unwrap().clone();
    // The first call says how far the bucket was when it began: more than one
    // segment, if they landed close together.
    assert!(told[0] < 8, "{told:?}");
    assert_eq!((told.last(), told.len()), (Some(&8), 2), "{told:?}");
}

/// The runtime that told a landing is gone, or its task panicked: the next landing is
/// told by another. And one that ended by itself does not stop the one after it.
#[test]
fn who_tells_the_landings_is_one_at_a_time_and_replaced_when_cut() {
    let telling = Arc::new(crate::replica::peer::Telling::default());
    let w = witness_ref();
    let mut first = telling.add(w, 1).expect("nobody is at work");
    assert!(telling.add(w, 3).is_none(), "one is");
    assert!(telling.add(w, 2).is_none());
    assert_eq!(first.next(), Some((w, 3)), "the last stands for all");
    assert!(telling.add(w, 4).is_none());
    drop(first);
    let mut second = telling.add(w, 5).expect("the first was cut");
    assert_eq!(second.next(), Some((w, 5)));
    assert_eq!(second.next(), None);
    let third = telling.add(w, 6).expect("the second is done");
    drop(second);
    assert!(telling.add(w, 7).is_none(), "the third is at work");
    drop(third);
}

/// More actors land than one witness is told of at once: the others wait for a turn, and
/// tell what is the newest then. No write waits for them.
#[tokio::test]
async fn one_witness_is_told_of_so_many_landings_at_once_and_no_more() {
    use crate::replica::peer::{LANDINGS_AT_ONCE, Telling};
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.landed_waits.send_replace(true);
    let calls: Arc<dyn WitnessCalls> = Arc::new(Arc::clone(&w));
    let tell = |telling: &Arc<Telling>, n: usize| {
        let teller = telling.add(witness_ref(), 1).unwrap();
        tokio::spawn(teller.tell(Arc::clone(&calls), format!("many/{n}"), 1))
    };
    let mut told = Vec::new();
    for n in 0..LANDINGS_AT_ONCE {
        told.push(tell(&Arc::default(), n));
    }
    tokio::time::timeout(PATIENCE, async {
        while w.landed_asked.load(SeqCst) < u32::try_from(LANDINGS_AT_ONCE).unwrap() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let waiting: Arc<Telling> = Arc::default();
    told.push(tell(&waiting, LANDINGS_AT_ONCE));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(waiting.add(witness_ref(), 9).is_none(), "it waits");
    assert_eq!(w.landed_asked.load(SeqCst) as usize, LANDINGS_AT_ONCE);
    // A write goes to the same witness meanwhile.
    let step = step(0, 64);
    let shipped = tokio::time::timeout(Duration::from_secs(5), r.ship(&step)).await;
    shipped.unwrap().unwrap();
    w.landed_waits.send_replace(false);
    for one in told {
        tokio::time::timeout(PATIENCE, one).await.unwrap().unwrap();
    }
    let told = w.landed.lock().unwrap().clone();
    assert_eq!(told.iter().filter(|at| **at == 9).count(), 1, "{told:?}");
}

/// Others have every turn, for longer than any call of theirs takes, and this actor writes
/// nothing more: no later landing says what this one does. It stays due, and once it has
/// its turn the witness has nothing left of the actor. With `ended` its hold is over
/// before that, too.
async fn a_landing_waits_for_its_turn(ended: bool) {
    use crate::replica::peer::{LANDINGS_AT_ONCE, landing_turns};
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    let turns = landing_turns(witness_ref().store);
    let all = u32::try_from(LANDINGS_AT_ONCE).unwrap();
    let taken = turns.acquire_many(all).await.unwrap();
    let last = step(0, 64);
    let shipped = tokio::time::timeout(PATIENCE, r.ship(&last)).await;
    shipped.unwrap().unwrap();
    assert!(r.drain_backlog(None).await.unwrap());
    assert_eq!(wal_keys(&store).await.len(), 1);
    let r = (!ended).then_some(r);
    tokio::time::pause();
    for _ in 0..60 {
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
    }
    tokio::time::resume();
    assert_eq!(w.landed_asked.load(SeqCst), 0, "told without a turn");
    assert!(w.held_bytes() > 0);
    drop(taken);
    tokio::time::timeout(Duration::from_secs(5), async {
        while w.held_bytes() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the witness kept what the bucket has");
    assert_eq!(w.landed.lock().unwrap().as_slice(), [1], "told once");
    drop(r);
}

#[tokio::test]
async fn a_landing_without_a_turn_stays_due() {
    a_landing_waits_for_its_turn(false).await;
}

#[tokio::test]
async fn the_last_landing_of_a_hold_stays_due_without_a_turn() {
    a_landing_waits_for_its_turn(true).await;
}

/// The witness answers nobody and more landings wait than there are turns: each has its
/// call, which ends after a second, and then no task is left. A witness that is gone or
/// replaced is the same, only sooner. So the wait ends by itself, and never spins.
#[tokio::test(start_paused = true)]
async fn landings_to_a_silent_witness_come_to_an_end() {
    use crate::replica::peer::{LANDINGS_AT_ONCE, Telling};
    let w = Witness::new();
    w.landed_silent.store(true, SeqCst);
    let calls: Arc<dyn WitnessCalls> = Arc::new(Arc::clone(&w));
    let actors = LANDINGS_AT_ONCE * 20;
    let begun = tokio::time::Instant::now();
    let told: Vec<_> = (0..actors)
        .map(|n| {
            let telling: Arc<Telling> = Arc::default();
            let teller = telling.add(witness_ref(), 1).unwrap();
            tokio::spawn(teller.tell(Arc::clone(&calls), format!("many/{n}"), 1))
        })
        .collect();
    for one in told {
        one.await.unwrap();
    }
    assert_eq!(
        w.landed_asked.load(SeqCst) as usize,
        actors,
        "one call each"
    );
    assert_eq!(begun.elapsed().as_secs(), 20);
}

/// The bucket held still: writes are acknowledged at the witness's
/// answer, the head moving with them, until the backlog would pass 4 MiB;
/// that write waits until a segment lands.
#[tokio::test]
async fn writes_are_acknowledged_with_the_bucket_stalled_until_4_mib() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    store.gate_next.store(100, SeqCst);
    // Four segments of 960 KiB: 3.75 MiB, within the bound.
    for n in 0..4 {
        tokio::time::timeout(PATIENCE, r.ship(&step(n, 960)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.lease.acknowledged_head(), Some(at(n + 1)));
    }
    assert_eq!(r.head().txid, 4);
    assert!(
        wal_keys(&store).await.is_empty(),
        "the bucket holds nothing yet"
    );
    assert!(w.held_bytes() > 3 << 20);
    // The fifth would pass 4 MiB: it waits for the bucket.
    // The oldest lands: back within the bound, acknowledged on the witness.
    let fifth = step(4, 960);
    held_until(
        r.ship(&fifth),
        Duration::from_millis(500),
        "acknowledged past the bound",
        || store.open_gate(),
    )
    .await
    .unwrap();
    assert_eq!(r.lease.acknowledged_head(), Some(at(5)));
    // The rest land in order; the witness is told and drops them.
    for _ in 0..4 {
        store.open_gate();
    }
    assert!(
        tokio::time::timeout(PATIENCE, r.drain_backlog(None))
            .await
            .unwrap()
            .unwrap()
    );
    assert_eq!(wal_keys(&store).await.len(), 5);
    let started = std::time::Instant::now();
    while w.held_bytes() > 0 {
        assert!(started.elapsed() < PATIENCE, "the witness was never told");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(r.nothing_pending());
}

/// The age of the backlog's oldest segment: past 2 s, a write waits.
#[tokio::test]
async fn a_backlog_older_than_2_s_holds_the_next_write() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, _w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    store.gate_next.store(100, SeqCst);
    r.ship(&step(0, 1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    let second = step(1, 1);
    held_until(
        r.ship(&second),
        Duration::from_millis(300),
        "acknowledged with a backlog older than 2 s",
        || store.open_gate(),
    )
    .await
    .unwrap();
}

/// "No room" waits for the bucket and keeps the level; an error ends it,
/// and the witness is asked nothing more in this tenure.
#[tokio::test]
async fn no_room_waits_for_the_bucket_and_an_error_ends_the_level() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.set(Mode::NoRoom);
    store.gate_next.store(1, SeqCst);
    let first = step(0, 1);
    held_until(
        r.ship(&first),
        Duration::from_millis(300),
        "acknowledged on no room",
        || store.open_gate(),
    )
    .await
    .unwrap();
    assert_eq!(
        wal_keys(&store).await.len(),
        1,
        "acknowledged by the bucket"
    );
    w.set(Mode::Store);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 2, "the next write asked again");
    w.set(Mode::Error);
    r.ship(&step(2, 1)).await.unwrap();
    w.set(Mode::Store);
    r.ship(&step(3, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 3, "the level ended");
    assert!(r.drain_backlog(None).await.unwrap());
    assert_eq!(wal_keys(&store).await.len(), 4);
}

/// A witness that does not answer within a second: that write waits for
/// the bucket, and the level ends.
#[tokio::test]
async fn a_silent_witness_ends_the_level_after_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.set(Mode::Silent);
    let started = std::time::Instant::now();
    r.ship(&step(0, 1)).await.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(wal_keys(&store).await.len(), 1);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 1);
}

/// The witness answered "held", but the lease ran out during the round
/// trip: validity is read after the answer, under the hold cell's lock,
/// so the write is not acknowledged.
#[tokio::test]
async fn an_answer_after_the_lease_ran_out_acknowledges_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (view, validity) = LeaseView::lapsable(1);
    let (mut r, store, w) = peer_held(dir.path(), view).await;
    store.gate_next.store(100, SeqCst);
    *w.on_append.lock().unwrap() = Some(Box::new(move || validity.invalidate()));
    let shipped = r.ship(&step(0, 1)).await;
    assert!(matches!(shipped, Err(ReplicaError::Late)), "{shipped:?}");
    assert_eq!(r.lease.acknowledged_head(), Some(Position::Empty));
    assert!(r.failed().is_some());
    assert!(w.held_bytes() > 0, "the witness holds it all the same");
}

/// An upload that fails after its write was acknowledged: replication
/// stops, the hold keeps its witness (as a tail at its release) and its
/// head at what was acknowledged.
#[tokio::test]
async fn a_failed_upload_after_an_acknowledgement_keeps_the_witness() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    r.upload_idle = Duration::from_millis(200);
    // The level started under the default bounds: start it again with
    // short ones, so the failure comes quickly.
    r.peer = None;
    let level = PeerLevel {
        witness: witness_ref(),
        calls: Arc::new(Arc::clone(&w)),
    };
    assert!(r.start_peer_held(level));
    store.fail_next.store(100, SeqCst);
    r.ship(&step(0, 1)).await.unwrap();
    assert_eq!(r.lease.acknowledged_head(), Some(at(1)));
    let drained = tokio::time::timeout(PATIENCE, r.drain_backlog(None))
        .await
        .unwrap();
    assert!(drained.is_err(), "{drained:?}");
    assert!(r.failed().is_some());
    // Nothing more is shipped.
    assert!(r.ship(&step(1, 1)).await.is_err());
    let peers = r.lease.peers().unwrap();
    assert!(!peers.drained, "the backlog is on the witness only");
    let tail = peers.released_tail(1).unwrap().unwrap();
    assert!(w.held_bytes() > 0);
    // The hold ends: its node keeps what a takeover will need, the very bytes
    // that the witness has.
    drop(r);
    let mut left = w.kept.lock().unwrap();
    assert_eq!(left.len(), 1);
    let kept = left.remove(0).kept("r1".into());
    assert!(kept.is_of(&tail, "r1"));
    let mut store = w.store.lock().unwrap();
    let store = store.as_mut().unwrap();
    let base = wire::Position::default();
    let held = store.seal(STORE, &kept_actor(&kept), 1, base).unwrap();
    assert_eq!(
        kept.above(base),
        wasmkeep_cluster::takeover::Sealed::Tail(held)
    );
}

fn kept_actor(kept: &wasmkeep_cluster::owner_tail::Kept) -> String {
    match kept.above(wire::Position::default()) {
        wasmkeep_cluster::takeover::Sealed::Tail(t) => t[0].actor.clone(),
        other => panic!("{other:?}"),
    }
}

/// A hold that ends with one write that nobody acknowledged, the acknowledged ones
/// before it in the bucket: its release names the witness all the same, so its node
/// keeps that nothing is owed. Without that, the next takeover waits for a witness
/// that has nothing anybody was promised.
#[tokio::test]
async fn a_hold_that_ends_with_nothing_acknowledged_left_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    store.hold_segments(2);
    r.ship(&step(0, 1)).await.unwrap();
    // Held by the witness, its answer lost: it waits for the bucket.
    w.set(Mode::HeldUnanswered);
    let second = step(1, 1);
    let shipped = tokio::time::timeout(Duration::from_millis(1_500), r.ship(&second)).await;
    assert!(shipped.is_err(), "acknowledged by nobody: {shipped:?}");
    // The first lands; the bucket does not answer for the second.
    store.open_gate();
    let at = wasmkeep_cluster::replication::SegmentId {
        generation: 1,
        txid: 1,
    };
    let first = r.lands(at).expect("a backlog");
    assert!(tokio::time::timeout(PATIENCE, first).await.unwrap());
    let peers = r.lease.peers().unwrap();
    let tail = peers.released_tail(1).unwrap().unwrap();
    drop(r);
    let mut left = w.kept.lock().unwrap();
    assert_eq!(left.len(), 1, "nothing says that the witness has nothing");
    let kept = left.remove(0).kept("r1".into());
    assert!(kept.is_of(&tail, "r1") && kept.is_empty());
    // The bucket has all that was acknowledged; a listing that lacks it is behind.
    let first = wire::Position {
        generation: 1,
        txid: 1,
    };
    use wasmkeep_cluster::takeover::Sealed;
    assert_eq!(kept.above(first), Sealed::Tail(Vec::new()));
    assert_eq!(kept.above(wire::Position::default()), Sealed::Behind);
}

/// A hold that ends with everything in the bucket leaves nothing to keep.
#[tokio::test]
async fn a_drained_hold_leaves_nothing_to_keep() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    r.ship(&step(0, 1)).await.unwrap();
    assert!(r.drain_backlog(None).await.unwrap());
    drop(r);
    assert!(w.kept.lock().unwrap().is_empty());
}

/// The sidecar says the bucket has its position only when the bucket
/// acknowledged it: a write acknowledged at the witness's answer writes one
/// without the flag, over an earlier one that had it, and the segment's
/// landing later adds none.
#[tokio::test]
async fn the_sidecar_says_who_acknowledged_the_write() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    let files = wasmkeep_storage::ActorFiles::new(&r.db_path);
    let sidecar = || {
        let at = wasmkeep_storage::files::sidecar::read(&files).unwrap();
        (at.txid, at.in_bucket)
    };
    // Too large for the witness: acknowledged at its landing.
    r.ship(&step(0, 4_608)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 0, "never sent to the witness");
    assert_eq!(sidecar(), (1, true));
    // The bucket held still: acknowledged by the witness alone.
    store.hold_segments(1);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 1);
    assert_eq!(wal_keys(&store).await.len(), 1);
    assert_eq!(sidecar(), (2, false));
    store.open_gate();
    assert!(r.drain_backlog(None).await.unwrap());
    assert_eq!(sidecar(), (2, false));
    // A reset waits for the bucket.
    let all = Changes {
        pre_apply: DbChecksum::from_value(0),
        ..step(2, 1)
    };
    r.ship_reset(all).await.unwrap();
    assert_eq!(sidecar(), (3, true));
}

/// A reset and a snapshot run only on an empty backlog, and a drained
/// tenure releases no witness.
#[tokio::test]
async fn a_reset_waits_for_the_backlog_and_drains_the_hold() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, _w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    assert!(r.lease.peers().unwrap().drained, "nothing queued yet");
    store.gate_next.store(1, SeqCst);
    r.ship(&step(0, 1)).await.unwrap();
    assert!(!r.lease.peers().unwrap().drained);
    assert!(!r.snapshot_due() || r.backlog_empty());
    let all = Changes {
        pre_apply: DbChecksum::from_value(0),
        ..step(1, 1)
    };
    held_until(
        r.ship_reset(all),
        Duration::from_millis(300),
        "a reset ahead of the backlog",
        || store.open_gate(),
    )
    .await
    .unwrap();
    assert!(r.backlog_empty());
    let peers = r.lease.peers().unwrap();
    assert!(peers.drained);
    assert_eq!(peers.released_tail(1), Ok(None));
    assert_eq!(wal_keys(&store).await.len(), 2);
}

/// "No room" in a tenure the witness holds writes of: the next write is
/// held again, not refused for the segment the witness never had.
#[tokio::test]
async fn after_no_room_the_next_write_is_held_again() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    r.ship(&step(0, 1)).await.unwrap();
    w.set(Mode::NoRoom);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(
        wal_keys(&store).await.len(),
        2,
        "acknowledged at its landing"
    );
    w.set(Mode::Store);
    store.hold_segments(1);
    r.ship(&step(2, 1)).await.unwrap();
    assert_eq!(r.lease.acknowledged_head(), Some(at(3)));
    assert_eq!(wal_keys(&store).await.len(), 2, "held by the witness alone");
    assert_eq!(w.appends.load(SeqCst), 3);
    store.open_gate();
    assert!(r.drain_backlog(None).await.unwrap());
}

/// Once the level ended, every write is acknowledged at its landing and
/// never waits for the witness: a witness that does not answer `landed`
/// adds nothing to a write.
#[tokio::test]
async fn after_the_level_ends_a_write_never_waits_for_the_witness() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.landed_silent.store(true, SeqCst);
    w.set(Mode::Error);
    for n in 0..3 {
        let started = std::time::Instant::now();
        r.ship(&step(n, 1)).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "write {n} waited {:?}",
            started.elapsed()
        );
    }
    assert_eq!(w.appends.load(SeqCst), 1, "the level ended at the first");
    assert_eq!(wal_keys(&store).await.len(), 3);
}

/// What the witness held when the level ended is still told once it
/// lands, so the witness does not keep it for good.
#[tokio::test]
async fn what_the_witness_held_when_the_level_ended_is_dropped_once_landed() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    store.hold_segments(1);
    r.ship(&step(0, 1)).await.unwrap();
    assert!(w.held_bytes() > 0, "held by the witness alone");
    w.set(Mode::Error);
    let second = step(1, 1);
    held_until(
        r.ship(&second),
        Duration::from_millis(300),
        "acknowledged with the level ended and the bucket held",
        || store.open_gate(),
    )
    .await
    .unwrap();
    assert!(r.drain_backlog(None).await.unwrap());
    let started = std::time::Instant::now();
    while w.held_bytes() > 0 {
        assert!(started.elapsed() < PATIENCE, "the witness was never told");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A witness that held a segment but whose answer never came: the level
/// ends, and no append follows to carry that segment's landing. It is told
/// all the same, or the witness would keep the bytes for good.
#[tokio::test]
async fn a_segment_held_with_no_answer_is_dropped_once_landed() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.set(Mode::HeldUnanswered);
    r.ship(&step(0, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 1);
    let started = std::time::Instant::now();
    while w.held_bytes() > 0 {
        assert!(
            started.elapsed() < PATIENCE,
            "the witness was never told of the landing it was owed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(w.landed.lock().unwrap().as_slice(), [1]);
    // That landing is the last segment the witness was asked to hold: it
    // holds nothing later, and the tenure's later writes cost it no call.
    for n in 1..4 {
        r.ship(&step(n, 1)).await.unwrap();
    }
    assert!(r.drain_backlog(None).await.unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(w.appends.load(SeqCst), 1);
    assert_eq!(w.landed.lock().unwrap().as_slice(), [1]);
}

/// A witness that does not announce `witness-landings` (0.12.0) is told
/// nothing outside the level: neither a landing owed after the level
/// ended, nor the last one at the end of the hold. Its store could record
/// such a landing at its tenure's base, and then refuse to open.
#[tokio::test]
async fn a_witness_without_the_word_is_told_no_landing_outside_the_level() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.old.store(true, SeqCst);
    w.set(Mode::HeldUnanswered);
    r.ship(&step(0, 1)).await.unwrap();
    r.ship(&step(1, 1)).await.unwrap();
    assert!(r.drain_backlog(None).await.unwrap());
    drop(r);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(w.landed.lock().unwrap().is_empty());
    assert!(w.held_bytes() > 0, "as with an owner of 0.12.0");
}

/// A landing the witness never heard of (its `landed` got no answer) is
/// told once more when the hold ends: nothing else of the tenure would
/// drop those bytes.
#[tokio::test]
async fn the_end_of_the_hold_tells_the_last_landing_once_more() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    w.landed_silent.store(true, SeqCst);
    r.ship(&step(0, 1)).await.unwrap();
    r.ship(&step(1, 1)).await.unwrap();
    assert!(r.drain_backlog(None).await.unwrap());
    assert!(w.held_bytes() > 0, "the landings were lost");
    w.landed_silent.store(false, SeqCst);
    drop(r);
    let started = std::time::Instant::now();
    while w.held_bytes() > 0 {
        assert!(
            started.elapsed() < PATIENCE,
            "the end of the hold told the witness nothing"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(w.landed.lock().unwrap().as_slice(), [2]);
}

/// A reset goes to the bucket alone: the witness is told it landed before
/// the next append, so the level goes on (the next write is held by the
/// witness with the bucket held still).
#[tokio::test]
async fn a_reset_keeps_the_level() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    r.ship(&step(0, 1)).await.unwrap();
    let all = Changes {
        pre_apply: DbChecksum::from_value(0),
        ..step(1, 1)
    };
    tokio::time::timeout(PATIENCE, r.ship_reset(all))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wal_keys(&store).await.len(), 2);
    store.hold_segments(1);
    tokio::time::timeout(Duration::from_secs(2), r.ship(&step(2, 1)))
        .await
        .expect("held by the witness, not waiting for the held bucket")
        .unwrap();
    assert_eq!(r.lease.acknowledged_head(), Some(at(3)));
    assert_eq!(w.appends.load(SeqCst), 2);
    assert_eq!(wal_keys(&store).await.len(), 2, "held by the witness alone");
    store.open_gate();
    assert!(r.drain_backlog(None).await.unwrap());
}

/// A segment larger than an actor's backlog bound is never sent to the
/// witness, which could never hold it within the level: it waits for the
/// bucket as after "no room", and the next write is held again.
#[tokio::test]
async fn a_segment_too_large_for_the_witness_waits_for_the_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    r.ship(&step(0, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 1);
    // 4.5 MiB of pages that do not compress.
    tokio::time::timeout(PATIENCE, r.ship(&step(1, 4_608)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(w.appends.load(SeqCst), 1, "never sent to the witness");
    assert_eq!(
        wal_keys(&store).await.len(),
        2,
        "acknowledged at its landing"
    );
    store.hold_segments(1);
    tokio::time::timeout(Duration::from_secs(2), r.ship(&step(2, 1)))
        .await
        .expect("held by the witness again")
        .unwrap();
    assert_eq!(w.appends.load(SeqCst), 2);
    store.open_gate();
    assert!(r.drain_backlog(None).await.unwrap());
}

/// `wasmkeep_witness_tenures` under the app labels `app`: the peer count,
/// then the strict count of each reason (unnamed, tail, refused, ended).
fn tenures(app: &str) -> (u64, [u64; 4]) {
    let all = crate::replica::tenure_gauges();
    let n = |suffix: &str| {
        all.iter()
            .find(|(labels, _)| labels.starts_with(app) && labels.ends_with(suffix))
            .map_or(0, |(_, n)| *n)
    };
    (
        n("level=\"peer\""),
        ["unnamed", "tail", "refused", "ended"]
            .map(|r| n(&format!("level=\"strict\",reason=\"{r}\""))),
    )
}

/// The tenure gauge: a tenure at the level counts as peer until its level
/// ends (strict, `ended`); one whose record names a witness it did not
/// start on, or none, is strict from the start. A hold no longer running
/// a `peer-held` class's mode, or gone, is not counted, and the class's
/// series stay at 0.
#[tokio::test]
async fn the_tenure_gauge_follows_the_level() {
    let app = "tenant=\"gauge\",app=\"peer\"";
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    let mark = r.tenure_mark(app, true);
    r.ship(&step(0, 1)).await.unwrap();
    assert_eq!(tenures(app), (1, [0; 4]));
    // The witness errs: the level ends, the tenure is strict.
    w.set(Mode::Error);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(tenures(app), (0, [0, 0, 0, 1]));
    // A deploy switched the hold to strict: not counted.
    mark.set_peer_held(false);
    assert_eq!(tenures(app), (0, [0; 4]));
    mark.set_peer_held(true);
    drop(r);
    drop(mark);
    assert_eq!(tenures(app), (0, [0; 4]), "gone with the hold");

    // Strict from the start: a record naming a witness the level did not
    // start on, then one naming none.
    let app = "tenant=\"gauge\",app=\"strict\"";
    let (r, _store) = faulty(dir.path(), 0, 0).await;
    let unnamed = r.tenure_mark(app, true);
    assert_eq!(tenures(app), (0, [1, 0, 0, 0]));
    let mut r = r;
    let view = LeaseView::always_valid(1);
    assert!(view.name_witness(witness_ref()));
    r.lease = view;
    let refused = r.tenure_mark(app, true);
    assert_eq!(tenures(app), (0, [1, 0, 1, 0]));
    // A strict class's tenure is not counted.
    let strict_class = r.tenure_mark(app, false);
    assert_eq!(tenures(app), (0, [1, 0, 1, 0]));
    drop((unnamed, refused, strict_class));
}

/// [`peer_held`], on a node that tends its tenures.
async fn tended(dir: &std::path::Path) -> (Replica, Arc<PutFaults>, Arc<Witness>) {
    let (mut r, store) = faulty(dir, 0, 0).await;
    r.upload_idle = UPLOAD_IDLE;
    r.head = EMPTY;
    r.checksum = DbChecksum::from_value(0);
    r.db_path = dir.join("a.db");
    let view = LeaseView::always_valid(1);
    assert!(view.name_witness(witness_ref()));
    r.lease = view;
    let w = Witness::new();
    w.tends.store(true, SeqCst);
    let level = PeerLevel {
        witness: witness_ref(),
        calls: Arc::new(Arc::clone(&w)),
    };
    assert!(r.start_peer_held(level));
    (r, store, w)
}

/// A witness that errs ends the level; once it answers again, under the
/// same store id, the level comes back with nothing written to the
/// record: the store is told where the bucket is, and the next write is
/// acknowledged on it. Below the floor that allows it (a node that does
/// not tend), the level stays off for the tenure, as before.
#[tokio::test]
async fn a_level_that_ended_comes_back_on_the_witness_the_record_names() {
    let app = "tenant=\"gauge\",app=\"resume\"";
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store, w) = tended(dir.path()).await;
    let _mark = r.tenure_mark(app, true);
    r.ship(&step(0, 1)).await.unwrap();
    w.set(Mode::Error);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(tenures(app).0, 0, "the level ended");
    let asked = w.appends.load(SeqCst);
    r.ship(&step(2, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), asked, "strict while it is off");
    // The witness answers again.
    w.set(Mode::Store);
    let started = std::time::Instant::now();
    while tenures(app).0 == 0 {
        assert!(started.elapsed() < PATIENCE, "the level never came back");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // It was told where the bucket is: the tenure's last landing.
    assert_eq!(w.landed.lock().unwrap().last(), Some(&3));
    // The next write is acknowledged on it, the bucket held still.
    store.gate_next.store(100, SeqCst);
    tokio::time::timeout(Duration::from_secs(2), r.ship(&step(3, 1)))
        .await
        .expect("acknowledged on the witness, not the held bucket")
        .unwrap();
    assert_eq!(w.appends.load(SeqCst), asked + 1);
    assert!(w.held_bytes() > 0);
    assert_eq!(r.lease.acknowledged_head(), Some(at(4)));
    store.open_gate();
    drop(r);

    // A node that does not tend: the level stays off.
    let app = "tenant=\"gauge\",app=\"no-resume\"";
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = peer_held(dir.path(), LeaseView::always_valid(1)).await;
    let _mark = r.tenure_mark(app, true);
    w.set(Mode::Error);
    r.ship(&step(0, 1)).await.unwrap();
    w.set(Mode::Store);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(tenures(app), (0, [0, 0, 0, 1]));
}

/// A tenure whose witness's node publishes another store id, or whose
/// record names no witness, asks its node to write the record again; and
/// a tenure that names none acknowledges at the bucket meanwhile, counted
/// as `unnamed`.
#[tokio::test]
async fn a_tenure_asks_for_its_record_to_be_written_again() {
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = tended(dir.path()).await;
    r.ship(&step(0, 1)).await.unwrap();
    // Its node came back with another disk: no more is asked of that
    // store, and the node is asked for a rewrite.
    w.other_store.store(true, SeqCst);
    let started = std::time::Instant::now();
    while w.rewrites.lock().unwrap().is_empty() {
        assert!(started.elapsed() < PATIENCE, "no rewrite was asked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(w.rewrites.lock().unwrap()[0], Why::Gone);
    let asked = w.appends.load(SeqCst);
    r.ship(&step(1, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), asked, "the level is off");
    drop(r);

    // A tenure that names no witness, tended: strict, and asking.
    let app = "tenant=\"gauge\",app=\"tended\"";
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store) = faulty(dir.path(), 0, 0).await;
    r.upload_idle = UPLOAD_IDLE;
    r.head = EMPTY;
    r.checksum = DbChecksum::from_value(0);
    r.db_path = dir.path().join("a.db");
    r.lease = LeaseView::always_valid(1);
    let w = Witness::new();
    // Not below the floor.
    assert!(!r.start_tended(Arc::new(Arc::clone(&w))));
    w.tends.store(true, SeqCst);
    assert!(r.start_tended(Arc::new(Arc::clone(&w))));
    let _mark = r.tenure_mark(app, true);
    assert_eq!(tenures(app), (0, [1, 0, 0, 0]));
    r.ship(&step(0, 1)).await.unwrap();
    assert_eq!(w.appends.load(SeqCst), 0);
    assert_eq!(r.lease.acknowledged_head(), Some(at(1)));
    let started = std::time::Instant::now();
    while w.rewrites.lock().unwrap().is_empty() {
        assert!(started.elapsed() < PATIENCE, "no rewrite was asked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(w.rewrites.lock().unwrap()[0], Why::Unnamed);
}

/// Ends the level of a tenure with no write: its witness's node is seen
/// publishing another store id, then its own again (as a node that
/// rolled is seen leaving and back). The tenure has landed nothing.
async fn level_ended_with_no_write(app: &str, w: &Witness) {
    w.other_store.store(true, SeqCst);
    let started = std::time::Instant::now();
    while tenures(app).0 != 0 {
        assert!(started.elapsed() < PATIENCE, "the level never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    w.other_store.store(false, SeqCst);
}

/// Waits until the tenure's level is back on.
async fn level_back(app: &str) {
    let started = std::time::Instant::now();
    while tenures(app).0 == 0 {
        assert!(started.elapsed() < PATIENCE, "the level never came back");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A store of 0.13.0 refuses a landing at a position of an earlier
/// generation than the tenure's. A tenure that has landed nothing of its
/// own generation does not ask it to open there: no call, so no silence,
/// no rewrite for `silent` however long it waits, and the tenure stays
/// strict. Once one write of its own generation has landed, it opens on
/// that same store.
#[tokio::test]
async fn a_store_of_0_13_0_is_not_asked_a_position_it_refuses() {
    let app = "tenant=\"gauge\",app=\"open-0-13-0\"";
    let dir = tempfile::tempdir().unwrap();
    let (mut r, _store, w) = tended(dir.path()).await;
    let _mark = r.tenure_mark(app, true);
    w.v0_13_0.store(true, SeqCst);
    level_ended_with_no_write(app, &w).await;
    // Past the silence that would name another store, on paused time.
    let asked = w.open_asked.load(SeqCst);
    tokio::time::pause();
    tokio::time::sleep(crate::replica::peer::SILENT_FOR + Duration::from_secs(30)).await;
    tokio::time::resume();
    assert!(
        w.open_asked.load(SeqCst) > asked + 30,
        "the tenure was looked at all along"
    );
    assert!(w.told.lock().unwrap().is_empty(), "no open was asked");
    assert!(
        !w.rewrites.lock().unwrap().contains(&Why::Silent),
        "taken for silent: {:?}",
        w.rewrites.lock().unwrap()
    );
    assert_eq!(tenures(app).0, 0, "strict meanwhile");
    // One write of its own generation lands (at the bucket, the level
    // being off): the store is asked there, and the level comes back.
    r.ship(&step(0, 1)).await.unwrap();
    level_back(app).await;
    let told = w.told.lock().unwrap().clone();
    let own = wire::Position {
        generation: 1,
        txid: 1,
    };
    assert!(
        !told.is_empty() && told.iter().all(|t| *t == (1, own)),
        "{told:?}"
    );
    drop(r);
}

/// The same tenure on a store whose node then announces `witness-open`
/// (rolled up to 0.13.1): read again at each try, so the open goes ahead
/// at the position of an earlier generation, and the level comes back.
#[tokio::test]
async fn a_store_that_comes_to_announce_witness_open_is_asked_to_open() {
    let app = "tenant=\"gauge\",app=\"open-rolled-up\"";
    let dir = tempfile::tempdir().unwrap();
    let (r, _store, w) = tended(dir.path()).await;
    let _mark = r.tenure_mark(app, true);
    w.v0_13_0.store(true, SeqCst);
    level_ended_with_no_write(app, &w).await;
    let asked = w.open_asked.load(SeqCst);
    let started = std::time::Instant::now();
    while w.open_asked.load(SeqCst) < asked + 2 {
        assert!(started.elapsed() < PATIENCE, "never looked at");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(w.told.lock().unwrap().is_empty());
    assert_eq!(tenures(app).0, 0);
    w.v0_13_0.store(false, SeqCst);
    level_back(app).await;
    assert_eq!(
        w.told.lock().unwrap().as_slice(),
        [(1, wire::Position::default())],
        "told the restored head, of an earlier generation"
    );
    drop(r);
}

/// The snapshots the bucket holds, by their names.
async fn snapshots(store: &PutFaults) -> Vec<String> {
    use futures_util::StreamExt as _;
    use object_store::ObjectStore as _;
    let listed = store.inner.list(None).map(|m| m.unwrap().location);
    let names = listed.filter_map(|at| {
        let at = at.to_string();
        std::future::ready(at.rsplit_once("snapshot/").map(|(_, name)| name.to_owned()))
    });
    names.collect().await
}

/// The database at `r`'s head, as an event's end copies it.
fn copy_at_head(r: &Replica) -> Changes {
    Changes {
        post_apply: r.checksum,
        ..step(0, 64)
    }
}

/// A tenure with its second segment on its way and a snapshot copied there, a
/// third segment queued behind.
async fn with_a_waiting_snapshot(
    dir: &std::path::Path,
    view: LeaseView,
) -> (
    Replica,
    Arc<PutFaults>,
    tokio::task::JoinHandle<PeriodicOutcome>,
) {
    let (mut r, store, _w) = peer_held(dir, view).await;
    r.ship(&step(0, 64)).await.unwrap();
    assert!(r.drain_backlog(None).await.unwrap());
    store.gate_next.store(100, SeqCst);
    r.ship(&step(1, 64)).await.unwrap();
    assert!(!r.backlog_empty());
    r.since_snapshot = crate::replica::SNAPSHOT_EVERY;
    assert!(r.snapshot_due());
    let job = r
        .start_periodic_snapshot(copy_at_head(&r), None)
        .await
        .unwrap();
    assert_eq!(job.position().txid, 2);
    let job = tokio::spawn(job.run());
    r.ship(&step(2, 64)).await.unwrap();
    assert_eq!(r.head().txid, 3, "the writer goes on");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!job.is_finished());
    assert!(r.snapshot_uploading());
    assert_eq!(snapshots(&store).await, Vec::<String>::new());
    (r, store, job)
}

/// Under steady writes the backlog is never empty at an event's end. A snapshot
/// is copied there all the same, at a head that only the witness has, and is sent
/// once the bucket has the segment at that head, whatever is queued behind it.
/// Another one follows in the same tenure.
#[tokio::test]
async fn a_snapshot_waits_for_its_segment_not_for_an_empty_backlog() {
    let dir = tempfile::tempdir().unwrap();
    let view = LeaseView::always_valid(1);
    let (mut r, store, job) = with_a_waiting_snapshot(dir.path(), view).await;
    // Its segment lands. The third does not.
    store.open_gate();
    assert_eq!(job.await.unwrap(), PeriodicOutcome::Created);
    assert_eq!(
        snapshots(&store).await,
        ["0000000000000002-0000000000000001.ltx"]
    );
    assert_eq!(wal_keys(&store).await.len(), 2, "the third is on its way");
    r.settle_periodic();
    assert!(!r.snapshot_uploading());
    assert_eq!(r.since_snapshot, 1, "the segment behind it stays counted");
    r.since_snapshot = crate::replica::SNAPSHOT_EVERY;
    assert!(r.snapshot_due(), "the next one, in the same tenure");
    let next = r.start_periodic_snapshot(copy_at_head(&r), None).await;
    let next = tokio::spawn(next.unwrap().run());
    store.open_gate();
    assert_eq!(next.await.unwrap(), PeriodicOutcome::Created);
    assert_eq!(snapshots(&store).await.len(), 2);
}

/// A move, a drain or a stop ends the wait at once: nothing is sent, also when
/// the segment lands after.
#[tokio::test]
async fn a_cancelled_snapshot_waits_no_more_and_sends_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let view = LeaseView::always_valid(1);
    let (r, store, job) = with_a_waiting_snapshot(dir.path(), view).await;
    r.periodic_flights.cancel(&r.address);
    let ended = tokio::time::timeout(Duration::from_secs(1), job).await;
    assert_eq!(ended.unwrap().unwrap(), PeriodicOutcome::Failed);
    store.open_gate();
    store.open_gate();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(snapshots(&store).await, Vec::<String>::new());
}

/// A reset does not wait a snapshot out that waits for its segment: it waits for
/// the backlog only.
#[tokio::test]
async fn a_reset_gives_up_a_snapshot_that_waits() {
    let dir = tempfile::tempdir().unwrap();
    let view = LeaseView::always_valid(1);
    let (mut r, store, job) = with_a_waiting_snapshot(dir.path(), view).await;
    let reset = tokio::spawn(async move { r.ship_reset(step(9, 64)).await });
    // Its segment has not landed.
    let ended = tokio::time::timeout(Duration::from_secs(1), job).await;
    assert_eq!(ended.unwrap().unwrap(), PeriodicOutcome::Failed);
    store.gate_next.store(0, SeqCst);
    store.open_gate();
    store.open_gate();
    let reset = tokio::time::timeout(Duration::from_secs(5), reset).await;
    reset.unwrap().unwrap().unwrap();
    assert_eq!(snapshots(&store).await, Vec::<String>::new());
}

/// The hold ends once its segment landed, right before its snapshot is sent: it is
/// sent by nobody.
#[tokio::test]
async fn a_snapshot_whose_hold_lapsed_meanwhile_is_not_sent() {
    let dir = tempfile::tempdir().unwrap();
    let (view, validity) = LeaseView::lapsable(1);
    let (r, store, job) = with_a_waiting_snapshot(dir.path(), view).await;
    let send = r.periodic_flights.hold_before_request_for_tests();
    store.open_gate();
    while wal_keys(&store).await.len() < 2 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!job.is_finished());
    validity.invalidate();
    send.send_replace(true);
    assert_eq!(job.await.unwrap(), PeriodicOutcome::Failed);
    assert_eq!(snapshots(&store).await, Vec::<String>::new());
}

/// The bucket takes longer than the wait may last: nothing is sent, and the next
/// try waits its time, as after any that failed.
#[tokio::test(start_paused = true)]
async fn a_snapshot_whose_segment_does_not_land_in_time_is_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let view = LeaseView::always_valid(1);
    let (mut r, store, job) = with_a_waiting_snapshot(dir.path(), view).await;
    let began = tokio::time::Instant::now();
    assert_eq!(job.await.unwrap(), PeriodicOutcome::Failed);
    assert!(began.elapsed() <= 2 * UPLOAD_IDLE);
    assert_eq!(snapshots(&store).await, Vec::<String>::new());
    r.settle_periodic();
    r.since_snapshot += 2;
    assert!(!r.snapshot_due(), "not before its time");
}

/// The room of the copies that wait: taken before a copy or not at all, given
/// back as it is encoded and when it ended; one larger than all of it goes alone.
#[test]
fn a_copy_takes_its_room_or_none() {
    let copies = crate::replica::Copies::new(100);
    let first = copies.take(60).unwrap();
    assert!(copies.take(60).is_none());
    let first = first.shrunk(30);
    let second = copies.take(60).unwrap();
    assert!(copies.take(20).is_none());
    drop((first, second));
    let large = copies.take(1_000).unwrap();
    assert!(copies.take(1).is_none());
    drop(large);
    assert!(copies.take(100).is_some());
}
