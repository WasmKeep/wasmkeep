//! The ends of a hold that acknowledges on a witness (ADR 0046), on a real
//! `ActorState`: a strict class, a witness that answers "held" at once,
//! and a bucket held still for the hold's segments.
//!
//! - A clean stop flushes the backlog first, then releases: the record
//!   names nobody.
//! - A clean stop whose backlog does not land by its deadline gives the
//!   hold up: no release that names neither the witness nor a tail is
//!   written (this app writes version 1 records, which cannot carry a
//!   tail, so the release stays pending and the record keeps naming this
//!   node).
//! - A hand-over (a drain) past its flush's deadline is busy, the hold
//!   kept.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use object_store::{ObjectStore, ObjectStoreExt};
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head as rh;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::witness::{self as wire, Answer};
use wasmkeep_runtime::{BoxError, DropCause, MailboxConfig, Mailboxes, StepOutcome};
use wasmkeep_storage::{Storage, StorageConfig};

use super::batched_state_tests::{node, state};
use super::*;
use crate::replica::tests::PutFaults;
use crate::replica::{PeerLevel, WitnessCalls};

/// A witness that holds whatever it is asked to, at once.
#[derive(Debug)]
struct Holds;
impl WitnessCalls for Holds {
    fn takes_late_landings(&self, _: wasmkeep_cluster::recorded_head::Witness) -> bool {
        true
    }
    fn opens_earlier(&self, _: rh::Witness) -> bool {
        true
    }
    fn append(
        &self,
        _: rh::Witness,
        _: crate::cluster::sealing::WitnessAppend,
    ) -> BoxFuture<'static, Result<Answer, String>> {
        Box::pin(async { Ok(Answer::Held) })
    }
    fn landed(
        &self,
        _: rh::Witness,
        _: String,
        _: u64,
        _: wire::Position,
    ) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

fn level() -> PeerLevel {
    PeerLevel {
        witness: rh::Witness {
            node: rh::NodeName::new("w").unwrap(),
            store: rh::StoreId([7; 16]),
        },
        calls: Arc::new(Holds),
    }
}

/// This node's cluster and a mailbox of states of a strict class (no step
/// before the drop: each test runs its step itself), their segments
/// uploaded to `bucket`.
struct Fixture {
    store: Arc<dyn ObjectStore>,
    cluster: Arc<Cluster>,
    mailboxes: Mailboxes<ActorState>,
    bucket: Arc<PutFaults>,
    address: ActorAddress,
    _dir: tempfile::TempDir,
}

async fn fixture() -> Fixture {
    fixture_with(false).await
}

/// [`fixture`], its states' tenures naming the witness at acquisition
/// if `switch` (the test-only switch).
async fn fixture_with(switch: bool) -> Fixture {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let cluster = node(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let (factory_storage, factory_cluster) = (storage, Arc::clone(&cluster));
    let mailboxes = Mailboxes::new_with_residency(
        MailboxConfig::default(),
        move |address: ActorAddress, residency| {
            let (storage, cluster) = (factory_storage.clone(), Arc::clone(&factory_cluster));
            async move {
                let mut s = state(address, residency, storage, cluster);
                // The level is used only by a class marked `peer-held`.
                let writes = if switch {
                    crate::apps::Writes::PeerHeld
                } else {
                    crate::apps::Writes::Strict
                };
                s.class = Arc::new(ActorClass {
                    writes,
                    ..(*s.class).clone()
                });
                s.peer_level = switch.then(level);
                Ok::<_, BoxError>(s)
            }
        },
    );
    Fixture {
        store,
        cluster,
        mailboxes,
        bucket: PutFaults::new(),
        address: ActorAddress::new("t", "c", "p").unwrap(),
        _dir: dir,
    }
}

/// Restores `s` under a hold of this node whose tenure names the witness,
/// its segments uploaded to `bucket`.
async fn restored(s: &mut ActorState, bucket: Arc<PutFaults>) {
    let cluster = s.cluster.clone().unwrap();
    let hold = LeaseHold::acquire(&cluster, &s.address).await.unwrap();
    let (view, generation) = (hold.view(), hold.generation().unwrap());
    assert!(view.name_witness(level().witness));
    let path = s.storage.db_path(s.address.class(), s.address.name());
    let mut replica = Replica::restore(&cluster, &s.address, view, generation, path, 1 << 30)
        .await
        .unwrap();
    let mut db = s
        .residency
        .retain(s.storage.open(s.address.class(), s.address.name()).unwrap());
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    assert!(
        replica
            .ship_snapshot(&all, crate::replica::SnapshotKind::First)
            .await
            .unwrap()
    );
    replica.use_store(bucket as Arc<dyn ObjectStore>);
    assert!(replica.start_peer_held(level()));
    let mut held = Held::new(hold, crate::apps::Writes::PeerHeld);
    held.restored(Arc::new(tokio::sync::Mutex::new(replica)), true);
    s.held = Some(held);
    s.db = Some(db);
}

/// One write, acknowledged on the witness.
async fn write(s: &mut ActorState) {
    let db = s.db.as_mut().unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let changes = db.take_changes().unwrap().unwrap();
    let slot = s.replica().cloned().unwrap();
    tokio::time::timeout(Duration::from_secs(5), slot.lock().await.ship(&changes))
        .await
        .expect("acknowledged with the bucket held still")
        .unwrap();
}

impl Fixture {
    async fn record(&self) -> OwnerRecord {
        let key = self
            .cluster
            .location(&self.cluster.owner_key(&self.address));
        let body = self.store.get(&key).await.unwrap().bytes().await.unwrap();
        OwnerRecord::decode(&body).unwrap()
    }

    /// Drops the state and waits until this node no longer holds it.
    async fn hibernate(&self) {
        self.mailboxes.hibernate(&self.address);
        let started = std::time::Instant::now();
        while self.cluster.holds_here(&self.address) {
            assert!(started.elapsed() < Duration::from_secs(5), "never ended");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_stop_flushes_the_backlog_then_releases() {
    let f = fixture().await;
    let bucket = Arc::clone(&f.bucket);
    let step = f
        .mailboxes
        .submit(&f.address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s, Arc::clone(&bucket)).await;
                assert!(s.peer_held());
                bucket.hold_segments(1);
                write(s).await;
                assert_ne!(
                    s.held.as_ref().unwrap().barrier_or(Dropped::Stop),
                    Barrier::Flushed
                );
                let opener = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    bucket.open_gate();
                });
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                let step = s
                    .before_drop(DropCause::Stop {
                        deadline: Some(deadline),
                        flush: true,
                    })
                    .await;
                opener.await.unwrap();
                assert_eq!(
                    s.held.as_ref().unwrap().barrier_or(Dropped::Stop),
                    Barrier::Flushed
                );
                step
            })
        })
        .await
        .unwrap();
    assert_eq!(step, StepOutcome::Ready);
    f.hibernate().await;
    let started = std::time::Instant::now();
    let released = loop {
        let r = f.record().await;
        if r.holder.is_none() || started.elapsed() > Duration::from_secs(5) {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(released.holder, None, "released once flushed");
    assert!(!released.carries());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_stop_past_its_deadline_writes_no_release_without_a_pointer() {
    let f = fixture().await;
    let bucket = Arc::clone(&f.bucket);
    let (step, held) = f
        .mailboxes
        .submit(&f.address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s, Arc::clone(&bucket)).await;
                bucket.hold_segments(10);
                write(s).await;
                let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
                let step = s
                    .before_drop(DropCause::Stop {
                        deadline: Some(deadline),
                        flush: true,
                    })
                    .await;
                (step, s.held.is_some())
            })
        })
        .await
        .unwrap();
    assert_eq!(step, StepOutcome::GaveUp);
    assert!(!held, "given up at the stop");
    f.hibernate().await;
    // Its release must keep the witness as a tail; version 1 cannot carry
    // one, so it is not written.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r = f.record().await;
    assert!(r.holder.is_some(), "a release without its pointer: {r:?}");
}

/// What a drain's hand-over and a move wait for: past its deadline with a
/// backlog, busy, the hold kept; once the backlog lands, flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_to_the_barrier_waits_for_the_backlog() {
    let f = fixture().await;
    let bucket = Arc::clone(&f.bucket);
    let (first, held, second) = f
        .mailboxes
        .submit(&f.address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s, Arc::clone(&bucket)).await;
                bucket.hold_segments(10);
                write(s).await;
                let first = s
                    .flush_to_barrier(Some(
                        tokio::time::Instant::now() + Duration::from_millis(200),
                    ))
                    .await;
                let held = s.held.as_ref().is_some_and(Held::is_valid);
                bucket.open_gate();
                let second = s
                    .flush_to_barrier(Some(tokio::time::Instant::now() + Duration::from_secs(10)))
                    .await;
                (first, held, second)
            })
        })
        .await
        .unwrap();
    assert_eq!(first, None, "flushed with the backlog not in the bucket");
    assert!(held);
    assert_eq!(second, Some(Barrier::Flushed));
    f.hibernate().await;
}

/// The switch through the real acquisition: a tenure that names the
/// witness, its first snapshot acknowledged by the bucket (nothing on the
/// witness), releases with neither field; without the switch the tenure
/// is strict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acquisition_with_the_switch_names_the_witness_and_releases_clean() {
    for switch in [true, false] {
        let f = fixture_with(switch).await;
        let (peer_held, peers) = f
            .mailboxes
            .submit(&f.address, |s: &mut ActorState| {
                Box::pin(async move {
                    s.ensure_owner().await.unwrap();
                    let db = s
                        .residency
                        .retain(s.storage.open(s.address.class(), s.address.name()).unwrap());
                    let db = s.start_replication(db).await.unwrap();
                    s.db = Some(db);
                    let peers = s.held.as_ref().unwrap().lease().view().peers().unwrap();
                    (s.peer_held(), peers)
                })
            })
            .await
            .unwrap();
        assert_eq!(peer_held, switch);
        assert_eq!(peers.witness, switch.then(|| level().witness));
        assert!(
            peers.released_tail(1).unwrap().is_none(),
            "a first snapshot puts nothing on the witness: {peers:?}"
        );
        f.hibernate().await;
        let started = std::time::Instant::now();
        let released = loop {
            let r = f.record().await;
            if r.holder.is_none() || started.elapsed() > Duration::from_secs(5) {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(released.holder, None, "switch {switch}");
        assert!(!released.carries());
    }
}

/// A tenure that names its witness and whose restore fails before anything
/// is acknowledged there: its release names neither field (the hold starts
/// drained), so no taker waits for a witness that holds nothing. Before,
/// the release kept the witness as a tail (here, in an app whose records
/// cannot carry one, it stayed pending and the record kept naming this
/// node).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_whose_restore_failed_releases_no_witness() {
    let f = fixture_with(true).await;
    // A first tenure, released: the actor has a record and a history.
    f.mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(async move {
                s.ensure_owner().await.unwrap();
                let db = s
                    .residency
                    .retain(s.storage.open(s.address.class(), s.address.name()).unwrap());
                s.db = Some(s.start_replication(db).await.unwrap());
            })
        })
        .await
        .unwrap();
    f.hibernate().await;
    let released = |f: &Fixture| {
        let key = f.cluster.location(&f.cluster.owner_key(&f.address));
        let f = (f.store.clone(), key);
        async move {
            let started = std::time::Instant::now();
            loop {
                let body = f.0.get(&f.1).await;
                let r = OwnerRecord::decode(&body.unwrap().bytes().await.unwrap()).unwrap();
                if r.holder.is_none() {
                    return r;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(5),
                    "the release never landed: {r:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    let first = released(&f).await;
    // A segment whose parent is missing: the next restore fails.
    let key = format!(
        "{}/wal/0000000000000009-{:016x}-{:016x}.ltx",
        f.cluster.history_key(&f.address),
        first.generation,
        first.generation
    );
    f.store
        .put(
            &object_store::path::Path::from(key),
            b"not a segment".to_vec().into(),
        )
        .await
        .unwrap();
    let acquired = f
        .mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(async move { s.ensure_owner().await })
        })
        .await
        .unwrap();
    assert!(
        matches!(&acquired, Err(OwnershipError::Broken(_))),
        "the restore fails: {acquired:?}"
    );
    let second = released(&f).await;
    assert_eq!(second.generation, first.generation + 1);
    assert!(!second.carries());
}

/// ADR 0046, a parked hold woken by its own process: the hold the wake
/// takes as drained (so its acquisition names a witness again instead of
/// carrying one as a tail) is one that names a witness and ended with
/// nothing acknowledged there that the bucket lacks; one parked after an
/// acknowledgement on its witness is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_hold_wakes_drained_only_with_an_empty_backlog() {
    for acknowledged_on_witness in [false, true] {
        let f = fixture().await;
        let hold = LeaseHold::acquire(&f.cluster, &f.address).await.unwrap();
        let generation = hold.generation().unwrap();
        let view = hold.view();
        assert!(view.name_witness(level().witness));
        view.verify(rh::Position::Empty).unwrap();
        if acknowledged_on_witness {
            let mut queue = wasmkeep_cluster::backlog::Queue::new();
            let at = rh::Position::Known {
                generation,
                txid: 1,
                checksum: 7,
            };
            queue.push(1, at, 8, 0, ());
            assert_eq!(
                view.answered_under(
                    &mut queue,
                    0,
                    1,
                    wire::WitnessReply::Held,
                    Duration::ZERO,
                    0
                ),
                wire::Decision::PeerHeld
            );
        }
        hold.park(&f.address);
        assert_eq!(
            f.cluster.parked_drained_of(&f.address),
            (!acknowledged_on_witness).then_some(generation),
            "acknowledged on the witness: {acknowledged_on_witness}"
        );
    }
}

/// A stale alarm hint is cleared on the bucket's word, not the witness's: while
/// the backlog is not in the bucket, the bucket's state may still name the entry
/// at that time, and an accepted loss would bring that state back. With the
/// backlog landed, the entry goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_hint_is_not_cleared_while_the_backlog_is_not_in_the_bucket() {
    const AT: u64 = 1_000;
    let f = fixture().await;
    let (bucket, cluster) = (Arc::clone(&f.bucket), Arc::clone(&f.cluster));
    let (during, passed, after) = f
        .mailboxes
        .submit(&f.address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s, Arc::clone(&bucket)).await;
                let generation = s.hold_generation().unwrap();
                // The entry that the state in the bucket names.
                cluster
                    .put_new_alarm_entry(&s.address, AT, generation)
                    .await
                    .unwrap();
                bucket.hold_segments(10);
                // The event that moved the alarm: on the witness alone.
                write(s).await;
                let passed = s.clear_stale_hint(Some(AT), Some(None)).await;
                let settle = tokio::time::Instant::now() + Duration::from_secs(5);
                assert!(cluster.alarm_deletes_done(settle).await);
                let during = cluster.alarm_entries_at(&s.address, AT, 10).await.unwrap();
                bucket.open_gate();
                let flushed = s
                    .flush_to_barrier(Some(tokio::time::Instant::now() + Duration::from_secs(10)))
                    .await;
                assert_eq!(flushed, Some(Barrier::Flushed));
                assert!(s.clear_stale_hint(Some(AT), Some(None)).await);
                let settle = tokio::time::Instant::now() + Duration::from_secs(5);
                assert!(cluster.alarm_deletes_done(settle).await);
                let after = cluster.alarm_entries_at(&s.address, AT, 10).await.unwrap();
                (during, passed, after)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        during.len(),
        1,
        "cleared with its replacement on the witness alone"
    );
    assert!(passed, "an entry left is no failed fence: the hold is kept");
    assert!(after.is_empty(), "left once the bucket has the backlog");
    f.hibernate().await;
}

/// The sweep of a deleted actor's files takes an actor for not deleted only once
/// this hold's upload ends the history in the bucket. A fence that the witness
/// alone has does not: an earlier hold's reset could still land above what the
/// bucket has, and an accepted loss would leave that as the state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fence_on_the_witness_alone_does_not_end_the_history() {
    let f = fixture().await;
    let bucket = Arc::clone(&f.bucket);
    let (held_back, held, landed) = f
        .mailboxes
        .submit(&f.address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s, Arc::clone(&bucket)).await;
                bucket.hold_segments(10);
                write(s).await;
                let by = |ms| tokio::time::Instant::now() + Duration::from_millis(ms);
                let held_back = s.ends_the_history(by(200)).await;
                let held = s.held.as_ref().is_some_and(Held::is_valid);
                bucket.open_gate();
                (held_back, held, s.ends_the_history(by(10_000)).await)
            })
        })
        .await
        .unwrap();
    assert!(!held_back, "sure of it with the fence on the witness alone");
    assert!(held, "the hold is kept: the next sweep asks again");
    assert!(landed, "sure once the bucket has the backlog");
    f.hibernate().await;
}
