#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use super::*;
use crate::actor::batched_state_tests::{node, state};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::{Storage, StorageConfig};

const IDLE: Duration = Duration::from_millis(300);
/// The key of the moves here: a rebalance's, wanted without a request.
const KEY: &str = "rebalance/k";

pub(in crate::actor) struct Fixture {
    pub(in crate::actor) mailboxes: Mailboxes<ActorState>,
    pub(in crate::actor) sockets: Arc<Sockets>,
    pub(in crate::actor) address: ActorAddress,
    pub(in crate::actor) cluster: Arc<Cluster>,
    _dir: tempfile::TempDir,
}

/// A resident `edge/e1`, its idle timeout 300 ms, and its node's sockets.
pub(super) async fn fixture() -> Fixture {
    fixture_queued(wasmkeep_runtime::MailboxConfig::default().queue_capacity).await
}

/// [`fixture`], its actor's queue holding `queue` jobs.
async fn fixture_queued(queue: usize) -> Fixture {
    fixture_over(Arc::new(object_store::memory::InMemory::new()), queue).await
}

/// [`fixture_queued`], over a bucket that may hold something.
pub(in crate::actor) async fn fixture_over(
    store: Arc<dyn object_store::ObjectStore>,
    queue: usize,
) -> Fixture {
    let cluster = node(&store).await;
    let node_cluster = Arc::clone(&cluster);
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let mailboxes: Mailboxes<ActorState> = Mailboxes::new_with_residency(
        wasmkeep_runtime::MailboxConfig {
            idle_timeout: IDLE,
            queue_capacity: queue,
            ..wasmkeep_runtime::MailboxConfig::default()
        },
        move |address: ActorAddress, residency| {
            let (storage, cluster) = (storage.clone(), Arc::clone(&cluster));
            async move {
                Ok::<_, wasmkeep_runtime::BoxError>(state(address, residency, storage, cluster))
            }
        },
    );
    let address = ActorAddress::new("t", "edge", "e1").unwrap();
    let sockets = mailboxes
        .submit(&address, |s: &mut ActorState| {
            Box::pin(async move { Arc::clone(&s.sockets) })
        })
        .await
        .unwrap();
    Fixture {
        mailboxes,
        sockets,
        address,
        cluster: node_cluster,
        _dir: dir,
    }
}

impl Fixture {
    pub(super) fn keep(&self) -> Keep {
        Arc::new(self.mailboxes.pin(&self.address).expect("resident"))
    }

    pub(super) async fn move_out(&self, token: u64, keep: &Keep) -> MoveOut {
        self.move_out_claimed(token, keep, Arc::default()).await
    }

    /// [`Self::move_out`] under `claim`.
    pub(super) async fn move_out_claimed(
        &self,
        token: u64,
        keep: &Keep,
        claim: Arc<Claim>,
    ) -> MoveOut {
        let active: Active = Arc::default();
        active.lock().unwrap().insert(KEY.into(), 7);
        let job_keep = Arc::clone(keep);
        self.mailboxes
            .submit_if_resident(&self.address, move |s: &mut ActorState| {
                Box::pin(async move {
                    s.move_out("b".into(), KEY.into(), token, active, &claim, job_keep)
                        .await
                })
            })
            .await
            .unwrap()
    }

    /// The move job, as `move_resident` queues it.
    async fn move_job(&self, token: u64, keep: &Keep) -> MoveOut {
        let active: Active = Arc::default();
        active.lock().unwrap().insert(KEY.into(), 7);
        let job_keep = Arc::clone(keep);
        self.mailboxes
            .submit_if_resident(&self.address, move |s: &mut ActorState| {
                Box::pin(s.move_job(
                    "b".into(),
                    KEY.into(),
                    token,
                    active,
                    Arc::default(),
                    job_keep,
                ))
            })
            .await
            .unwrap()
    }

    /// Resident past several idle timeouts, then gone once `slot` is
    /// removed.
    async fn kept_until_removed(&self, slot: u64) {
        tokio::time::sleep(IDLE * 3).await;
        assert!(
            self.mailboxes.contains(&self.address),
            "dropped at its idle timeout while its socket closes"
        );
        self.sockets.remove(slot);
        let started = std::time::Instant::now();
        while self.mailboxes.contains(&self.address) {
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "kept once its slot went"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// A move job that finds a socket still reserved closes the accepted
/// ones and ends busy: the actor outlives its idle timeout after the
/// attempt let its own pin go, until that slot is removed (its close
/// event delivered), and is then dropped at its idle timeout as usual.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_the_move_job_closes_keeps_its_actor_resident_until_its_slot_goes() {
    let f = fixture().await;
    let conn = f.sockets.open(f.address.clone()).unwrap();
    f.sockets.accept(conn.id);
    let keep = f.keep();
    let out = f.move_out(7, &keep).await;
    // Counted, for the attempt's metric and socket budget.
    assert!(matches!(out, MoveOut::Closing { closed: 1 }), "{out:?}");
    assert!(!f.sockets.has_open(&f.address), "closed by the job");
    drop(keep);
    f.kept_until_removed(conn.id).await;
}

/// A socket opened before the move's mark, still in its open hook (not
/// accepted) at the wait's last look, which gave up: it closes later,
/// with an ordinary close, after the attempt ended without its job
/// closing anything (as a hand-over kept because the node was
/// undrained). The actor stays resident until that slot goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_pending_socket_that_closes_after_the_attempt_keeps_its_actor_resident() {
    let f = fixture().await;
    let pending = f.sockets.open(f.address.clone()).unwrap();
    let keep = f.keep();
    // The wait's last look.
    assert_eq!(
        f.sockets
            .close_accepted_keeping(&f.address, 1012, "moving", &keep),
        (0, 1)
    );
    drop(keep);
    // Its open hook closes it.
    f.sockets
        .close(&f.address, pending.id, 4000, "refused".into());
    f.kept_until_removed(pending.id).await;
}

/// The same with a move whose token expired: its job keeps the actor
/// (`Kept`) before it looks at the sockets.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_whose_token_expired_leaves_a_late_closing_socket_keeping_its_actor() {
    let f = fixture().await;
    let pending = f.sockets.open(f.address.clone()).unwrap();
    let keep = f.keep();
    assert_eq!(
        f.sockets
            .close_accepted_keeping(&f.address, 1012, "moving", &keep),
        (0, 1)
    );
    let out = f.move_out(8, &keep).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    drop(keep);
    f.sockets
        .close(&f.address, pending.id, 4000, "refused".into());
    f.kept_until_removed(pending.id).await;
}

/// A socket pending at the wait's last look is accepted before the job
/// runs (its keep dropped then: an open socket keeps nothing), and an
/// event queued before the job closes it with an ordinary close; the job
/// then ends early (`Kept`, its token expired). The job, which held the
/// pin since its queueing, leaves it to that closing slot: the actor
/// stays resident until the slot goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_accepted_then_closed_before_the_job_keeps_the_pin_the_job_leaves() {
    let f = fixture().await;
    let pending = f.sockets.open(f.address.clone()).unwrap();
    let keep = f.keep();
    assert_eq!(
        f.sockets
            .close_accepted_keeping(&f.address, 1012, "moving", &keep),
        (0, 1)
    );
    f.sockets.accept(pending.id);
    f.sockets
        .close(&f.address, pending.id, 1000, "an event closed it".into());
    let out = f.move_job(8, &keep).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    drop(keep);
    f.kept_until_removed(pending.id).await;
}

/// The same socket (pending at the last look, accepted, then closed by
/// an event, so no keep left for it), and a job refused because the
/// actor's queue is full: the attempt, which held the pin until the
/// refusal, leaves it to that closing slot. The actor stays resident,
/// once its queue has drained, until the slot goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_refused_by_a_full_queue_leaves_the_attempts_pin_to_a_closing_slot() {
    let f = fixture_queued(1).await;
    let pending = f.sockets.open(f.address.clone()).unwrap();
    let keep = f.keep();
    assert_eq!(
        f.sockets
            .close_accepted_keeping(&f.address, 1012, "moving", &keep),
        (0, 1)
    );
    f.sockets.accept(pending.id);
    f.sockets
        .close(&f.address, pending.id, 1000, "an event closed it".into());
    // One event running, held at a gate, and one queued: the queue is
    // full.
    let (open, gate) = tokio::sync::watch::channel(false);
    let running = f
        .mailboxes
        .submit_if_resident(&f.address, move |_: &mut ActorState| {
            let mut gate = gate.clone();
            Box::pin(async move {
                let _ = gate.wait_for(|open| *open).await;
            })
        });
    let running = tokio::spawn(running);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let queued = tokio::spawn(
        f.mailboxes
            .submit_if_resident(&f.address, |_: &mut ActorState| Box::pin(async {})),
    );
    let refused = submit_claimed(
        &f.mailboxes,
        &f.sockets,
        &f.address,
        keep,
        Duration::from_secs(5),
        &Claim::default(),
        |_: &mut ActorState| Box::pin(async {}),
    )
    .await;
    assert!(refused.is_none(), "the job was queued");
    open.send_replace(true);
    running.await.unwrap().unwrap();
    queued.await.unwrap().unwrap();
    f.kept_until_removed(pending.id).await;
}
