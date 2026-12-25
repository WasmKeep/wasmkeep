#![allow(clippy::unwrap_used)] // test code

use super::closing_slot_tests::{Fixture, fixture};
use super::*;

/// A take whose lease runs out while it reads the actor's alarm: the hold
/// ended with the lease, so the take is refused, to be sent again. Answered
/// `held`, its sender would drop the alarm it still has and the move's
/// request, for an actor nobody holds.
#[test]
fn a_take_whose_lease_ran_out_while_it_read_the_alarm_is_refused() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for lapses in [false, true] {
            let f = fixture().await;
            f.mailboxes
                .submit(&f.address, |s: &mut ActorState| {
                    Box::pin(crate::actor::batched_state_tests::restored(s))
                })
                .await
                .unwrap();
            // The pool's one thread is busy: the read of the alarm waits.
            let (free, busy) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || busy.recv());
            let take = tokio::spawn(f.mailboxes.submit(&f.address, |s: &mut ActorState| {
                Box::pin(async move { s.take().await })
            }));
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!take.is_finished(), "the read did not wait");
            if lapses {
                f.cluster.validity.invalidate();
            }
            free.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            let taken = take.await.unwrap().unwrap();
            if lapses {
                assert!(matches!(taken, Taken::Refused(_)), "{taken:?}");
            } else {
                assert!(matches!(taken, Taken::Held), "{taken:?}");
            }
        }
    });
}

/// Two moves of one parked room, to different targets: the second finds the
/// first under way and leaves it alone. The room's events still go to the
/// first's target, which is about to take it, until that move ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_move_of_a_parked_actor_leaves_the_first_ones_entry() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = crate::ActorConfig::new(dir.path());
    config.cluster = Some(crate::ClusterConfig::over_one_client(
        "a",
        "http://a-move",
        store,
    ));
    let service = ActorService::new(crate::test_runtime(), config, vec![]).unwrap();
    let inner = &service.inner;
    let cluster = inner.cluster.clone().unwrap();
    let address = ActorAddress::new("default", "room", "r1").unwrap();
    let target = || {
        let moves = inner.moves.lock().unwrap();
        moves.get(&address).map(|m| m.target.clone())
    };
    // The first released the record, and waits for b to take the room.
    let first = drain::Move {
        target: "b".into(),
        until_ms: now_ms() + 30_000,
    };
    assert!(first.begin(&inner.moves, &address));

    let awaiting = Awaiting::default();
    let (end, closed) = move_parked(inner, &cluster, &awaiting, "c", &address).await;
    assert_eq!((end, closed), (MoveEnd::Busy, 0));
    assert_eq!(target().as_deref(), Some("b"));

    // Ended, it leaves the room to the next.
    first.end(&inner.moves, &address);
    assert_eq!(target(), None);
    let next = drain::Move {
        target: "c".into(),
        until_ms: now_ms() + 30_000,
    };
    assert!(next.begin(&inner.moves, &address));
    first.end(&inner.moves, &address);
    assert_eq!(target().as_deref(), Some("c"), "another move's entry");
}

/// A take fails after its target restarted: the new process is neither
/// backed off as a target nor suspected (ADR 0040, section 14). The one that
/// failed is, for as long as the target's heartbeat names it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_target_is_not_blamed_for_its_predecessors_failure() {
    let f = fixture().await;
    f.cluster.add_take_peer_for_tests("b");
    let state = super::super::rebalancing::State::default();
    let doubts = |instance: &str| {
        (
            state.target_backed_off("b", Some(instance)),
            !f.cluster.can_take("b"),
        )
    };
    f.cluster.set_peer_instance_for_tests("b", "second");
    for failed in [false, true] {
        state.blame(&f.cluster, "b", Some("first".into()), failed);
        assert_eq!(doubts("second"), (false, false), "failed: {failed}");
    }
    state.blame(&f.cluster, "b", Some("second".into()), false);
    assert_eq!(doubts("second"), (true, false));
    state.blame(&f.cluster, "b", Some("second".into()), true);
    assert_eq!(doubts("second"), (true, true));
}

/// Whether `f`'s actor holds a valid lease here.
async fn held_here(f: &Fixture) -> bool {
    f.mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(async move { s.held.as_ref().is_some_and(Held::is_valid) })
        })
        .await
        .unwrap()
}

/// A drain withdrawn while its hand-over flushes: the flush can take 20 s,
/// and the actor then stays, its lease held, rather than be released to
/// nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_withdrawn_during_a_hand_overs_flush_keeps_the_actor() {
    let f = fixture().await;
    let busy = f
        .mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(async move {
                crate::actor::batched_state_tests::restored(s).await;
                // A write to flush, and its replica busy.
                let sql = "INSERT INTO t VALUES (1)";
                s.db.as_mut().unwrap().exec(sql, &[]).unwrap();
                s.batched_replica().unwrap().lock_owned().await
            })
        })
        .await
        .unwrap();
    let job = loop {
        // Again if the node's own refresh of its view, which finds no b,
        // came before the job looked.
        f.cluster.add_take_peer_for_tests("b");
        f.cluster.set_draining_for_tests(true);
        let keep = f.keep();
        let job = tokio::spawn(
            f.mailboxes
                .submit_if_resident(&f.address, move |s: &mut ActorState| {
                    Box::pin(async move { s.hand_over(keep).await })
                }),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        if !job.is_finished() {
            break job; // flushing
        }
        let out = job.await.unwrap().unwrap();
        assert!(matches!(out, drain::HandOver::Kept), "{out:?}");
    };
    f.cluster.set_draining_for_tests(false);
    drop(busy);
    let out = job.await.unwrap().unwrap();
    assert!(matches!(out, drain::HandOver::Kept), "{out:?}");
    assert!(held_here(&f).await);
}

/// A node told to stop while a move's job waits: the actor is not released
/// to a take the process may not live to see answered; the stop releases it.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_job_keeps_the_actor_if_the_node_stops() {
    let f = fixture().await;
    f.mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(crate::actor::batched_state_tests::restored(s))
        })
        .await
        .unwrap();
    f.cluster.add_take_peer_for_tests("b");
    f.cluster.begin_stop();
    let out = f.move_out(7, &f.keep()).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    assert!(held_here(&f).await);
}
