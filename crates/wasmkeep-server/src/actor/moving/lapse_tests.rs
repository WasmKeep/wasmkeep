#![allow(clippy::unwrap_used)] // test code

use super::closing_slot_tests::fixture;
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
