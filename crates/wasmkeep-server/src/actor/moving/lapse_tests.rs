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
