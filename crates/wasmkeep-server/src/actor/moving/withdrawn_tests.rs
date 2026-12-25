#![allow(clippy::unwrap_used, clippy::panic)] // test code

use super::closing_slot_tests::{Fixture, fixture};
use super::*;

/// The operator's request to move the fixture's actor to node b.
fn request() -> MoveIntent {
    MoveIntent {
        tenant: "t".into(),
        app: "default".into(),
        class: "edge".into(),
        name: "e1".into(),
        target: "b".into(),
        id: None,
        written_at_ms: now_ms(),
    }
}

/// The move job of the operator's request, as `move_resident` queues it.
async fn move_out(f: &Fixture) -> MoveOut {
    let active: Active = Arc::default();
    active.lock().unwrap().insert(request().slot(), 7);
    let keep = f.keep();
    f.mailboxes
        .submit_if_resident(&f.address, move |s: &mut ActorState| {
            Box::pin(async move {
                let claim = Claim::default();
                s.move_out("b".into(), request().slot(), 7, active, &claim, keep)
                    .await
            })
        })
        .await
        .unwrap()
}

/// An operator's request withdrawn while its move's job was queued or
/// flushed (#856): the job's last look before the release keeps the actor
/// here, its lease held and no move recorded. With the request there, the
/// same job releases it.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_job_keeps_the_actor_if_its_request_was_withdrawn() {
    let f = fixture().await;
    f.mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(crate::actor::batched_state_tests::restored(s))
        })
        .await
        .unwrap();
    f.cluster.add_take_peer_for_tests("b");
    let state = || {
        f.mailboxes.submit(&f.address, |s: &mut ActorState| {
            Box::pin(async move {
                let holds = s.held.as_ref().is_some_and(Held::is_valid);
                (holds, s.moves.lock().unwrap().contains_key(&s.address))
            })
        })
    };

    // Withdrawn: no request left when the job looks.
    f.cluster.set_moves_for_tests(Vec::new());
    let out = move_out(&f).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    assert_eq!(state().await.unwrap(), (true, false));

    // Withdrawn or replaced in the bucket, this node's copy not listed
    // since: kept as well, and the copy forgotten.
    f.cluster.set_moves_for_tests(vec![request()]);
    let out = move_out(&f).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    assert_eq!(state().await.unwrap(), (true, false));
    assert!(f.cluster.moves().is_empty());

    // Still asked: released, the move recorded.
    let asked = request();
    f.cluster.write_move_for_tests(&asked, true).await;
    f.cluster.set_moves_for_tests(vec![asked]);
    let out = move_out(&f).await;
    assert!(matches!(out, MoveOut::Released { .. }), "{out:?}");
    assert_eq!(state().await.unwrap(), (false, true));
}

/// The peer these tests move to stays one: the node reads its view again every
/// 100 ms, and a job that looked after that found no target.
#[tokio::test(flavor = "multi_thread")]
async fn a_tests_peer_outlives_the_nodes_own_look() {
    let f = fixture().await;
    f.cluster.add_take_peer_for_tests("b");
    for _ in 0..50 {
        assert!(f.cluster.can_take("b"));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
