#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use super::closing_slot_tests::{Fixture, fixture};
use super::*;

/// The attempt's wait in these tests.
const WAIT: Duration = Duration::from_millis(200);

/// A move job that started within the attempt's wait, and whose flush
/// or release then runs past it, is waited for: the attempt gets its
/// result (a release it must follow with the take), not `None`.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_claimed_its_attempt_is_waited_for_past_the_wait() {
    let f = fixture().await;
    let claim = Arc::new(Claim::default());
    let (open, gate) = tokio::sync::watch::channel(false);
    let job_claim = Arc::clone(&claim);
    let submitted = submit_claimed(
        &f.mailboxes,
        &f.sockets,
        &f.address,
        f.keep(),
        WAIT,
        &claim,
        move |_: &mut ActorState| {
            let mut gate = gate.clone();
            Box::pin(async move {
                if !job_claim.claim() {
                    return "kept";
                }
                let _ = gate.wait_for(|open| *open).await;
                "released"
            })
        },
    );
    let opener = async {
        tokio::time::sleep(WAIT * 5).await;
        open.send_replace(true);
    };
    let (out, ()) = tokio::join!(submitted, opener);
    assert_eq!(out, Some("released"));
}

/// A move job queued behind an event that runs past the attempt's
/// wait: the attempt gets `None` at the wait's end, and the job, once
/// it runs, finds its attempt abandoned and does nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_starts_after_the_wait_does_nothing() {
    let f = fixture().await;
    let (open, gate) = tokio::sync::watch::channel(false);
    let event = tokio::spawn(f.mailboxes.submit_if_resident(
        &f.address,
        move |_: &mut ActorState| {
            let mut gate = gate.clone();
            Box::pin(async move {
                let _ = gate.wait_for(|open| *open).await;
            })
        },
    ));
    let claim = Arc::new(Claim::default());
    let (job_claim, claimed) = (Arc::clone(&claim), Arc::new(AtomicU8::new(0)));
    let job_claimed = Arc::clone(&claimed);
    let started = tokio::time::Instant::now();
    let out = submit_claimed(
        &f.mailboxes,
        &f.sockets,
        &f.address,
        f.keep(),
        WAIT,
        &claim,
        move |_: &mut ActorState| {
            Box::pin(async move {
                let n = if job_claim.claim() { 1 } else { 2 };
                job_claimed.store(n, Ordering::Release);
            })
        },
    )
    .await;
    assert!(out.is_none());
    assert!(started.elapsed() >= WAIT);
    open.send_replace(true);
    event.await.unwrap().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while claimed.load(Ordering::Acquire) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "the job never ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(claimed.load(Ordering::Acquire), 2, "claimed after the wait");
}

/// The move job of an abandoned attempt keeps the actor, its sockets
/// untouched.
#[tokio::test(flavor = "multi_thread")]
async fn the_move_job_of_an_abandoned_attempt_keeps_the_actor() {
    let f: Fixture = fixture().await;
    let conn = f.sockets.open(f.address.clone()).unwrap();
    f.sockets.accept(conn.id);
    let keep = f.keep();
    let claim = Arc::new(Claim::default());
    assert!(claim.abandon());
    let out = f.move_out_claimed(7, &keep, claim).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    assert!(f.sockets.has_open(&f.address), "closed by an abandoned job");
}

/// `f`'s actor restored under a batched hold of its node.
async fn held(f: &Fixture) {
    f.mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(crate::actor::batched_state_tests::restored(s))
        })
        .await
        .unwrap();
}

/// Whether `f`'s actor holds a valid lease, and whether a move of it
/// is recorded.
async fn holds_and_recorded(f: &Fixture) -> (bool, bool) {
    f.mailboxes
        .submit(&f.address, |s: &mut ActorState| {
            Box::pin(async move {
                let holds = s.held.as_ref().is_some_and(Held::is_valid);
                let recorded = s.moves.lock().unwrap().contains_key(&s.address);
                (holds, recorded)
            })
        })
        .await
        .unwrap()
}

/// The move job's last look before its release (issue #848): the
/// attempt checked before queuing it, but the flush and the queue can
/// take long. A node that started draining meanwhile, or a target that
/// can no longer take actors, keeps the actor here, its lease held and
/// no move recorded, instead of releasing it to a take that would be
/// refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_job_keeps_the_actor_if_the_node_drains_or_the_target_cannot_take() {
    // The target is not in the view.
    let f = fixture().await;
    held(&f).await;
    let out = f.move_out(7, &f.keep()).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    assert_eq!(holds_and_recorded(&f).await, (true, false));

    // The node drains.
    f.cluster.add_take_peer_for_tests("b");
    f.cluster.set_draining_for_tests(true);
    let out = f.move_out(7, &f.keep()).await;
    assert!(matches!(out, MoveOut::Kept), "{out:?}");
    assert_eq!(holds_and_recorded(&f).await, (true, false));

    // Neither: released, the move recorded.
    f.cluster.set_draining_for_tests(false);
    let out = f.move_out(7, &f.keep()).await;
    assert!(matches!(out, MoveOut::Released { .. }), "{out:?}");
    assert_eq!(holds_and_recorded(&f).await, (false, true));
}

/// A drain's hand-over job claims its attempt as a move job does
/// (issue #848): one whose attempt's wait ended before it started
/// keeps the actor, its sockets untouched, while the node still
/// drains. The attempt dropped its closing mark at that wait's end; a
/// job that ran on would close a socket accepted since, past the
/// mark, and release the actor.
#[tokio::test(flavor = "multi_thread")]
async fn the_hand_over_job_of_an_abandoned_attempt_keeps_the_actor() {
    let f = fixture().await;
    held(&f).await;
    f.cluster.add_take_peer_for_tests("b");
    f.cluster.set_draining_for_tests(true);
    let conn = f.sockets.open(f.address.clone()).unwrap();
    f.sockets.accept(conn.id);
    let claim = Arc::new(Claim::default());
    assert!(claim.abandon());
    let keep = f.keep();
    let out = f
        .mailboxes
        .submit_if_resident(&f.address, move |s: &mut ActorState| {
            Box::pin(s.hand_over_job(keep, claim))
        })
        .await
        .unwrap();
    assert!(matches!(out, drain::HandOver::Kept), "{out:?}");
    assert!(f.sockets.has_open(&f.address), "closed by an abandoned job");
    assert_eq!(holds_and_recorded(&f).await, (true, false));

    // Claimed, the same job hands the actor over once its socket went.
    f.sockets.remove(conn.id);
    let (keep, claim) = (f.keep(), Arc::new(Claim::default()));
    let out = f
        .mailboxes
        .submit_if_resident(&f.address, move |s: &mut ActorState| {
            Box::pin(s.hand_over_job(keep, claim))
        })
        .await
        .unwrap();
    assert!(matches!(out, drain::HandOver::Done { .. }), "{out:?}");
}
