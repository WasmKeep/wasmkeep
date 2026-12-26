//! What a sender of moves by load may still give while its last moves are
//! under way or just ended.

use super::*;

/// a and b hold five and four actors and c joins empty: the fill of 250 is
/// three each, so a has two to give and b one. c's takes wait, so nothing
/// started ends. b's one move leaves it at its share: it starts no other,
/// though the actor is still resident here. Before, it counted that actor
/// as its own, still above the fill, and gave a second one; and a third
/// once c's takes went on, ending `[2, 1, 6]` as a slow runner once did.
#[tokio::test(flavor = "multi_thread")]
async fn a_sender_does_not_count_an_actor_it_is_giving_away() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Longer above its share than b takes to fill: a's moves toward b before that
    // would count here.
    let patient = |c: &mut ActorConfig| {
        let settings = &mut c.cluster.as_mut().unwrap().load_move_settings;
        settings.as_mut().unwrap().above_for = Duration::from_secs(4);
    };
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    let a = configured("a", dirs[0].path(), &store, true, patient).await;
    let on_a = names("a", 5);
    fill(&a, "a", &on_a).await;
    let b = configured("b", dirs[1].path(), &store, true, patient).await;
    settle().await;
    let on_b = names("b", 4);
    fill(&b, "b", &on_b).await;
    let c = configured("c", dirs[2].path(), &store, true, patient).await;
    c.service.hold_takes_for_tests(true);
    eventually("a gives its two, b its one", async || {
        starts(&[&a]) == 2 && starts(&[&b]) >= 1
    })
    .await;
    // Many more passes of both, each with nothing left to give.
    let before = kept("in_flight");
    eventually("passes held by the moves in flight", async || {
        kept("in_flight") >= before + 40
    })
    .await;
    assert_eq!((starts(&[&a]), starts(&[&b])), (2, 1));
    c.service.hold_takes_for_tests(false);
    // Taken now, all at once, before a and b read c's new load: each may
    // give one more on the old one, and at two of twelve is under the floor.
    until_quiet(
        &[&a, &b, &c],
        Duration::from_secs(3),
        Duration::from_secs(30),
    )
    .await;
    let residents = [&a, &b, &c].map(|n| n.service.resident());
    assert!(moved_total() <= 5, "{} moved: {residents:?}", moved_total());
    assert!(
        residents.iter().all(|r| (2..=5).contains(r)),
        "{residents:?}"
    );
    let all: Vec<String> = on_a.into_iter().chain(on_b).collect();
    settled_load_balance(&[&a, &b, &c], all.len()).await;
    each_held_once(&store, &a, &all, 1).await;
}

/// A take refused after the release, for an actor whose events never stop:
/// they claim it here again, in the mailbox it never left. It counted as
/// leaving from the start of its move, and counts as this node's own again
/// from then on; before, it went on counting as leaving until that mailbox
/// closed.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_whose_take_was_refused_is_the_senders_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = configured("a", da.path(), &store, true, long_rest).await;
    fill(&a, "a", &names("z", 3)).await;
    resting(&a, 3).await;
    fill(&a, "a", &["x".to_owned()]).await;
    let (pin, since) = a.service.pin_for_tests("t", "x").unwrap();
    let b = load_node("b", db.path(), &store, true).await;
    b.service.hold_takes_for_tests(true);
    eventually("x released, its take waiting", async || {
        b.service.takes_held_for_tests() > 0
    })
    .await;
    assert_eq!(lease_holder(&store, "x").await, None);
    eventually("x counts as leaving", async || {
        a.service.load_moves_leaving_for_tests() == 1
    })
    .await;
    // Refused from now on: the take, and the events forwarded to b.
    drain(&store, "b").await;
    b.service.hold_takes_for_tests(false);
    let addr = a.addr;
    let events = tokio::spawn(async move {
        loop {
            let _ = try_send(addr, "POST", "/actor/t/x/sleep?ms=20", "").await;
        }
    });
    eventually("the move failed", async || outcome("busy") == 1).await;
    assert!(b.service.takes_refused_for_tests() > 0);
    eventually("an event claims x on a", async || {
        lease_holder(&store, "x").await.as_deref() == Some("a")
    })
    .await;
    eventually("x counts as a's own", async || {
        a.service.load_moves_leaving_for_tests() == 0
    })
    .await;
    // In the mailbox it had, so nothing but the claim ended the count.
    let (again, since_now) = a.service.pin_for_tests("t", "x").unwrap();
    assert_eq!(since_now, since);
    events.abort();
    drop((pin, again));
    let (count, ran) = write(&a, "x").await;
    assert_eq!((count, ran.as_str()), (2, "a"));
    assert_eq!((moved_total(), starts(&[&a])), (0, 1));
}
