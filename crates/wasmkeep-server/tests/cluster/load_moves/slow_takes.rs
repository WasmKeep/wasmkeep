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
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    let a = load_node("a", dirs[0].path(), &store, true).await;
    let on_a = names("a", 5);
    fill(&a, "a", &on_a).await;
    let b = load_node("b", dirs[1].path(), &store, true).await;
    settle().await;
    let on_b = names("b", 4);
    fill(&b, "b", &on_b).await;
    let c = load_node("c", dirs[2].path(), &store, true).await;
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
