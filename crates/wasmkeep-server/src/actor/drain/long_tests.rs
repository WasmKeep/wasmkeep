#![allow(clippy::unwrap_used)] // test code

use super::*;

/// An actor whose hand-over goes on past the time is named once a drain,
/// one that left is forgotten, one released already is not named, and the
/// next drain counts anew.
#[tokio::test(start_paused = true)]
async fn an_actor_that_holds_the_drain_is_named_once() {
    let handing = Handing::default();
    let named = |here: &[&str]| -> Vec<(String, u64)> {
        let mut long: Vec<_> = handing
            .long(|a| here.contains(&a.name()), |a| a.name() != "released")
            .into_iter()
            .map(|(a, d)| (a.name().to_owned(), d.as_secs()))
            .collect();
        long.sort();
        long
    };
    let begin = |name: &str| {
        let address = ActorAddress::new("t", "c", name).unwrap();
        let mut since = handing.since.lock().unwrap();
        since.insert(address, (tokio::time::Instant::now(), false));
    };
    begin("slow");
    begin("gone");
    begin("released");
    tokio::time::advance(NAMED_AFTER - Duration::from_secs(1)).await;
    begin("late");
    assert_eq!(named(&["slow", "gone", "late"]), []);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        named(&["slow", "late", "released"]),
        [("slow".to_owned(), 60)]
    );
    assert_eq!(named(&["slow", "late", "released"]), []);
    tokio::time::advance(NAMED_AFTER).await;
    assert_eq!(
        named(&["slow", "late", "released"]),
        [("late".to_owned(), 61)]
    );

    handing.forget();
    begin("slow");
    assert_eq!(named(&["slow"]), []);
    tokio::time::advance(NAMED_AFTER).await;
    assert_eq!(named(&["slow"]), [("slow".to_owned(), 60)]);
}
