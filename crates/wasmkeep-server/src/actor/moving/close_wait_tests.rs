use super::*;
use std::sync::atomic::AtomicUsize;

const LIMIT: Duration = Duration::from_secs(10);

/// Reserved sockets that fall by one at each of `at` (from the start).
fn falling(start: tokio::time::Instant, from: usize, at: Vec<Duration>) -> impl FnMut() -> usize {
    move || from - at.iter().filter(|t| start.elapsed() >= **t).count()
}

#[tokio::test(start_paused = true)]
async fn closes_that_keep_finishing_extend_the_wait_past_one_limit() {
    let start = tokio::time::Instant::now();
    // Each release a little before the limit since the last: 36 s in all.
    let at: Vec<_> = (1..=4).map(|k| Duration::from_secs(9 * k)).collect();
    let ended = wait_for_closes(LIMIT, falling(start, 4, at), || true).await;
    assert_eq!(ended, Closes::Done);
    assert!(
        start.elapsed() >= Duration::from_secs(36),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn a_last_socket_that_never_closes_ends_the_wait_one_limit_after_the_last_release() {
    let start = tokio::time::Instant::now();
    let at = vec![Duration::from_secs(9), Duration::from_secs(18)];
    let ended = wait_for_closes(LIMIT, falling(start, 3, at), || true).await;
    assert_eq!(ended, Closes::Stalled);
    let took = start.elapsed();
    assert!(
        took >= Duration::from_secs(28) && took < Duration::from_secs(29),
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_wait_no_longer_wanted_is_called_off_at_once() {
    let start = tokio::time::Instant::now();
    let ticks = AtomicUsize::new(0);
    let ended = wait_for_closes(
        LIMIT,
        || {
            ticks.fetch_add(1, Ordering::Relaxed);
            5
        },
        || start.elapsed() < Duration::from_secs(1),
    )
    .await;
    assert_eq!(ended, Closes::CalledOff);
    assert!(
        start.elapsed() < Duration::from_millis(1100),
        "{:?}",
        start.elapsed()
    );
}

/// Whether `t` falls in one of `blinks` (from, to): the target can take
/// no actors then.
fn target_at(start: tokio::time::Instant, blinks: &[(u64, u64)]) -> impl Fn() -> bool + '_ {
    move || {
        let t = start.elapsed();
        !blinks
            .iter()
            .any(|(from, to)| t >= Duration::from_millis(*from) && t < Duration::from_millis(*to))
    }
}

/// One socket left closing until 4 s, a 3 s window.
const WINDOW: Duration = Duration::from_secs(3);

/// The composed wait with `blinks`, `worth` and sockets closed, one
/// socket reserved until 4 s: how it ended, and how many times it
/// waited for the target and saw it back.
async fn through_blinks(
    blinks: &[(u64, u64)],
    worth: impl Fn() -> bool,
    closed_any: bool,
) -> (Closes, u32, u32) {
    let start = tokio::time::Instant::now();
    let (mut waits, mut backs) = (0, 0);
    let ended = wait_for_closes_through_blinks(
        LIMIT,
        WINDOW,
        falling(start, 1, vec![Duration::from_secs(4)]),
        || true,
        target_at(start, blinks),
        worth,
        || closed_any,
        || waits += 1,
        || backs += 1,
    )
    .await;
    (ended, waits, backs)
}

#[tokio::test(start_paused = true)]
async fn a_target_that_blinks_twice_within_the_window_lets_the_move_go_on() {
    let start = tokio::time::Instant::now();
    let ended = through_blinks(&[(500, 1000), (2000, 2500)], || true, true).await;
    assert_eq!(ended, (Closes::Done, 2, 2));
    assert!(
        start.elapsed() >= Duration::from_secs(4) && start.elapsed() < Duration::from_millis(4100),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn the_window_counts_from_the_first_call_off_not_from_each_blink() {
    // Back at 1 s, out again at 3 s: the window (0.5 s to 3.5 s) ends
    // before it is back at 3.8 s, though each blink is shorter.
    let start = tokio::time::Instant::now();
    let ended = through_blinks(&[(500, 1000), (3000, 3800)], || true, true).await;
    assert_eq!(ended, (Closes::CalledOff, 2, 1));
    let took = start.elapsed();
    assert!(
        took >= Duration::from_millis(3500) && took < Duration::from_millis(3600),
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_move_no_longer_worth_it_or_with_nothing_closed_is_called_off_at_once() {
    let start = tokio::time::Instant::now();
    let worth = || start.elapsed() < Duration::from_secs(1);
    let ended = through_blinks(&[(500, 4000)], worth, true).await;
    assert_eq!(ended, (Closes::CalledOff, 1, 0));
    assert!(
        start.elapsed() < Duration::from_millis(1100),
        "{:?}",
        start.elapsed()
    );
    let start = tokio::time::Instant::now();
    let ended = through_blinks(&[(500, 1000)], || true, false).await;
    assert_eq!(ended, (Closes::CalledOff, 0, 0));
    assert!(
        start.elapsed() < Duration::from_millis(600),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn a_move_no_longer_worth_it_after_the_target_came_back_is_called_off_at_once() {
    // Back at 1 s, no longer worth it at 1.5 s, its last socket closed
    // at 4 s: called off at 1.5 s, not done at 4 s.
    let start = tokio::time::Instant::now();
    let worth = || start.elapsed() < Duration::from_millis(1500);
    let ended = through_blinks(&[(500, 1000)], worth, true).await;
    assert_eq!(ended, (Closes::CalledOff, 1, 1));
    let took = start.elapsed();
    assert!(
        took >= Duration::from_millis(1500) && took < Duration::from_millis(1600),
        "{took:?}"
    );
}

/// A move with no socket to close, whose target can no longer take
/// actors or which is no longer wanted by the time it looks (ADR 0057,
/// section 6): called off, not done.
#[tokio::test(start_paused = true)]
async fn a_socketless_move_is_called_off_when_no_longer_possible_or_wanted() {
    for (go_on, target_ok) in [(true, false), (false, true)] {
        let ended = wait_for_closes_through_blinks(
            LIMIT,
            WINDOW,
            || 0,
            || go_on,
            || target_ok,
            || go_on,
            || false,
            || {},
            || {},
        )
        .await;
        assert_eq!(
            ended,
            Closes::CalledOff,
            "go on {go_on}, target {target_ok}"
        );
    }
}

/// Sockets closed, the target blinking as the last one goes: the move
/// waits for it within the window, and is done once it is back.
#[tokio::test(start_paused = true)]
async fn a_target_blinking_as_the_last_socket_goes_is_waited_for() {
    let start = tokio::time::Instant::now();
    let (mut waits, mut backs) = (0, 0);
    let ended = wait_for_closes_through_blinks(
        LIMIT,
        WINDOW,
        falling(start, 1, vec![Duration::from_secs(1)]),
        || true,
        target_at(start, &[(900, 1500)]),
        || true,
        || true,
        || waits += 1,
        || backs += 1,
    )
    .await;
    assert_eq!((ended, waits, backs), (Closes::Done, 1, 1));
    assert!(
        start.elapsed() >= Duration::from_millis(1500),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn a_flapping_target_cannot_spin_the_wait() {
    // Unavailable and available at every other look, a socket never
    // closed: each wait for the target takes a poll, so the window's
    // end comes, after a bounded number of them.
    let start = tokio::time::Instant::now();
    let looks = AtomicU64::new(0);
    let waits = AtomicU64::new(0);
    let ended = wait_for_closes_through_blinks(
        LIMIT,
        WINDOW,
        || 1,
        || true,
        || looks.fetch_add(1, Ordering::Relaxed) % 2 == 1,
        || true,
        || true,
        || {
            let n = waits.fetch_add(1, Ordering::Relaxed);
            assert!(
                n < 1_000,
                "{n} waits for the target in {:?}",
                start.elapsed()
            );
        },
        || {},
    )
    .await;
    assert_eq!(ended, Closes::CalledOff);
    let took = start.elapsed();
    assert!(
        took >= WINDOW && took < WINDOW + Duration::from_millis(100),
        "{took:?}"
    );
    let waits = waits.load(Ordering::Relaxed);
    assert!(
        waits <= u64::try_from(WINDOW.as_millis() / 20).unwrap() + 1,
        "{waits} waits for the target in {took:?}"
    );
}
