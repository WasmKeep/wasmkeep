#![allow(clippy::unwrap_used)] // test code

use super::*;

fn addr() -> ActorAddress {
    ActorAddress::new("t", "c", "x").unwrap()
}

#[tokio::test]
async fn an_earlier_time_replaces_a_later_one_and_not_the_reverse() {
    let (tx, mut fired) = mpsc::unbounded_channel();
    let timer = spawn(move |address, at, _slot| {
        let _ = tx.send((address, at));
    });
    // A stale entry a week out must not hold back an overdue alarm.
    timer.set(addr(), now_ms() + 7 * 24 * 3_600_000);
    let now = now_ms();
    timer.set_if_earlier(addr(), now);
    let (_, at) = tokio::time::timeout(Duration::from_secs(1), fired.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(at.hint, now);

    // A later time leaves an earlier one alone.
    let soon = now_ms() + 100;
    timer.set(addr(), soon);
    timer.set_if_earlier(addr(), soon + 60_000);
    let (_, at) = tokio::time::timeout(Duration::from_secs(1), fired.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(at.hint, soon);
}

fn start_delivery(timer: &mut Timer, hint: u64) -> Delivery {
    timer.apply(Cmd::Set(addr(), hint), hint);
    timer.pop_due(hint).unwrap().1
}

#[test]
fn repeated_admission_refusals_back_off_with_jitter_and_preserve_the_hint() {
    let mut timer = Timer::default();
    let mut delivery = start_delivery(&mut timer, 17);
    let mut now = 1000;
    for attempt in 0..100_u32 {
        timer.apply(Cmd::Retry(addr(), delivery, false), now);
        let delay = u64::try_from(timer.wait(now).as_millis()).unwrap();
        let ceiling = (100_u64 << attempt.min(6)).min(5000);
        assert!(
            (ceiling / 2..=ceiling).contains(&delay),
            "attempt {attempt}: {delay}"
        );
        assert!(timer.pop_due(now + delay - 1).is_none());
        now += delay;
        let (address, retried) = timer.pop_due(now).unwrap();
        assert_eq!(address, addr());
        assert_eq!(retried.hint, 17);
        assert_ne!(retried, delivery);
        delivery = retried;
        assert!(timer.pop_due(u64::MAX).is_none());
    }
}

#[test]
fn addresses_do_not_all_retry_at_the_same_time() {
    let mut timer = Timer::default();
    for i in 0..64 {
        let address = ActorAddress::new("t", "c", format!("a{i}")).unwrap();
        timer.apply(Cmd::Set(address.clone(), 17), 0);
        let delivery = timer.pop_due(17).unwrap().1;
        timer.apply(Cmd::Retry(address, delivery, false), 1000);
    }
    let wakes: BTreeSet<_> = timer.due.iter().map(|(wake, _)| *wake).collect();
    assert!(
        wakes.len() > 1,
        "per-address jitter must spread retry times"
    );
}

#[test]
fn duplicate_and_stale_retries_do_not_multiply_or_postpone_delivery() {
    let mut timer = Timer::default();
    let first = start_delivery(&mut timer, 17);
    timer.apply(Cmd::Retry(addr(), first, false), 1000);
    let wake = timer.by_address[&addr()].wake.unwrap();
    for now in 1001..1100 {
        timer.apply(Cmd::Retry(addr(), first, false), now);
    }
    assert_eq!(timer.by_address[&addr()].wake, Some(wake));
    let next = timer.pop_due(wake).unwrap().1;
    timer.apply(Cmd::Retry(addr(), first, false), wake);
    timer.apply(Cmd::Complete(addr(), first), wake);
    assert!(timer.due.is_empty());
    assert_eq!(timer.by_address[&addr()].delivery, next);
    timer.apply(Cmd::Retry(addr(), next, false), wake);
    assert_eq!(timer.due.len(), 1);
}

#[test]
fn a_new_committed_time_supersedes_pending_and_inflight_retries() {
    for pending_retry in [false, true] {
        let mut timer = Timer::default();
        let delivery = start_delivery(&mut timer, 17);
        if pending_retry {
            timer.apply(Cmd::Retry(addr(), delivery, false), 1000);
        }
        // Even the same due-time represents a new registration.
        timer.apply(Cmd::Set(addr(), 17), 1001);
        timer.apply(Cmd::Retry(addr(), delivery, false), 1002);
        timer.apply(Cmd::Complete(addr(), delivery), 1002);
        let replacement = timer.pop_due(1002).unwrap().1;
        assert_eq!(replacement.hint, 17);
        assert_ne!(replacement, delivery);
        assert!(timer.pop_due(u64::MAX).is_none());
    }
}

/// `Sync` is what an event's end sends (`Set` keeps the semantics
/// above). Events that end with the time of the delivery in flight
/// leave it alone: before 0.7.0 each queued another delivery of the
/// same round, and each found the alarm moved by the first.
#[test]
fn events_ending_with_the_in_flight_time_queue_no_second_delivery() {
    let mut timer = Timer::default();
    let delivery = start_delivery(&mut timer, 17);
    for now in 1000..1010 {
        timer.apply(Cmd::Sync(addr(), 17), now);
        assert!(timer.pop_due(u64::MAX).is_none(), "a second delivery");
    }
    // The delivery's run moves the alarm: registered anew, and its
    // late completion leaves that registration alone.
    timer.apply(Cmd::Sync(addr(), 5000), 1010);
    timer.apply(Cmd::Complete(addr(), delivery), 1011);
    assert!(timer.pop_due(4999).is_none());
    let next = timer.pop_due(5000).unwrap().1;
    assert_eq!(next.hint, 5000);
    assert!(timer.pop_due(u64::MAX).is_none());
}

#[test]
fn a_move_while_a_delivery_is_in_flight_registers_the_new_time() {
    for at in [16, 18, 1_000_000] {
        let mut timer = Timer::default();
        let delivery = start_delivery(&mut timer, 17);
        timer.apply(Cmd::Sync(addr(), at), 1000);
        // Late callbacks of the old delivery change nothing.
        timer.apply(Cmd::Retry(addr(), delivery, false), 1001);
        timer.apply(Cmd::Retry(addr(), delivery, true), 1001);
        timer.apply(Cmd::Complete(addr(), delivery), 1001);
        assert_eq!(timer.by_address[&addr()].wake, Some(at));
        assert_eq!(timer.pop_due(u64::MAX).unwrap().1.hint, at);
    }
}

/// The event's sync and the delivery's completion come from different
/// tasks: in either order, a committed alarm that nothing else
/// registered is delivered again.
#[test]
fn a_covered_delivery_that_registered_nothing_is_delivered_again_in_either_order() {
    for sync_first in [true, false] {
        let mut timer = Timer::default();
        let delivery = start_delivery(&mut timer, 17);
        if sync_first {
            timer.apply(Cmd::Sync(addr(), 17), 1000);
            timer.apply(Cmd::Complete(addr(), delivery), 1001);
        } else {
            timer.apply(Cmd::Complete(addr(), delivery), 1000);
            assert!(timer.by_address.is_empty());
            timer.apply(Cmd::Sync(addr(), 17), 1001);
        }
        let again = timer.pop_due(1001).unwrap().1;
        assert_eq!(again.hint, 17);
        assert_ne!(again, delivery);
        // That one completes with nothing left to do: forgotten.
        timer.apply(Cmd::Complete(addr(), again), 1002);
        assert!(timer.by_address.is_empty(), "sync_first: {sync_first}");
    }
}

/// A delivery the mailbox dropped (the actor failed to start, or the
/// event stopped) is delivered again with backoff, not left to the
/// next event's sync (which, for the same time, it covers) or to a
/// sweep.
#[test]
fn a_dropped_delivery_is_delivered_again_without_waiting_for_a_sweep() {
    for covered in [false, true] {
        let mut timer = Timer::default();
        let delivery = start_delivery(&mut timer, 17);
        if covered {
            timer.apply(Cmd::Sync(addr(), 17), 1000);
        }
        timer.apply(Cmd::Retry(addr(), delivery, true), 1000);
        let delay = u64::try_from(timer.wait(1000).as_millis()).unwrap();
        assert!((50..=100).contains(&delay), "{delay}");
        let again = timer.pop_due(1000 + delay).unwrap().1;
        assert_eq!(again.hint, 17);
        assert_ne!(again, delivery);
        assert_eq!(
            timer
                .admission_retries
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "not an admission refusal"
        );
        // A second drop backs off further.
        timer.apply(Cmd::Retry(addr(), again, true), 2000);
        assert!(timer.wait(2000) >= Duration::from_millis(100));
    }
}

/// An actor that never starts (a broken deploy, an unreachable bucket)
/// is not redelivered forever: after `MAX_DROPPED_REDELIVERIES` drops
/// the registration goes, and the alarm is left to the actor's next
/// event or the sweep, which deliver it as before.
#[test]
fn dropped_redeliveries_stop_after_a_bound_and_the_alarm_is_delivered_later() {
    for later in ["event", "sweep"] {
        let mut timer = Timer::default();
        let mut delivery = start_delivery(&mut timer, 17);
        // A covered sync before the drops: cleared all the same.
        timer.apply(Cmd::Sync(addr(), 17), 1000);
        let mut now = 1000;
        for _ in 0..MAX_DROPPED_REDELIVERIES {
            timer.apply(Cmd::Retry(addr(), delivery, true), now);
            now += 10_000;
            delivery = timer.pop_due(now).unwrap().1;
            assert_eq!(delivery.hint, 17);
        }
        timer.apply(Cmd::Retry(addr(), delivery, true), now);
        assert!(timer.by_address.is_empty(), "given up after the bound");
        assert!(timer.pop_due(u64::MAX).is_none());
        match later {
            "event" => timer.apply(Cmd::Sync(addr(), 17), now),
            _ => timer.apply(Cmd::Sweep(addr(), 17, 0), now),
        }
        let again = timer.pop_due(now).unwrap().1;
        assert_eq!(again.hint, 17, "{later}");
        // A fresh registration starts its drop count afresh.
        timer.apply(Cmd::Retry(addr(), again, true), now);
        assert_eq!(timer.by_address.len(), 1, "{later}");
    }
}

#[test]
fn only_the_sweep_registers_swept_deliveries_and_a_retry_keeps_the_origin() {
    let mut timer = Timer::default();
    timer.apply(Cmd::Sweep(addr(), 17, 0), 1000);
    let swept = timer.pop_due(1000).unwrap().1;
    assert!(swept.swept);
    timer.apply(Cmd::Retry(addr(), swept, false), 1000);
    assert!(timer.pop_due(u64::MAX).unwrap().1.swept);
    let local = start_delivery(&mut timer, 17);
    assert!(!local.swept);
}

#[test]
fn clearing_cancels_pending_retries_and_rejects_late_callbacks() {
    for pending_retry in [false, true] {
        let mut timer = Timer::default();
        let delivery = start_delivery(&mut timer, 17);
        if pending_retry {
            timer.apply(Cmd::Retry(addr(), delivery, false), 1000);
        }
        timer.apply(Cmd::Clear(addr()), 1001);
        timer.apply(Cmd::Retry(addr(), delivery, false), 1002);
        timer.apply(Cmd::Complete(addr(), delivery), 1002);
        assert!(timer.pop_due(u64::MAX).is_none());
        assert!(timer.by_address.is_empty());
    }
}

#[test]
fn completion_releases_backoff_state_and_a_new_alarm_starts_fresh() {
    let mut timer = Timer::default();
    let mut delivery = start_delivery(&mut timer, 17);
    for _ in 0..8 {
        timer.apply(Cmd::Retry(addr(), delivery, false), 1000);
        delivery = timer.pop_due(6000).unwrap().1;
    }
    timer.apply(Cmd::Complete(addr(), delivery), 6000);
    assert!(timer.by_address.is_empty());
    assert!(timer.due.is_empty());
    let delivery = start_delivery(&mut timer, 17);
    timer.apply(Cmd::Retry(addr(), delivery, false), 1000);
    assert!((Duration::from_millis(50)..=Duration::from_millis(100)).contains(&timer.wait(1000)));
}

#[test]
fn sweeps_preserve_admission_backoff_and_do_not_duplicate_inflight_delivery() {
    let mut timer = Timer::default();
    let delivery = start_delivery(&mut timer, 17);
    timer.apply(Cmd::Sweep(addr(), 17, 0), 1000);
    assert!(timer.pop_due(1000).is_none());
    timer.apply(Cmd::Retry(addr(), delivery, false), 1000);
    let wake = timer.by_address[&addr()].wake.unwrap();
    // Even a sweep horizon shorter than our delay cannot bypass backoff.
    timer.apply(Cmd::Sweep(addr(), 17, 0), 1001);
    assert_eq!(timer.by_address[&addr()].wake, Some(wake));
    // SetIfEarlier still compares the wake, not the older due-time hint.
    timer.apply(Cmd::SetIfEarlier(addr(), 1040), 1001);
    assert!(timer.pop_due(1039).is_none());
    assert_eq!(timer.pop_due(1040).unwrap().1.hint, 1040);
}

/// The rule the WebSocket upgrade's probe arms by: an alarm a failed
/// delivery moved to a backoff (`retry_alarm`, a plain `Set`, the
/// committed time left in the past) keeps it under a sweep whose
/// horizon is the longest backoff; with no horizon the sweep would
/// put the past time back and deliver it at once.
#[test]
fn a_sweep_within_the_retry_horizon_keeps_a_backoff() {
    let backoff = |timer: &mut Timer| {
        timer.apply(Cmd::Set(addr(), 6_000), 1_000);
    };
    let mut timer = Timer::default();
    backoff(&mut timer);
    timer.apply(Cmd::Sweep(addr(), 17, 60_000), 1_000);
    assert_eq!(
        timer.by_address[&addr()].wake,
        Some(6_000),
        "the backoff stands"
    );
    assert!(timer.pop_due(1_000).is_none());
    let mut timer = Timer::default();
    backoff(&mut timer);
    timer.apply(Cmd::Sweep(addr(), 17, 0), 1_000);
    assert_eq!(
        timer.by_address[&addr()].wake,
        Some(17),
        "no horizon: due again at once"
    );
}

#[tokio::test]
async fn pending_tells_which_sweeps_would_change_nothing() {
    // The sweep counts only entries it would deliver: one in
    // flight, backing off or registered soon is not counted again.
    let timer = spawn(|_, _, _| {});
    let other = ActorAddress::new("t", "c", "other").unwrap();
    let soon = ActorAddress::new("t", "c", "soon").unwrap();
    let now = now_ms();
    timer.set(addr(), now - 10); // fires at once: in flight
    timer.set(soon, now + 60_000);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let asked = vec![
        (addr(), now - 10),
        (other, now - 10),
        (ActorAddress::new("t", "c", "soon").unwrap(), now - 10),
    ];
    assert_eq!(
        timer.pending(asked.clone(), Duration::from_secs(300)).await,
        [true, false, true]
    );
    // Outside the horizon, the later registration gives way.
    assert_eq!(
        timer.pending(asked, Duration::from_secs(1)).await,
        [true, false, false]
    );
}

#[test]
fn the_timer_never_sleeps_long_past_a_wall_clock_deadline() {
    let mut timer = Timer::default();
    assert!(timer.wait(0) <= MAX_SLEEP);
    timer.apply(Cmd::Set(addr(), 7 * 24 * 3_600_000), 0);
    assert_eq!(timer.wait(0), MAX_SLEEP);
    assert_eq!(timer.wait(7 * 24 * 3_600_000 - 5), Duration::from_millis(5));
}

#[tokio::test]
async fn deliveries_in_flight_are_bounded() {
    let (tx, mut fired) = mpsc::unbounded_channel();
    let timer = spawn_bounded(2, move |address, _, slot| {
        let _ = tx.send((address, slot));
    });
    let now = now_ms();
    for i in 0..5 {
        timer.set(ActorAddress::new("t", "c", format!("a{i}")).unwrap(), now);
    }
    let next = async |fired: &mut mpsc::UnboundedReceiver<(ActorAddress, DeliverySlot)>| {
        tokio::time::timeout(Duration::from_secs(1), fired.recv())
            .await
            .unwrap()
            .unwrap()
    };
    let first = next(&mut fired).await;
    let _second = next(&mut fired).await;
    // Both places taken: the other three wait.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), fired.recv())
            .await
            .is_err(),
        "a third delivery started while two were in flight"
    );
    // One ends: the next starts.
    drop(first);
    let _third = next(&mut fired).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(200), fired.recv())
            .await
            .is_err()
    );
}

/// The start's scan read these actors before the events that ended meanwhile: what an
/// event registered or cleared stays as it is, wherever the timer is with it.
#[test]
fn the_start_scan_arms_only_actors_that_no_event_told_of() {
    let at = |name: &str| ActorAddress::new("t", "c", name).unwrap();
    let mut timer = Timer::default();
    timer.apply(Cmd::ScanBegins, 0);
    timer.apply(Cmd::Sync(at("sooner"), 50), 0);
    timer.apply(Cmd::Sync(at("later"), 900), 0);
    timer.apply(Cmd::Clear(at("cleared")), 0);
    timer.apply(Cmd::Sync(at("handed-over"), 1), 0);
    let (_, delivery) = timer.pop_due(1).unwrap();
    timer.apply(Cmd::Sync(at("ran"), 2), 2);
    let (_, ran) = timer.pop_due(2).unwrap();
    timer.apply(Cmd::Complete(at("ran"), ran), 2);
    timer.apply(Cmd::Sweep(at("swept"), 3, 0), 2);
    let names = [
        "sooner",
        "later",
        "cleared",
        "handed-over",
        "ran",
        "swept",
        "asleep",
    ];
    let found = names.map(|name| (at(name), 100));
    timer.apply(Cmd::Scanned(found.to_vec()), 2);
    let mut due = Vec::new();
    while let Some((address, delivery)) = timer.pop_due(u64::MAX) {
        due.push((address.name().to_owned(), delivery.hint));
    }
    let want = [
        ("swept", 3),
        ("sooner", 50),
        ("asleep", 100),
        ("later", 900),
    ];
    assert_eq!(due, want.map(|(name, at)| (name.to_owned(), at)));
    // The delivery under way is still the one the timer knows.
    timer.apply(Cmd::Sync(at("handed-over"), 1), 3);
    timer.apply(Cmd::Complete(at("handed-over"), delivery), 3);
    assert_eq!(timer.pop_due(u64::MAX).unwrap().1.hint, 1);
    // Once the scan is over nothing is remembered.
    timer.apply(Cmd::Sync(at("cleared"), 7), 4);
    assert!(timer.told.is_none());
}

#[test]
fn a_deploy_brings_forward_what_could_not_run_before_it_and_nothing_else() {
    let other = ActorAddress::new("t", "c", "other").unwrap();
    let mut timer = Timer::default();
    timer.apply(Cmd::BackOff(addr(), 300_000, 1), 0);
    timer.apply(Cmd::Set(other.clone(), 300_000), 0);
    timer.apply(Cmd::Deployed(2), 1_000);
    let wake = timer.by_address[&addr()].wake.unwrap();
    assert!((1_000..2_000).contains(&wake), "{wake}");
    assert_eq!(timer.by_address[&other].wake, Some(300_000));
    // One that is due sooner than that keeps its time.
    timer.apply(Cmd::BackOff(addr(), 1_000, 2), 1_000);
    timer.apply(Cmd::Deployed(3), 1_000);
    assert_eq!(timer.by_address[&addr()].wake, Some(1_000));
}

#[test]
fn a_failure_under_the_classes_before_a_deploy_does_not_wait_its_pause() {
    let mut timer = Timer::default();
    timer.apply(Cmd::Deployed(2), 0);
    timer.apply(Cmd::BackOff(addr(), 300_000, 1), 0);
    assert!(timer.by_address[&addr()].wake.unwrap() < SOON_MS);
    timer.apply(Cmd::BackOff(addr(), 300_000, 2), 0);
    assert_eq!(timer.by_address[&addr()].wake, Some(300_000));
}

#[test]
fn a_scheduler_behind_the_deploy_fence_keeps_the_hint_until_catchup() {
    let address = ActorAddress::new("t", "_jobs", "daily").unwrap();
    let mut timer = Timer::default();
    timer.apply(Cmd::AfterDeploy(address.clone(), 50, 1), 100);
    timer.apply(Cmd::Sweep(address.clone(), 50, 0), 1000);
    // A secrets refresh announces the same deploy again.
    timer.apply(Cmd::Deployed(1), 1000);
    assert!(timer.pop_due(500_000).is_none());
    assert_eq!(timer.by_address[&address].wake, Some(50));
    timer.apply(Cmd::Deployed(2), 500_000);
    assert_eq!(timer.pop_due(500_000).unwrap().1.hint, 50);
    // The deploy can also win the race with the failed delivery.
    timer.apply(Cmd::AfterDeploy(address, 50, 1), 500_000);
    assert_eq!(timer.pop_due(500_000).unwrap().1.hint, 50);
}
