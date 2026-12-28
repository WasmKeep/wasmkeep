use super::*;
use std::collections::BTreeSet;

fn schedule(cron: &str) -> Schedule {
    Schedule {
        cron: Cron::parse(cron).unwrap(),
        zone: Zone::utc(),
        attempts: 12,
    }
}

fn initial() -> State {
    State::new("acme", "news", "digest", 1, schedule("* * * * *"), 0)
}

fn manual(request: &str) -> Event {
    Event::Manual {
        request: request.into(),
    }
}

fn dispatch(state: State, now: i64, event: Event) -> (State, Run) {
    let (state, action) = state.step(now, event);
    let Action::Dispatch(run) = action else {
        panic!("{action:?}")
    };
    assert_eq!(state.active(), Some(run));
    (state, run)
}

#[test]
fn spread_is_stable_and_never_reaches_the_next_minute() {
    assert_eq!(spread("acme", "news", "digest", 60_000), 32);
    let mut slots = [0; 60];
    for i in 0..1000 {
        let delay = spread("acme", "news", &format!("job-{i}"), 0);
        slots[usize::from(delay)] += 1;
    }
    assert!(slots.iter().all(|&n| n > 0 && n < 40), "{slots:?}");
    let s = initial();
    assert_eq!(s.wake_ms(), Some(92_000));
    let (s, a) = s.step(91_999, Event::Wake);
    assert_eq!(a, Action::Idle);
    let (_, run) = dispatch(s, 92_000, Event::Wake);
    assert_eq!(run.scheduled_ms, 60_000);
}

#[test]
fn twelve_saved_failures_bound_a_run_even_when_recovery_repeats_attempts() {
    let (mut s, mut run) = dispatch(initial(), 92_000, Event::Wake);
    let id = run.id;
    let mut now = 92_000;
    for attempt in 1..=12 {
        assert_eq!(run.attempt, attempt);
        assert_eq!(run.id, id);
        let (again, replay) = dispatch(s, now, Event::Recover);
        assert_eq!(run, replay);
        let status = [None, Some(199), Some(300), Some(503)][attempt as usize % 4];
        let (retry, action) = again.step(now, Event::Reply { run, status });
        if attempt == 12 {
            assert_eq!(action, Action::Failed(run));
            assert_eq!(retry.active(), None);
            assert_eq!(retry.next_ms(), Some((now / 60_000 + 1) * 60_000));
            return;
        }
        assert_eq!(action, Action::Idle);
        let delay = [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300][attempt as usize - 1];
        now += delay * 1000;
        assert_eq!(retry.wake_ms(), Some(now));
        let stale = Event::Reply {
            run,
            status: Some(200),
        };
        assert_eq!(
            retry.clone().step(now, stale),
            (retry.clone(), Action::Idle)
        );
        let (waiting, early) = retry.step(now - 1, Event::Recover);
        assert_eq!(early, Action::Idle);
        (s, run) = dispatch(waiting, now, Event::Wake);
    }
}

#[test]
fn manual_pause_resume_and_a_slow_run_keep_the_clock_schedule() {
    let (s, run) = dispatch(initial(), 10, manual("req"));
    assert!(run.manual);
    assert_eq!(s.next_ms(), Some(60_000));
    assert_eq!(s.clone().step(11, manual("other")).1, Action::Refused);
    assert_eq!(s.clone().step(12, manual("req")).1, Action::Duplicate);
    let (s, _) = s.step(13, Event::Pause);
    let (s, _) = s.step(14, Event::Reply { run, status: None });
    let (s, retry) = dispatch(s, 500_000, Event::Recover);
    assert_eq!(run.id, retry.id);
    assert_eq!(retry.attempt, 2);
    let (s, a) = s.step(
        520_000,
        Event::Reply {
            run: retry,
            status: Some(299),
        },
    );
    assert_eq!(a, Action::Done(retry));
    assert_eq!(s.wake_ms(), None);
    assert_eq!(s.clone().step(530_000, manual("other")).1, Action::Refused);
    let (s, _) = s.step(600_000, Event::Resume);
    assert_eq!(s.next_ms(), Some(660_000));
    assert_eq!(s.clone().step(610_000, manual("req")).1, Action::Duplicate);
    let (s, other) = dispatch(s, 610_000, manual("other"));
    assert_ne!(other.id, run.id);
    let (s, _) = s.step(
        780_000,
        Event::Reply {
            run: other,
            status: Some(200),
        },
    );
    assert_eq!(s.next_ms(), Some(840_000));
}

#[test]
fn changes_drain_calls_drop_retries_and_fence_late_replies() {
    let (s, run) = dispatch(initial(), 92_000, Event::Wake);
    let change = |revision| Event::Change {
        revision,
        schedule: Some(schedule("0 * * * *")),
    };
    assert_eq!(s.clone().step(93_000, change(1)).0, s);
    let (s, action) = s.step(94_000, change(2));
    assert_eq!(action, Action::Drain(run));
    assert_eq!(s.clone().step(95_000, Event::Recover).1, Action::Drain(run));
    let late = || Event::Reply {
        run,
        status: Some(201),
    };
    assert_eq!(s.clone().step(96_000, late()).0, s);
    let (s, _) = s.step(97_000, Event::Drained(run));
    assert_eq!(s.next_ms(), Some(3_600_000));
    let (s, current) = dispatch(s, 3_659_999, Event::Wake);
    assert_eq!(s.clone().step(3_660_000, late()).0, s);
    let (s, _) = s.step(
        3_700_000,
        Event::Reply {
            run: current,
            status: None,
        },
    );
    let (s, _) = s.step(
        3_700_001,
        Event::Change {
            revision: 3,
            schedule: None,
        },
    );
    assert_eq!(s.active(), None);
    assert_eq!(s.wake_ms(), None);
    assert_eq!(s.clone().step(8_000_000, Event::Recover).1, Action::Idle);
    assert_eq!(
        s.clone().step(8_000_001, manual("removed")).1,
        Action::Refused
    );
    assert_eq!(s.clone().step(8_000_002, change(2)).0, s);
}

// A crash discards everything except the scheduler checkpoint and the
// target transaction. The target records the id and the effect together.
// Repeat with every pair of cuts, including after a lost answer.
#[test]
fn crash_between_each_step() {
    for first in 0..=6 {
        for second in 0..=6 {
            let mut saved = initial();
            let mut seen = BTreeSet::new();
            let mut effects = Vec::new();
            let mut selected = None;
            let mut done = false;
            for cut in [first, second, 7] {
                let now = 60_000 * 10_000_000 + 59_999;
                if cut == 0 {
                    continue;
                }
                let (decision, action) = saved.clone().step(now, Event::Recover);
                if done {
                    assert_eq!(action, Action::Idle);
                    continue;
                }
                let Action::Dispatch(run) = action else {
                    panic!("{action:?}")
                };
                assert_eq!(run.scheduled_ms, 60_000 * 10_000_000);
                assert_eq!(run.attempt, 1);
                assert_eq!(*selected.get_or_insert(run), run);
                if cut == 1 {
                    continue;
                } // before the dispatch is saved
                saved = decision;
                if cut == 2 {
                    continue;
                } // before the target is called
                assert_eq!(saved.clone().step(now, Event::Wake).1, Action::Idle);
                let apply = !seen.contains(&run.id);
                if cut == 3 {
                    continue;
                } // before the target commits
                if apply {
                    effects.push(run.scheduled_ms);
                    seen.insert(run.id);
                }
                if cut == 4 {
                    continue;
                } // before the answer arrives
                let (next, result) = saved.clone().step(
                    now,
                    Event::Reply {
                        run,
                        status: Some(204),
                    },
                );
                assert_eq!(result, Action::Done(run));
                if cut == 5 {
                    continue;
                } // before the result is saved
                saved = next;
                done = true;
            }
            assert!(done && saved.active().is_none());
            assert_eq!(effects, [60_000 * 10_000_000]);
            assert_eq!(saved.next_ms(), Some(60_000 * 10_000_001));
        }
    }
}

// Generated histories. The independent oracle here uses integer minutes,
// with no cron parser or search. Keep the seed in the assertion output.
#[test]
fn property_one_active_and_only_the_latest_after_random_outages() {
    for seed in 1..=100_u64 {
        let mut x = seed;
        let mut now = 0;
        let mut s = initial();
        let mut paused = false;
        let mut completed = BTreeSet::new();
        let mut next = 60_000;
        for _ in 0..300 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            now += ((x >> 24) % 9_000_000) as i64;
            let before = s.active();
            let event = match (x >> 16) % 10 {
                0 => {
                    paused = true;
                    Event::Pause
                }
                1 if paused => {
                    paused = false;
                    next = (now / 60_000 + 1) * 60_000;
                    Event::Resume
                }
                2 => manual(&format!("r{}", x % 50)),
                3..=5 if let Some(run) = before => Event::Reply {
                    run,
                    status: if x & 1 == 0 { None } else { Some(200) },
                },
                6..=7 => Event::Recover,
                _ => Event::Wake,
            };
            let wake = matches!(event, Event::Wake | Event::Recover);
            let (after, action) = s.step(now, event);
            if wake && !paused && before.is_none() {
                let latest = now / 60_000 * 60_000;
                let due = latest >= next
                    && now >= latest + i64::from(spread("acme", "news", "digest", latest)) * 1000;
                assert_eq!(matches!(action, Action::Dispatch(_)), due, "seed {seed}");
            }
            match action {
                Action::Dispatch(run) => {
                    assert_eq!(after.active(), Some(run));
                    assert!(!completed.contains(&run.id), "seed {seed}");
                    if let Some(old) = before {
                        assert_eq!(old, run, "seed {seed}");
                    } else {
                        assert!(!paused);
                        if !run.manual {
                            assert_eq!(run.scheduled_ms, now / 60_000 * 60_000);
                        }
                    }
                }
                Action::Done(run) | Action::Failed(run) => {
                    assert_eq!(before, Some(run));
                    assert!(completed.insert(run.id));
                    assert_eq!(after.active(), None);
                    next = (now / 60_000 + 1) * 60_000;
                }
                _ => assert_eq!(before.map(|r| r.id), after.active().map(|r| r.id)),
            }
            s = after;
        }
    }
}

// A timeout can be saved even if the target committed. Lose the scheduler
// on either side of that save. Later wakes must finish the original work
// before considering any new date.
#[test]
fn lost_answer_and_outage_across_a_retry_checkpoint() {
    for saved_timeout in [false, true] {
        let (admitted, original) = dispatch(initial(), 92_000, Event::Wake);
        let mut effects = BTreeSet::from([original.id]);
        let (retry, _) = admitted.clone().step(
            93_000,
            Event::Reply {
                run: original,
                status: None,
            },
        );
        let checkpoint = if saved_timeout { retry } else { admitted };
        let restart = 365 * 86_400_000_i64;
        let (s, replay) = dispatch(checkpoint, restart, Event::Recover);
        assert_eq!(replay.attempt, if saved_timeout { 2 } else { 1 });
        assert_eq!(replay.scheduled_ms, original.scheduled_ms);
        assert!(!effects.insert(replay.id));
        assert_eq!(
            s.clone().step(restart, manual("competing")).1,
            Action::Refused
        );
        let (s, done) = s.step(
            restart,
            Event::Reply {
                run: replay,
                status: Some(200),
            },
        );
        assert_eq!(done, Action::Done(replay));
        assert_eq!(s.next_ms(), Some(restart + 60_000));
        assert_eq!(s.clone().step(restart, Event::Recover).1, Action::Idle);
        let (s, latest) = dispatch(s, restart * 2 + 59_999, Event::Recover);
        assert_eq!(latest.scheduled_ms, restart * 2);
        assert!(effects.insert(latest.id));
        let (s, _) = s.step(
            restart * 2 + 59_999,
            Event::Reply {
                run: latest,
                status: Some(200),
            },
        );
        assert_eq!(s.next_ms(), Some(restart * 2 + 60_000));
        assert_eq!(effects.len(), 2);
    }
}

#[test]
fn each_job_sets_its_own_attempt_limit() {
    for attempts in [1, 2, 100] {
        let mut job = schedule("* * * * *");
        job.attempts = attempts;
        let mut state = State::new("acme", "news", "digest", 1, job, 0);
        let mut now = 92_000;
        for n in 1..=attempts {
            let (active, run) = dispatch(state, now, Event::Wake);
            assert_eq!(run.attempt, n);
            let (next, action) = active.step(now, Event::Reply { run, status: None });
            if n == attempts {
                assert_eq!(action, Action::Failed(run));
                break;
            }
            assert_eq!(action, Action::Idle);
            if n >= 10 {
                assert_eq!(next.wake_ms(), Some(now + 300_000));
            }
            now = next.wake_ms().unwrap();
            state = next;
        }
    }
}
