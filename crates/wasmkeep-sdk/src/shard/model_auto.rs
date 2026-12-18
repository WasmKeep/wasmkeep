//! The model test of a map that reshards itself (ADR 0049, amendment of
//! 2026-12-18): the keeper's policy over the same world as the changes'
//! model, with its readings between every step of every change, faults,
//! and restores of each actor.
use super::repairs::{Frame, restored};
use super::*;
use crate::shard::auto::{self, AutoState, AutoStatus, Policy};

/// A policy at the model's scale: the clients write 32 keys of a few bytes,
/// one in ten of 300, so shards cross 600 bytes and fall under 300.
fn small_policy() -> Policy {
    Policy {
        interval_ms: 40,
        split_above: 600,
        merge_below: 300,
        merge_after: 2,
        gap_ms: 40,
        max_shards: SHARDS - 1,
        min_shards: 1,
        reopen_limit: 3,
        // A split's target is the keeper's next number: the model has
        // actors 0 to SHARDS - 1 only.
        max_numbers: SHARDS - 1,
    }
}
impl World {
    fn auto(&self) -> AutoStatus {
        auto::status_in(&mut self.ctx(KEEPER, true)).unwrap()
    }
    fn set_auto(&self, p: Policy) {
        let mut c = self.ctx(KEEPER, true);
        auto::set_policy(&mut c, p).unwrap();
        c.flush().unwrap();
    }
    /// The keeper's reading, now.
    fn read_now(&self) {
        self.actors[KEEPER].borrow_mut().alarm = Some(self.now.get());
        self.fire(KEEPER);
    }
    fn any_change_row(&self) -> bool {
        (0..SHARDS).any(|n| self.change_row(&shard(n)).is_some())
    }
}
fn stopped(s: &AutoStatus) -> Option<&str> {
    match &s.state {
        AutoState::Stopped { reason, .. } => Some(reason.as_str()),
        _ => None,
    }
}

/// A1, A3: with a policy and no operator call, a map that grows splits and,
/// its shards small again, merges; every change an ordinary one (the same
/// invariant after every event, every key settled at the end), the keeper
/// reading between every step of every change (its interval is shorter
/// than a step's), with kills, lost and late calls. One change at a time:
/// the keeper's one grant says so, and the reading never decides while a
/// grant or a change row is there.
#[test]
fn automatic_changes_at_every_step_under_faults() {
    let seeds: u64 = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(40, |n: u64| n / 5 + 1);
    let (mut splits, mut merges, mut stops) = (0u64, 0u64, BTreeMap::<String, u64>::new());
    for seed in 0..seeds {
        let mut r = Run::new(20_000 + seed, small());
        r.w.set_auto(small_policy());
        {
            let mut f = r.w.f.borrow_mut();
            f.p = Probs {
                kill: 0.003,
                lost_before: 0.04,
                lost_after: 0.04,
                late: 0.03,
                upload: [0.0, 0.3, 1.0][(seed % 3) as usize],
                uploading: 0.03,
                alarm_lost: 0.02,
                duplicate: 0.03,
            };
        }
        r.w.carry_late.set(true);
        r.w.faults(true);
        let mut entries = r.w.map().entries.len();
        let mut busy_reads = 0;
        for _ in 0..3_000 {
            // A reading while a grant is held decides nothing.
            if r.w.keeper_busy() && r.w.next_alarm().is_some_and(|(_, n)| n == KEEPER) {
                busy_reads += 1;
            }
            r.go(1, 3);
            let n = r.w.map().entries.len();
            if n > entries {
                splits += 1;
            } else if n < entries {
                merges += 1;
            }
            entries = n;
            if stopped(&r.w.auto()).is_some() {
                break;
            }
        }
        if let Some(reason) = stopped(&r.w.auto()) {
            *stops.entry(reason.to_owned()).or_default() += 1;
        }
        r.w.carry_late.set(false);
        // Off, so the last change ends and the map settles.
        auto::set_policy(
            &mut r.w.ctx(KEEPER, true),
            Policy {
                max_shards: 1,
                min_shards: 1,
                ..small_policy()
            },
        )
        .unwrap();
        r.w.actors[KEEPER].borrow_mut().alarm = None;
        r.finish(&format!("seed {seed}, automatic"));
        assert!(
            busy_reads > 0 || seed > 0,
            "the keeper never read under a grant"
        );
    }
    eprintln!("automatic: {splits} splits, {merges} merges, stops {stops:?}");
    assert!(splits >= seeds, "{splits} splits in {seeds} seeds");
    assert!(merges >= seeds / 4, "{merges} merges in {seeds} seeds");
    // Under kills and lost calls a change may be cancelled or give up: the
    // policy then stops (`not committed`) rather than ask again.
    for reason in stops.keys() {
        assert!(
            [
                "not committed",
                "reopened",
                "too many shards",
                "silent",
                "refused"
            ]
            .contains(&reason.as_str()),
            "{stops:?}"
        );
    }
}

/// A2: a policy that would split forever (one key holds a shard's bytes)
/// stops with its reason, `one key`, and starts nothing.
#[test]
fn a_policy_that_would_split_forever_stops_with_its_reason() {
    let r = Run::new(31, small());
    // One key left, larger than `split_above`.
    for n in 0..32 {
        let key = format!("key{n}").into_bytes();
        let _ = r.w.client(
            &shard(0),
            &key,
            KeyOp::Delete {
                expect: Expect::Any,
                durable: true,
            },
        );
    }
    let put = r.w.client(
        &shard(0),
        b"big",
        KeyOp::Put {
            value: vec![b'x'; 400],
            options: PutOptions::default(),
        },
    );
    assert_eq!(put.unwrap().0, 200);
    r.w.set_auto(Policy {
        split_above: 100,
        merge_below: 0,
        ..small_policy()
    });
    for _ in 0..50 {
        r.w.now.set(r.w.now.get() + 50);
        r.w.read_now();
        if stopped(&r.w.auto()).is_some() {
            break;
        }
    }
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("one key"), "{st:?}");
    assert!(!r.w.any_change_row(), "a change was started");
    assert_eq!(r.w.map().entries.len(), 1);
    // Stopped: no alarm, and nothing restarts by itself.
    assert_eq!(r.w.actors[KEEPER].borrow().alarm, None);
    r.w.now.set(r.w.now.get() + 10_000);
    let _ = r.w.deliver(DRIVER, KEEPER, "status", &[]);
    assert_eq!(r.w.actors[KEEPER].borrow().alarm, None);
}

/// A4: a held map starts nothing: the reading stops, `held`, before it
/// reads a shard; no change row anywhere and the map as it was.
#[test]
fn a_held_map_starts_nothing() {
    let r = Run::new(32, small());
    let before = r.w.map();
    r.w.set_auto(Policy {
        split_above: 1 << 10,
        merge_below: 0,
        ..small_policy()
    });
    // Large enough to be split, were it not held.
    for n in 0..8 {
        let _ = r.w.client(
            &shard(0),
            format!("large{n}").as_bytes(),
            KeyOp::Put {
                value: vec![b'y'; 300],
                options: PutOptions::default(),
            },
        );
    }
    r.w.set_hold(Some("m"));
    let calls = r.w.calls.borrow().get("inspect").copied().unwrap_or(0);
    r.w.read_now();
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("held"), "{st:?}");
    assert_eq!(
        r.w.calls.borrow().get("inspect").copied().unwrap_or(0),
        calls
    );
    assert!(!r.w.any_change_row());
    assert_eq!(r.w.map(), before);
    // Lifted, it stays stopped until `auto` is asked again.
    r.w.set_hold(None);
    r.w.now.set(r.w.now.get() + 10_000);
    r.w.read_now();
    assert_eq!(stopped(&r.w.auto()), Some("held"));
    assert!(!r.w.any_change_row());
    r.w.set_auto(Policy {
        split_above: 1 << 10,
        merge_below: 0,
        ..small_policy()
    });
    r.w.read_now();
    assert!(
        r.w.any_change_row(),
        "asked again, it splits: {:?}",
        r.w.auto()
    );
}

/// A3's alarm rule: a policy `on` whose alarm was cleared (a keeper of 0.16
/// run across one alarm, or a lost alarm) is woken by the next event of the
/// keeper.
#[test]
fn a_policy_on_without_an_alarm_is_woken_by_any_keeper_event() {
    let r = Run::new(33, small());
    r.w.set_auto(small_policy());
    r.w.actors[KEEPER].borrow_mut().alarm = None;
    let _ = r.w.deliver(DRIVER, KEEPER, "status", &[]);
    assert!(r.w.actors[KEEPER].borrow().alarm.is_some());
}

/// A5's promise, over restores: frames of one automatic split, then each of
/// the source, the target, the keeper and the directory put back alone to
/// each earlier frame, with no hold, and one reading. Whenever `check`
/// (with the whole inventory) would report the map unclean, the reading
/// must stop or start nothing; the cases where it starts a change anyway
/// are the ones A5 lists as unseen, and are counted and named here.
#[test]
fn restores_of_each_actor_stop_the_policy_or_start_nothing() {
    let (f, _) = auto_frames(34);
    let end = f.len() - 1;
    let actors = [
        shard(0),
        shard(1),
        KEEPER.to_owned(),
        "directory".to_owned(),
    ];
    let mut outcomes: BTreeMap<String, u64> = BTreeMap::new();
    let mut unseen: Vec<String> = Vec::new();
    for who in &actors {
        for t in 0..end {
            let w = restored(34, &f[end], &[(who.as_str(), &f[t])]);
            let report = w.report(Some(SHARDS - 1));
            let unclean = report.lines.iter().any(|l| l.blocks());
            w.read_now();
            let st = w.auto();
            // The reading's own decision, not a change row the restore left.
            let started = st.found.starts_with("split") || st.found.starts_with("merge");
            let what = match (&st.state, started) {
                (AutoState::Stopped { reason, line, .. }, _) => format!(
                    "stopped {reason} {}",
                    line.split(' ').next().unwrap_or_default()
                ),
                (_, true) => "started".into(),
                (_, false) => format!("no change ({})", st.found),
            };
            if unclean && what == "started" {
                unseen.push(format!(
                    "{who} put back to frame {t}: {:?}",
                    report
                        .lines
                        .iter()
                        .filter(|l| l.blocks())
                        .collect::<Vec<_>>()
                ));
            }
            *outcomes
                .entry(format!(
                    "{} {what}",
                    if unclean { "unclean" } else { "clean" }
                ))
                .or_default() += 1;
        }
    }
    eprintln!("restores: {outcomes:?}");
    eprintln!("unseen: {unseen:#?}");
    // A source, a target and the directory put back are always seen; a
    // keeper put back alone is A5's blind spot only when no shard saw a later
    // op, which one automatic split cannot reach: no case is unseen here.
    assert!(unseen.is_empty(), "{unseen:#?}");
    assert!(
        outcomes.keys().any(|k| k.starts_with("unclean stopped")),
        "{outcomes:?}"
    );
    // A map `check` finds clean is stopped only by a keeper put back: a
    // shard numbered past its `next_shard` (`beyond`, with the keeper's own
    // highest) or an op past its `next_op` (`rewound`).
    for k in outcomes.keys().filter(|k| k.starts_with("clean stopped")) {
        assert!(
            k == "clean stopped check beyond" || k == "clean stopped check rewound",
            "{outcomes:?}"
        );
    }
}

/// Frames of one automatic split (max_shards 2), no faults: the world
/// after every event from the policy's first reading to the split's end.
fn auto_frames(seed: u64) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.set_auto(Policy {
        split_above: 200,
        merge_below: 0,
        max_shards: 2,
        ..small_policy()
    });
    let mut out = vec![r.w.frame()];
    let mut started = false;
    for _ in 0..5_000 {
        let done = r.go(1, 1);
        out.push(r.w.frame());
        started |= r.w.any_change_row();
        if started && done && r.w.quiescent() && r.w.map().entries.len() == 2 {
            break;
        }
    }
    assert_eq!(r.w.map().entries.len(), 2, "{:?}", r.w.auto());
    (out, r.c)
}

/// #686, item 4: the shard's `aside` route reopens a range set aside or
/// drops its rows, only while the map is held, only for that exact range,
/// and a drop only with at most the rows the operator counted.
#[test]
fn an_aside_range_is_reopened_or_dropped_only_under_the_hold() {
    let r = Run::new(35, small());
    let me = shard(0);
    let (ranges, _) = node::ranges_in(&mut r.w.ctx(&me, true)).unwrap();
    let (lo, hi) = (ranges[0].lo, ranges[0].hi);
    let key = (0..)
        .map(|n| format!("aside{n}").into_bytes())
        .find(|k| {
            let p = directory::point(k);
            p >= lo && hi.is_none_or(|h| p < h)
        })
        .unwrap();
    let put = r.w.client(
        &me,
        &key,
        KeyOp::Put {
            value: b"v".to_vec(),
            options: PutOptions::default(),
        },
    );
    assert_eq!(put.unwrap().0, 200);
    let set_aside = || {
        let mut c = r.w.ctx(&me, true);
        let n = c
            .exec(
                "UPDATE wasmkeep_shard_ranges SET state = 'aside' WHERE state = 'serving' \
                 AND rowid = (SELECT min(rowid) FROM wasmkeep_shard_ranges)",
                &[],
            )
            .unwrap();
        assert_eq!(n, 1);
        c.flush().unwrap();
    };
    let aside = |lo: u64, how: auto::AsideHow| {
        r.w.deliver(DRIVER, &me, "aside", &auto::encode_aside(lo, hi, how))
            .unwrap()
    };
    let state = || node::ranges_in(&mut r.w.ctx(&me, true)).unwrap().0[0].state;
    set_aside();
    // Not held: refused, nothing changed.
    assert_eq!(aside(lo, auto::AsideHow::Reopen).0, 409);
    assert_eq!(state(), State::Aside);
    r.w.set_hold(Some("m"));
    // Not that range: refused.
    assert_eq!(aside(lo + 1, auto::AsideHow::Reopen).0, 409);
    // Reopened: it serves again, its row kept.
    let (s, b) = aside(lo, auto::AsideHow::Reopen);
    assert_eq!((s, Reader::new(&b).u64()), (200, Some(1)));
    assert_eq!(state(), State::Serving);
    r.w.set_hold(None);
    let got = r.w.client(&me, &key, KeyOp::Get).unwrap();
    assert_eq!(got.0, 200);
    // Set aside again and dropped: fewer rows than it holds is refused.
    set_aside();
    r.w.set_hold(Some("m"));
    assert_eq!(aside(lo, auto::AsideHow::Drop { rows: 0 }).0, 409);
    assert_eq!(state(), State::Aside);
    let mut calls = 0;
    loop {
        let (s, b) = aside(lo, auto::AsideHow::Drop { rows: u64::MAX });
        assert_eq!(s, 200, "{}", String::from_utf8_lossy(&b));
        calls += 1;
        if Reader::new(&b).u64() == Some(1) {
            break;
        }
        assert!(calls < 1_000);
    }
    let (left, _) = node::ranges_in(&mut r.w.ctx(&me, true)).unwrap();
    assert!(left.iter().all(|x| x.lo != lo), "{left:?}");
    // Gone: a second drop finds no such range.
    assert_eq!(aside(lo, auto::AsideHow::Drop { rows: 0 }).0, 409);
}
