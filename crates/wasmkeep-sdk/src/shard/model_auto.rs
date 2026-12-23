//! The model test of a map that reshards itself (ADR 0049, amendment of
//! 2026-12-18): the keeper's policy over the same world as the changes'
//! model, with its readings between every step of every change, faults,
//! and restores of each actor.
use super::repairs::{Frame, restored, restored_with};
use super::*;
use crate::shard::auto::{self, AutoState, AutoStatus, Policy};
use std::collections::BTreeSet;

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
        // The model has actors 0 to SHARDS - 1: SHARDS numbers.
        max_numbers: SHARDS,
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
/// than a step's), with kills, lost and late calls. A reading while a grant
/// is held decides nothing (`waiting`). The keeper never numbers a shard
/// past `max_numbers`. A policy stopped by a fault is set again, as an
/// operator would, so every seed runs its length.
#[test]
fn automatic_changes_at_every_step_under_faults() {
    let seeds: u64 = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(24, |n: u64| n / 5 + 1);
    let (mut splits, mut merges) = (0u64, 0u64);
    let mut stops = BTreeMap::<String, u64>::new();
    let mut steps = BTreeSet::<&'static str>::new();
    let mut busy_reads = 0u64;
    let (mut read_asked, mut read_finishing) = (false, false);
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
        for _ in 0..3_000 {
            let keeper_next = r.w.next_alarm().is_some_and(|(_, n)| n == KEEPER);
            let busy = r.w.keeper_busy();
            let mut source_step = None;
            if keeper_next {
                for n in 0..SHARDS {
                    if let Some(c) = r.w.change_row(&shard(n)) {
                        steps.insert(c.step.as_str());
                        if c.side == change::Side::Source {
                            source_step = Some(c.step);
                        }
                    }
                }
            }
            let before = r.w.auto().last_at;
            let inspects = r.w.calls.borrow().get("inspect").copied().unwrap_or(0);
            // A late call is one an earlier reading made, before the grant.
            let no_late = r.w.late.borrow().is_empty();
            r.go(1, 3);
            let after = r.w.auto();
            // Under a grant the keeper reads no shard (A6).
            if busy && no_late {
                assert_eq!(
                    r.w.calls.borrow().get("inspect").copied().unwrap_or(0),
                    inspects,
                    "seed {seed}: a shard read under a grant"
                );
            }
            // The keeper's alarm under a grant: it decided nothing.
            if keeper_next
                && busy
                && after.last_at == before
                && r.w.keeper_busy()
                && after.found == "waiting"
            {
                busy_reads += 1;
            }
            // A real reading (no grant) while a source is asked, or
            // finishing after the keeper's end: it waits on the change row.
            if keeper_next && !busy && after.last_at > before {
                match source_step {
                    Some(change::Step::Asked) => read_asked = true,
                    Some(change::Step::Finishing) => read_finishing = true,
                    _ => {}
                }
                if source_step.is_some() && stopped(&after).is_none() {
                    assert!(
                        after.found == "waiting" || after.found.starts_with("missed"),
                        "seed {seed}: decided {} with a change row",
                        after.found
                    );
                }
            }
            if busy && after.last_at > before {
                assert_eq!(
                    after.found, "waiting",
                    "seed {seed}: a reading under a grant decided"
                );
            }
            let next_shard = keeper::numbers(&mut r.w.ctx(KEEPER, true))
                .unwrap()
                .map_or(0, |k| k.next_shard);
            assert!(
                next_shard <= small_policy().max_numbers,
                "seed {seed}: next shard {next_shard}"
            );
            // Each decision is granted at most once (M1).
            let marks = r.w.auto_marks();
            let distinct: BTreeSet<u64> = marks.iter().copied().collect();
            assert_eq!(
                distinct.len(),
                marks.len(),
                "seed {seed}: a decision granted twice: {marks:?}"
            );
            let n = r.w.map().entries.len();
            if n > entries {
                splits += 1;
            } else if n < entries {
                merges += 1;
            }
            entries = n;
            if let Some(reason) = stopped(&after) {
                *stops.entry(reason.to_owned()).or_default() += 1;
                // Set again, as an operator would; not after a stop that
                // would only repeat.
                if reason == "too many shards" {
                    break;
                }
                r.w.set_auto(small_policy());
            }
        }
        r.w.carry_late.set(false);
        // Off, so the last change ends and the map settles.
        r.w.faults(false);
        let off =
            r.w.deliver(DRIVER, KEEPER, "auto", &auto::encode_auto(None));
        assert_eq!(off.map(|a| a.0), Ok(200));
        assert_eq!(r.w.auto().state, AutoState::Off);
        r.finish(&format!("seed {seed}, automatic"));
    }
    eprintln!(
        "automatic: {splits} splits, {merges} merges, stops {stops:?}, steps {steps:?}, {busy_reads} reads under a grant"
    );
    assert!(splits >= seeds, "{splits} splits in {seeds} seeds");
    assert!(busy_reads > 0, "the keeper never read under a grant");
    assert!(read_asked, "no reading while a source was asked");
    assert!(read_finishing, "no reading while a source was finishing");
    assert!(merges >= seeds / 2, "{merges} merges in {seeds} seeds");
    // A reading fell in every step of a change, on either side. Not
    // `cancelling`: only an operator's `cancel` or the reopen limit cancels
    // an automatic change, which these faults do not reach.
    for step in [
        "asked",
        "copying",
        "closed",
        "sealed",
        "committed",
        "cleaning",
        "finishing",
        "incoming",
        "open",
    ] {
        assert!(steps.contains(step), "no reading during {step}: {steps:?}");
    }
    // Under kills and lost calls a change may be cancelled or give up: the
    // policy then stops rather than ask again.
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

/// A world whose shard 0 is above `split_above`, with the policy on.
fn grown(seed: u64) -> Run {
    let r = Run::new(seed, small());
    r.w.set_auto(Policy {
        split_above: 1 << 10,
        merge_below: 0,
        ..small_policy()
    });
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
    r
}
impl World {
    /// The marks of the automatic changes the keeper granted, one per op.
    fn auto_marks(&self) -> Vec<u64> {
        self.ctx(KEEPER, true)
            .query("SELECT mark FROM wasmkeep_shard_auto_ops ORDER BY op", &[])
            .unwrap()
            .iter()
            .map(|r| match r[0] {
                Value::Integer(m) => m as u64,
                _ => panic!("{r:?}"),
            })
            .collect()
    }
    /// Runs the shards' alarms (not the keeper's) until none is set, or
    /// `n` of them.
    fn shards_settle(&self, n: usize) {
        for _ in 0..n {
            let Some((at, name)) = self
                .actors
                .iter()
                .filter(|(n, _)| n.as_str() != KEEPER)
                .filter_map(|(n, a)| a.borrow().alarm.map(|t| (t, n.clone())))
                .min()
            else {
                return;
            };
            self.now.set(self.now.get().max(at));
            self.fire(&name);
        }
    }
}

/// M1 (A3, step 5): a `start` the policy no longer stands behind is refused
/// at `begin`: after `auto_off`, and after the policy was set again (its
/// pending decision gone). The source drops it; no automatic grant.
#[test]
fn a_start_the_policy_no_longer_stands_behind_is_refused_at_begin() {
    for again in [false, true] {
        let r = grown(36);
        let before = r.w.map();
        // The reading decides and sends `start`; the source's `begin` waits
        // for its alarm.
        r.w.read_now();
        assert!(r.w.auto().found.starts_with("split"), "{:?}", r.w.auto());
        assert!(r.w.change_row(&shard(0)).is_some());
        if again {
            r.w.set_auto(Policy {
                split_above: 1 << 10,
                merge_below: 0,
                ..small_policy()
            });
            r.w.actors[KEEPER].borrow_mut().alarm = None;
        } else {
            let off =
                r.w.deliver(DRIVER, KEEPER, "auto", &auto::encode_auto(None));
            assert_eq!(off.map(|a| a.0), Ok(200));
        }
        r.w.shards_settle(200);
        assert!(r.w.change_row(&shard(0)).is_none(), "the source kept it");
        assert!(
            r.w.auto_marks().is_empty(),
            "granted: {:?}",
            r.w.auto_marks()
        );
        assert!(!r.w.keeper_busy());
        assert_eq!(r.w.map(), before);
    }
    // The decision still pending is granted, once.
    let r = grown(37);
    r.w.read_now();
    r.w.shards_settle(1);
    assert_eq!(r.w.auto_marks().len(), 1);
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

/// A5's promise, over restores (M3). Two histories, each a sequence of
/// frames: one automatic split; an automatic split then an automatic merge
/// back. Bases are points of each history, in flight and at its end; each
/// of the source, the target, the keeper and the directory is put back
/// alone to every earlier frame of that base, with no hold, the policy
/// raised so that a further change is due. The world then runs every alarm
/// until the policy stops, starts a change, or 400 events.
///
/// - No reading starts a change while `check` (the whole inventory)
///   reports the map unclean.
/// - A change a reading starts runs: the source's `begin` is granted for
///   that decision (its mark recorded) before the policy is turned off.
/// - A map clean at the restore keeps one server per point after every
///   event; with the policy then off and every change run out, it settles:
///   each key served by the shard the map names, no row outside a range.
/// - A map left unclean where the policy neither stops nor starts is
///   exactly one whose keeper holds a grant no source drives (the keeper
///   put back with it, or its source put back before it): the policy reads
///   no shard under a grant, so this is A5's case it cannot see. Past the
///   give-up and its margin, it stops on it (`check`, line `grant`).
/// - A keeper put back between the two changes is stopped by `rewound`.
/// - A target put back behind a source past its commit (#786) is `check`'s
///   line `lost` at the restore. The cases where it is the only line, that
///   `check` read as clean before, are exactly the 8 of a split where the
///   target goes back to each frame before it opened, from the base where
///   the source is finishing (in the split's history, and in the split and
///   merge's when a base falls there). (The others are a merge's target,
///   shard 0, put back to before the merge, already unclean by
///   `ungranted`.) A merge's target put back to before the split, serving
///   the whole range from that point, is `stale`. None is left that `check`
///   reads as clean: a map clean at the restore settles.
#[test]
fn restores_of_each_actor_stop_the_policy_or_start_nothing() {
    let mut total: BTreeMap<String, u64> = BTreeMap::new();
    let mut starts = 0;
    let mut lost: Vec<String> = Vec::new();
    for (name, history) in [
        ("split", auto_frames(34, false)),
        ("split and merge", auto_frames(34, true)),
    ] {
        let (f, c) = history;
        let end = f.len() - 1;
        let bases: BTreeSet<usize> = [end / 4, end / 2, 3 * end / 4, end].into_iter().collect();
        for &base in &bases {
            for who in [
                shard(0),
                shard(1),
                KEEPER.to_owned(),
                "directory".to_owned(),
            ] {
                for t in 0..base {
                    let case = format!("{name}, base {base}, {who} put back to frame {t}");
                    let (what, started) = restore_case(&f[base], &c, &who, &f[t], &case);
                    starts += usize::from(started);
                    if what.contains("lost alone") {
                        lost.push(case.clone());
                    }
                    *total.entry(what).or_default() += 1;
                }
            }
        }
    }
    eprintln!("restores ({starts} started from a clean map): {total:#?}");
    assert!(starts > 0, "no change started: {total:?}");
    assert!(total.keys().any(|k| k.contains("rewound")), "{total:?}");
    assert!(total.keys().any(|k| k.contains("line grant")), "{total:?}");
    // Each history's split, from the one base where its source is
    // finishing: its target put back to each frame before it opened.
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for case in &lost {
        let (at, frame) = case.rsplit_once(" put back to frame ").unwrap();
        groups.entry(at.into()).or_default().push(frame.into());
    }
    assert!(!groups.is_empty(), "{total:?}");
    for (at, frames) in &groups {
        assert!(at.ends_with(&format!(", {}", shard(1))), "{at}: {lost:?}");
        let expected: Vec<String> = (0..8).map(|t| t.to_string()).collect();
        assert_eq!(frames, &expected, "{at}: {total:?}");
    }
    assert!(groups.keys().any(|k| k.starts_with("split, ")), "{lost:?}");
    for k in total.keys() {
        // A map `check` finds clean at the restore is stopped by:
        // - a keeper put back: a shard numbered past its `next_shard`
        //   (`beyond`) or an op past its `next_op` (`rewound`);
        // - a source put back to before its `begin`: the keeper answers it
        //   from its record, an op it ended long ago (`ungranted`);
        // - a restored automatic change that then ends uncommitted.
        if k.starts_with("clean stopped") {
            assert!(
                [
                    "check beyond",
                    "check rewound",
                    "check ungranted",
                    "not committed op"
                ]
                .iter()
                .any(|e| k.ends_with(e)),
                "{total:?}"
            );
        }
    }
}

/// One restore: returns its outcome, and whether the policy started a
/// change (from a clean map: anything else panics).
fn restore_case(last: &Frame, c: &Clients, who: &str, back: &Frame, case: &str) -> (String, bool) {
    let w = restored(34, last, &[(who, back)]);
    auto::replace_policy(
        &mut w.ctx(KEEPER, true),
        Policy {
            split_above: 200,
            merge_below: 0,
            max_shards: SHARDS,
            max_numbers: SHARDS,
            ..small_policy()
        },
    )
    .unwrap();
    let blocking = |w: &World| -> Vec<String> {
        w.report(Some(SHARDS - 1))
            .lines
            .iter()
            .filter(|l| l.blocks())
            .map(|l| format!("{l:?}"))
            .collect()
    };
    let at_restore = blocking(&w);
    let clean = at_restore.is_empty();
    // #786: a target put back behind its committed source.
    // #786: a target put back behind its committed source; `alone` when no
    // other line made the map unclean, as `check` read it before.
    let lost = at_restore.iter().any(|l| l.starts_with("Lost"));
    let alone = lost && at_restore.len() == 1;
    let busy = w.keeper_busy();
    w.actors[KEEPER].borrow_mut().alarm = Some(w.now.get());
    let mut what = String::from("no change");
    let mut started = false;
    for _ in 0..400 {
        let Some((at, name)) = w.next_alarm() else {
            break;
        };
        let lines = if name == KEEPER {
            blocking(&w)
        } else {
            Vec::new()
        };
        let before = w.auto().last_at;
        w.now.set(w.now.get().max(at));
        w.fire(&name);
        if clean {
            one_server(&w, c, case);
        }
        if name != KEEPER {
            continue;
        }
        let st = w.auto();
        if let AutoState::Stopped { reason, line, .. } = &st.state {
            what = format!(
                "stopped {reason} {}",
                line.split(' ').next().unwrap_or_default()
            );
            break;
        }
        if st.last_at != before && (st.found.starts_with("split") || st.found.starts_with("merge"))
        {
            assert!(lines.is_empty(), "{case}: {} while {lines:?}", st.found);
            what = "started".into();
            started = true;
            break;
        }
    }
    if started {
        // The change runs: the source's `begin` is granted, for this
        // decision (its mark recorded), before the policy is turned off.
        let marks = w.auto_marks().len();
        let mut n = 0;
        while w.auto_marks().len() == marks && n < 400 {
            let Some((at, name)) = w.next_alarm() else {
                break;
            };
            w.now.set(w.now.get().max(at));
            w.fire(&name);
            if clean {
                one_server(&w, c, case);
            }
            n += 1;
        }
        assert_eq!(
            w.auto_marks().len(),
            marks + 1,
            "{case}: the started change was never granted: {:?}, keeper busy {}",
            w.auto(),
            w.keeper_busy()
        );
        what = "started, granted".into();
    }
    if what == "no change" && !clean {
        // Neither stopped nor started over an unclean map: the keeper holds a
        // grant that no source drives (the keeper put back with it, or its
        // source put back before it), and reads no shard under a grant.
        assert!(
            busy && w.keeper_busy(),
            "{case}: unclean, the policy {:?}",
            w.auto()
        );
        assert_eq!(w.auto().found, "waiting", "{case}");
        // Past the give-up and its margin, it stops on the grant.
        w.now
            .set(w.now.get() + small().give_up_after_ms + auto::GRANT_MARGIN_MS + 1);
        w.read_now();
        let st = w.auto();
        assert!(
            matches!(&st.state, AutoState::Stopped { reason, line, .. } if reason == "check" && line.starts_with("grant")),
            "{case}: {st:?}"
        );
        what = "stopped check, line grant".into();
    }
    if clean {
        // The policy off, every change run out: one server throughout, and
        // the map settles.
        let off = w.deliver(DRIVER, KEEPER, "auto", &auto::encode_auto(None));
        assert_eq!(off.map(|a| a.0), Ok(200), "{case}");
        let mut n = 0;
        while !w.quiescent() && n < 5_000 {
            let Some((at, name)) = w.next_alarm() else {
                break;
            };
            w.now.set(w.now.get().max(at));
            w.fire(&name);
            one_server(&w, c, case);
            n += 1;
        }
        // A map clean at the restore settles: a target put back behind a
        // committed source is `lost` (#786), never clean. A source put back
        // beside a copy settles once that copy is repaired (0.18).
        if !w.quiescent() && what_is_kept(&w).is_some() {
            kept_copy_is_repaired(&w, c, case);
        }
        assert!(
            w.quiescent(),
            "{case}: not quiescent: {:?} {:?} keeper busy {}, report {:?}",
            w.change_row(&shard(0)),
            w.change_row(&shard(1)),
            w.keeper_busy(),
            w.report(Some(SHARDS - 1)).lines
        );
        settled_after_restore(&w, c, case);
    }
    let clean = if clean { "clean" } else { "unclean" };
    let lost = match (lost, alone) {
        (true, true) => " lost alone",
        (true, false) => " lost",
        _ => "",
    };
    (format!("{clean}{lost} {what}"), started)
}

/// After a restore and a run to the end: every client key served by
/// exactly one shard, the one the map names; no row outside a shard's
/// ranges, no `delta` left. (Not the values: a restore takes writes back.)
fn settled_after_restore(w: &World, c: &Clients, case: &str) {
    let map = w.map();
    for key in &c.keys {
        let served: Vec<u64> = (0..SHARDS)
            .filter(|n| {
                let r = mapped::key_request(&mut w.ctx(&shard(*n), true), key, KeyOp::Get).unwrap();
                parse_refusal(r.0, &r.1).is_none()
            })
            .collect();
        assert_eq!(served.len(), 1, "{key:?} served by {served:?} ({case})");
        assert_eq!(
            map.lookup(directory::point(key)).unwrap().target,
            shard(served[0]),
            "the map and the shards disagree on {key:?} ({case})"
        );
    }
    for n in 0..SHARDS {
        let mut ctx = w.ctx(&shard(n), true);
        let (_, body) = mapped::list_request(&mut ctx, b"", None, 10_000).unwrap();
        let (r, _) = crate::kv::decode_listing(&body).unwrap();
        let (filter, params) = crate::kv::shard::in_ranges(&r, 1);
        let outside = ctx
            .query(
                &format!("SELECT count(*) FROM wasmkeep_shard_kv WHERE NOT {filter}"),
                &params,
            )
            .unwrap();
        assert_eq!(
            node::int(outside[0].first()),
            Some(0),
            "shard {n}: rows outside ({case})"
        );
        let delta = ctx
            .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
            .unwrap();
        assert_eq!(
            node::int(delta[0].first()),
            Some(0),
            "shard {n}: delta left ({case})"
        );
    }
}

/// Frames of one automatic split (max_shards 2), no faults: the world
/// after every event from the policy's first reading to the split's end;
/// with `back`, then an automatic merge back to one shard.
fn auto_frames(seed: u64, back: bool) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.set_auto(Policy {
        split_above: 200,
        merge_below: 0,
        max_shards: 2,
        ..small_policy()
    });
    let mut out = vec![r.w.frame()];
    let run_until = |r: &mut Run, out: &mut Vec<Frame>, entries: usize| {
        let mut started = false;
        for _ in 0..5_000 {
            let done = r.go(1, 1);
            out.push(r.w.frame());
            started |= r.w.any_change_row();
            if started && done && r.w.quiescent() && r.w.map().entries.len() == entries {
                return;
            }
        }
        panic!("not {entries} entries: {:?}", r.w.auto());
    };
    run_until(&mut r, &mut out, 2);
    if back {
        // Merged back: two shards together under `merge_below`.
        auto::replace_policy(
            &mut r.w.ctx(KEEPER, true),
            Policy {
                split_above: 1 << 20,
                merge_below: 1 << 19,
                max_shards: 2,
                ..small_policy()
            },
        )
        .unwrap();
        run_until(&mut r, &mut out, 1);
    }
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

/// #850: a copy never opened (version 0, a target's copy set aside with
/// its change), reopened once it is the only copy, takes the map's version
/// the shard knows (at least 1): it no longer reads as never opened.
#[test]
fn a_reopened_copy_never_opened_takes_the_maps_version() {
    let r = Run::new(36, small());
    let me = shard(0);
    let (ranges, known) = node::ranges_in(&mut r.w.ctx(&me, true)).unwrap();
    let (lo, hi) = (ranges[0].lo, ranges[0].hi);
    {
        let mut c = r.w.ctx(&me, true);
        let n = c
            .exec(
                "UPDATE wasmkeep_shard_ranges SET state = 'aside', version = 0 WHERE lo = ?1",
                &[node::pt(lo)],
            )
            .unwrap();
        assert_eq!(n, 1);
        // The shard knows a later map than its range's: the reopen takes it.
        c.exec(
            "UPDATE wasmkeep_shard_meta SET version = ?1 WHERE id = 1",
            &[Value::Integer(known as i64 + 4)],
        )
        .unwrap();
        c.flush().unwrap();
    }
    r.w.set_hold(Some("m"));
    let (s, b) =
        r.w.deliver(
            DRIVER,
            &me,
            "aside",
            &auto::encode_aside(lo, hi, auto::AsideHow::Reopen),
        )
        .unwrap();
    assert_eq!((s, Reader::new(&b).u64()), (200, Some(1)));
    let (ranges, _) = node::ranges_in(&mut r.w.ctx(&me, true)).unwrap();
    let x = ranges.iter().find(|x| x.lo == lo).unwrap();
    assert_eq!(x.state, State::Serving);
    assert_eq!(x.version, known + 4, "{ranges:?}");
}

// ---------------------------------------------------------------------
// M2: each stop of A4 that a fault sweep does not reach, run directed.

/// `grown`, with the policy's first decision sent and its `begin` granted:
/// the source has a change row with an op.
fn granted(seed: u64, p: Policy) -> Run {
    let r = grown(seed);
    r.w.set_auto(p);
    r.w.read_now();
    r.w.shards_settle(1);
    let row = r.w.change_row(&shard(0)).expect("a change row");
    assert!(row.op.is_some(), "{row:?}");
    assert_eq!(r.w.auto_marks().len(), 1);
    r
}
fn split_policy() -> Policy {
    Policy {
        split_above: 1 << 10,
        merge_below: 0,
        ..small_policy()
    }
}

/// An automatic change whose closed window runs out `reopen_limit` times is
/// cancelled at the source (`cancelling`), ends with the outcome
/// `reopened`, and the keeper stops, `reopened`. Every key settles.
#[test]
fn an_automatic_change_reopened_to_its_limit_stops_the_policy() {
    let mut r = granted(
        40,
        Policy {
            reopen_limit: 2,
            ..split_policy()
        },
    );
    r.w.faults(true);
    // Every last page is lost: the window runs out each round.
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, body| {
        if op == "page" && Page::decode(body).is_ok_and(|p| p.last > 0) {
            Fate::LostBefore
        } else {
            Fate::Deliver
        }
    }));
    let (mut reopened, mut cancelling) = (false, false);
    for _ in 0..2_000 {
        if let Some(c) = r.w.change_row(&shard(0)) {
            reopened |= c.reopenings > 0;
            cancelling |= c.step == change::Step::Cancelling;
        }
        r.go(1, 1);
        if stopped(&r.w.auto()).is_some() {
            break;
        }
    }
    let st = r.w.auto();
    assert!(reopened, "never reopened");
    assert!(cancelling, "never cancelling");
    assert_eq!(stopped(&st), Some("reopened"), "{st:?}");
    assert!(
        matches!(&st.state, AutoState::Stopped { line, .. } if line.ends_with("reopened")),
        "{st:?}"
    );
    r.finish("reopened to its limit");
    assert_eq!(r.w.map().entries.len(), 1);
}

/// An operator's `cancel` of an automatic change stops the policy, `not
/// committed`, and the next reading starts nothing.
#[test]
fn an_operator_cancel_of_an_automatic_change_stops_the_policy() {
    let mut r = granted(41, split_policy());
    let (s, b) = r.cancel(&shard(0));
    assert_eq!(s, 200, "{b}");
    r.finish("cancelled");
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("not committed"), "{st:?}");
    assert!(
        matches!(&st.state, AutoState::Stopped { line, .. } if line.ends_with("cancelled")),
        "{st:?}"
    );
    r.w.now.set(r.w.now.get() + 10_000);
    r.w.read_now();
    assert!(!r.w.any_change_row());
    assert_eq!(r.w.auto_marks().len(), 1);
    assert_eq!(r.w.map().entries.len(), 1);
}

/// A repair's `abandon` of an automatic change stops the policy, `not
/// committed`.
#[test]
fn a_repairs_abandon_of_an_automatic_change_stops_the_policy() {
    let r = granted(42, split_policy());
    let op = r.w.change_row(&shard(0)).unwrap().op.unwrap();
    r.w.set_hold(Some("m"));
    let mut b = Writer::default();
    b.u64(op);
    let (s, body) = r.w.deliver(DRIVER, KEEPER, "abandon", &b.finish()).unwrap();
    assert_eq!(s, 200, "{}", String::from_utf8_lossy(&body));
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("not committed"), "{st:?}");
    assert!(
        matches!(&st.state, AutoState::Stopped { line, .. } if line.contains("abandoned")),
        "{st:?}"
    );
}

/// Three `start`s in a row refused by the source stop the policy,
/// `refused`.
#[test]
fn three_refused_starts_stop_the_policy() {
    let r = grown(43);
    // The source's range held (a reopening not yet in its bucket): it
    // refuses `start` for that entry.
    {
        let mut c = r.w.ctx(&shard(0), true);
        c.exec("UPDATE wasmkeep_shard_ranges SET held = 1", &[])
            .unwrap();
        c.flush().unwrap();
    }
    for n in 0..3 {
        r.w.now.set(r.w.now.get() + 100);
        r.w.read_now();
        let st = r.w.auto();
        if n < 2 {
            assert!(st.found.starts_with("refused"), "{st:?}");
            assert_eq!(stopped(&st), None);
        }
    }
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("refused"), "{st:?}");
    assert!(!r.w.any_change_row());
    assert!(r.w.auto_marks().is_empty());
}

/// A split's source without the `middle` route (an SDK before 0.17: 404)
/// or whose store names no middle (501) counts as refused: three readings
/// and the policy stops, `refused`, having started nothing.
#[test]
fn a_source_without_a_middle_stops_the_policy_refused() {
    let r = grown(45);
    r.w.faults(true);
    let n = std::rc::Rc::new(Cell::new(0u32));
    r.w.f.borrow_mut().script = Some(Box::new({
        let n = n.clone();
        move |_, _, op, _| {
            if op == "middle" {
                n.set(n.get() + 1);
                if n.get() % 2 == 1 {
                    Fate::Answer(404, "not a shard path")
                } else {
                    Fate::Answer(501, "the store names no middle")
                }
            } else {
                Fate::Deliver
            }
        }
    }));
    for k in 0..3 {
        r.w.now.set(r.w.now.get() + 100);
        r.w.read_now();
        let st = r.w.auto();
        if k < 2 {
            assert!(st.found.starts_with("refused: middle: "), "{st:?}");
            assert_eq!(stopped(&st), None);
        }
    }
    r.w.f.borrow_mut().script = None;
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("refused"), "{st:?}");
    assert_eq!(n.get(), 3);
    assert!(!r.w.any_change_row());
    assert!(r.w.auto_marks().is_empty());
}

/// A shard whose `inspect` reports no size (a store that does not count)
/// stops the policy, `no size`, before it decides.
#[test]
fn a_shard_with_no_size_stops_the_policy() {
    let r = grown(46);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| {
        if op == "inspect" {
            Fate::NoSizes
        } else {
            Fate::Deliver
        }
    }));
    r.w.now.set(r.w.now.get() + 100);
    r.w.read_now();
    r.w.f.borrow_mut().script = None;
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("no size"), "{st:?}");
    assert!(!r.w.any_change_row());
    assert!(r.w.auto_marks().is_empty());
}

/// A shard that saw an op the keeper never issued (the keeper put back)
/// stops the policy, `check` with the line `rewound`, before it decides.
#[test]
fn a_keeper_behind_a_shard_stops_the_policy_rewound() {
    let r = grown(44);
    {
        let mut c = r.w.ctx(&shard(0), true);
        c.exec("UPDATE wasmkeep_shard_meta SET seen = 1000", &[])
            .unwrap();
        c.flush().unwrap();
    }
    r.w.read_now();
    let st = r.w.auto();
    assert_eq!(stopped(&st), Some("check"), "{st:?}");
    assert!(
        matches!(&st.state, AutoState::Stopped { line, .. } if line.starts_with("rewound 0")),
        "{st:?}"
    );
    assert!(!r.w.any_change_row());
}

/// What each client key should read once a restored map has settled, with
/// no write after the restore: the value of the shard that served its point
/// at the restore (`serving`, or else a source's `closed` range), never a
/// target's `incoming` copy. A key whose point no single shard serves is
/// left out (`check` reports those).
fn served_at_restore(w: &World, c: &Clients) -> BTreeMap<Vec<u8>, Option<Vec<u8>>> {
    let mut out = BTreeMap::new();
    for key in &c.keys {
        let p = directory::point(key);
        let holding = |state: State| -> Vec<u64> {
            (0..SHARDS)
                .filter(|n| {
                    node::ranges_in(&mut w.ctx(&shard(*n), true))
                        .unwrap()
                        .0
                        .iter()
                        .any(|r| r.state == state && r.lo <= p && r.hi.is_none_or(|h| p < h))
                })
                .collect()
        };
        let serving = holding(State::Serving);
        let one = match serving.as_slice() {
            [n] => *n,
            [] => match holding(State::Closed).as_slice() {
                [n] => *n,
                _ => continue,
            },
            _ => continue,
        };
        let rows = w
            .ctx(&shard(one), true)
            .query(
                "SELECT value FROM wasmkeep_shard_kv WHERE key = ?1",
                &[Value::Blob(key.clone())],
            )
            .unwrap();
        out.insert(
            key.clone(),
            rows.first().and_then(|r| node::blob(r.first())),
        );
    }
    out
}
fn short(v: &[u8]) -> String {
    String::from_utf8_lossy(&v[..v.len().min(8)]).into_owned()
}
/// Each key of `expected` as the shard the map names serves it now; the
/// keys that differ.
fn served_values(w: &World, expected: &BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Vec<String> {
    let map = w.map();
    let mut wrong = Vec::new();
    for (key, want) in expected {
        let target = map.lookup(directory::point(key)).unwrap().target.clone();
        let (status, body) =
            mapped::key_request(&mut w.ctx(&target, true), key, KeyOp::Get).unwrap();
        let got = match status {
            200 => Some(crate::kv::decode_entry(&body).unwrap().value),
            404 => None,
            _ => {
                wrong.push(format!(
                    "{}: refused {status}",
                    String::from_utf8_lossy(key)
                ));
                continue;
            }
        };
        if &got != want {
            wrong.push(format!(
                "{}: {:?} on {target}, served at the restore {:?}",
                String::from_utf8_lossy(key),
                got.as_deref().map(short),
                want.as_deref().map(short),
            ));
        }
    }
    wrong
}
/// The round a target keeps for its change (`None`: no target row).
fn target_round(w: &World, name: &str) -> Option<u64> {
    w.change_row(name)
        .filter(|r| r.side == change::Side::Target)
        .map(|r| r.round)
}

/// Frames of one automatic split whose first seal reached the target but
/// whose answer was lost, the target then unreachable until the source
/// reopened its window: the target holds round 1's seal, then round 2's
/// pages and seal (its first `open` calls lost), while the clients keep
/// writing.
fn reopened_frames(seed: u64) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.set_auto(Policy {
        split_above: 200,
        merge_below: 0,
        max_shards: 2,
        ..small_policy()
    });
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut seen_last = false;
        let mut blocked = 0;
        let mut opens = 0;
        move |_, to, op, body| {
            if op == "page" && !seen_last && Page::decode(body).is_ok_and(|p| p.last > 0) {
                seen_last = true;
                return Fate::LostAfter;
            }
            if seen_last && to == "kv/m.1" && blocked < 6 {
                blocked += 1;
                return Fate::LostBefore;
            }
            // The target then stays sealed in round 2 for a while.
            if op == "open" && opens < 3 {
                opens += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let mut out = vec![r.w.frame()];
    let mut started = false;
    for _ in 0..5_000 {
        let done = r.go(1, 1);
        out.push(r.w.frame());
        started |= r.w.any_change_row();
        if started && done && r.w.quiescent() && r.w.map().entries.len() == 2 {
            r.w.faults(false);
            return (out, r.c);
        }
    }
    panic!("the split did not end: {:?}", r.w.auto());
}

/// #686, item 1: a source put back to an older round of its change, while
/// its target holds the copy (and seal) of a newer one. Each base is a frame
/// of [`reopened_frames`] where the source is in round 2 and the target
/// holds round 2's pages; the source is put back alone to every frame of
/// round 1, with the policy off, and the world runs every alarm.
///
/// - The target never takes a page of a round older than one it holds: the
///   round it keeps never goes down.
/// - Once settled, every key reads what the shard serving it held at the
///   restore: the restored source's rows, never the newer copy of a round
///   the restore took back, nor a mix of the two.
#[test]
fn an_older_source_round_leaves_a_newer_copy_to_a_repair() {
    let seed = 36;
    let (f, c) = reopened_frames(seed);
    let (source, target) = (shard(0), shard(1));
    // Each frame's source row and target row, as the bucket holds them.
    let rows: Vec<(Option<change::ChangeRow>, Option<change::ChangeRow>)> = f
        .iter()
        .map(|fr| {
            let w = restored(seed, fr, &[]);
            (w.change_row(&source), w.change_row(&target))
        })
        .collect();
    let round_of = |i: usize| rows[i].0.as_ref().map(|r| (r.step, r.round));
    // The target's `have` at the reopening: round 2's pages come after it.
    let first_two = (0..f.len())
        .find(|i| round_of(*i).is_some_and(|(_, r)| r >= 2))
        .expect("the source reopened");
    let have_then = rows[first_two].1.as_ref().and_then(|r| r.have).unwrap_or(0);
    let bases: Vec<usize> = (first_two..f.len())
        .filter(|i| {
            round_of(*i).is_some_and(|(s, r)| {
                r >= 2
                    && matches!(
                        s,
                        Step::Copying | Step::Closed | Step::Sealed | Step::Committed
                    )
            }) && rows[*i]
                .1
                .as_ref()
                .is_some_and(|t| t.step == Step::Incoming && t.have.unwrap_or(0) > have_then)
        })
        .collect();
    assert!(!bases.is_empty(), "no base holds round 2's pages");
    // A few bases: the first with round 2's pages, the first sealed in
    // round 2, and the last before the target opened (an opened target and
    // a source put back before its fence are both serving: section 9's
    // case for `repair`, not this one).
    let sealed = bases
        .iter()
        .copied()
        .find(|i| rows[*i].1.as_ref().is_some_and(|t| t.sealed >= 2));
    let mut picked: BTreeSet<usize> = [bases[0], *bases.last().unwrap()].into();
    picked.extend(sealed);
    let olders: Vec<usize> = (0..first_two)
        .filter(|i| {
            round_of(*i).is_some_and(|(s, r)| r == 1 && matches!(s, Step::Copying | Step::Closed))
                && rows[*i].0.as_ref().is_some_and(|r| r.op.is_some())
        })
        .collect();
    assert!(!olders.is_empty());
    let (cases, failures) = source_put_back(seed, &f, &c, &picked, &olders);
    eprintln!("{cases} cases, bases {picked:?}, older frames {olders:?}");
    assert!(
        failures.is_empty(),
        "{} of {cases} cases read a newer round's copy:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The shard that keeps its copy of a source put back by a restore.
fn what_is_kept(w: &World) -> Option<u64> {
    (0..SHARDS).find(|n| w.change_row(&shard(*n)).is_some_and(|r| r.copy.kept))
}
/// How a source put back before its seal beside a copy ends since 0.18, no
/// hold set: its change is cancelled, the copy stays, with every row, and
/// `check` says so; a held repair opens a copy that was sealed and that the
/// map names, and sets any other aside, and the map is clean. Until 0.18
/// the source emptied the copy and sent it again. Returns the rows of the
/// copy, from its range's `lo`, if it was opened: later than the restored
/// source's.
fn kept_copy_is_repaired(w: &World, c: &Clients, case: &str) -> Option<(u64, Held)> {
    let n = what_is_kept(w).unwrap_or_else(|| panic!("{case}: no copy is kept"));
    let row = w.change_row(&shard(n)).unwrap();
    let source = row.peer.clone().unwrap();
    assert!(w.change_row(&source).is_none(), "{case}: still driven");
    let status = w.deliver(DRIVER, &source, "status", &[]).unwrap();
    let status = change::ShardStatus::decode(&status.1).unwrap();
    // `cancelled` alone: it had given up before it heard of the copy.
    let how = |o: &str| o == "cancelled: kept" || o == "cancelled";
    assert!(
        status.outcomes.iter().any(|o| how(&o.2)),
        "{case}: {:?}",
        status.outcomes
    );
    let copy = w.held_by(&shard(n));
    let report = w.report(Some(SHARDS - 1));
    assert!(!report.clean(), "{case}");
    let said = crate::shard::restore::advice(&Names::new("kv", "m"), &report);
    assert!(
        said.iter().any(|l| l.contains("keeps its copy of change")),
        "{case}: {said:?}"
    );
    let report = repairs::repair_once(w).unwrap();
    assert!(report.clean(), "{case}: {:?}", report.lines);
    assert_eq!(w.held_by(&shard(n)), copy, "{case}: the copy lost a row");
    // What was set aside is the operator's: compared, then dropped.
    let (who, lo) = report
        .lines
        .iter()
        .find_map(|l| match l {
            Line::Aside { shard, lo, .. } => Some((*shard, *lo)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{case}: nothing aside, {:?}", report.lines));
    let drop = auto::AsideHow::Drop { rows: 0 };
    restored_sources::clear_aside(w, (who, lo), drop).unwrap();
    w.set_hold(None);
    let mut events = 0;
    while !w.quiescent() && events < 5_000 {
        let Some((at, name)) = w.next_alarm() else {
            break;
        };
        w.now.set(w.now.get().max(at));
        w.fire(&name);
        one_server(w, c, case);
        events += 1;
    }
    (who != n).then_some((row.lo, copy))
}

/// Each base of `f` with the source put back alone to each earlier frame of
/// `olders`, the policy off, and a source that never gives up, gives up
/// before it sent anything (the restore comes a minute after the base, past
/// the model's give-up) or takes the default hour, in turn: every
/// alarm runs, one server per point throughout, the target's round never
/// goes down, and the map settles. Returns the number of cases and those
/// where a key reads other than what the shard serving it held at the
/// restore.
fn source_put_back(
    seed: u64,
    f: &[Frame],
    c: &Clients,
    bases: &BTreeSet<usize>,
    olders: &[usize],
) -> (usize, Vec<String>) {
    let (source, target) = (shard(0), shard(1));
    let mut failures = Vec::new();
    let (mut cases, mut ends) = (0, (0, 0));
    for &base in bases {
        for &t in olders.iter().filter(|t| **t < base) {
            let give_up_after_ms = [0, small().give_up_after_ms, 3_600_000][cases % 3];
            let case = format!(
                "base {base}, source put back to frame {t}, give up after {give_up_after_ms}"
            );
            let w = restored_with(
                Config {
                    give_up_after_ms,
                    ..small()
                },
                seed,
                &f[base],
                &[(&source, &f[t])],
            );
            let off = w.deliver(DRIVER, KEEPER, "auto", &auto::encode_auto(None));
            assert_eq!(off.map(|a| a.0), Ok(200), "{case}");
            let mut expected = served_at_restore(&w, c);
            let mut kept = target_round(&w, &target).unwrap_or(0);
            let mut n = 0;
            while !w.quiescent() && n < 5_000 {
                let Some((at, name)) = w.next_alarm() else {
                    break;
                };
                w.now.set(w.now.get().max(at));
                w.fire(&name);
                one_server(&w, c, &case);
                if let Some(r) = target_round(&w, &target) {
                    assert!(
                        r >= kept,
                        "{case}: the target's round went from {kept} to {r}"
                    );
                    kept = r;
                }
                n += 1;
            }
            if !w.quiescent() {
                ends.0 += 1;
                if let Some((lo, copy)) = kept_copy_is_repaired(&w, c, &case) {
                    // The sealed copy the map names: the later rows.
                    ends.1 += 1;
                    let of = |k: &Vec<u8>| copy.get(k).map(|v| v.1.clone());
                    for (k, v) in &mut expected {
                        if directory::point(k) >= lo {
                            *v = of(k);
                        }
                    }
                }
            }
            assert!(w.quiescent(), "{case}: not quiescent");
            settled_after_restore(&w, c, &case);
            let wrong = served_values(&w, &expected);
            if !wrong.is_empty() {
                failures.push(format!("{case}: {wrong:?}"));
            }
            cases += 1;
        }
    }
    eprintln!(
        "{} of {cases} kept and repaired, {} of them opened",
        ends.0, ends.1
    );
    assert!(ends.0 > 0, "no copy was kept");
    (cases, failures)
}

/// #686, item 1, in one round: a source put back inside its copy while its
/// target took pages it sent later, in the same round. The round alone
/// cannot tell these apart (a source put back to round 1 that reopens takes
/// round 2 again); the source's mark of the pages it sent can. The bases
/// are the frames of round 1 of [`reopened_frames`] where the source is past
/// its grant and the target holds pages (its seal of round 1 included); the
/// source is put back to every earlier frame of the change.
#[test]
fn a_source_put_back_inside_its_round_leaves_a_newer_copy_to_a_repair() {
    let seed = 36;
    let (f, c) = reopened_frames(seed);
    let (source, target) = (shard(0), shard(1));
    let rows: Vec<(Option<change::ChangeRow>, Option<change::ChangeRow>)> = f
        .iter()
        .map(|fr| {
            let w = restored(seed, fr, &[]);
            (w.change_row(&source), w.change_row(&target))
        })
        .collect();
    let granted = |i: usize| {
        rows[i].0.as_ref().is_some_and(|r| {
            r.op.is_some()
                && r.round == 1
                && matches!(
                    r.step,
                    Step::Copying | Step::Closed | Step::Sealed | Step::Committed
                )
        })
    };
    let bases: Vec<usize> = (0..f.len())
        .filter(|i| {
            granted(*i)
                && rows[*i]
                    .1
                    .as_ref()
                    .is_some_and(|t| t.step == Step::Incoming && t.have.unwrap_or(0) > 0)
        })
        .collect();
    assert!(bases.len() > 2, "{bases:?}");
    let picked: BTreeSet<usize> = bases.iter().copied().collect();
    let olders: Vec<usize> = (0..f.len()).filter(|i| granted(*i)).collect();
    let (cases, failures) = source_put_back(seed, &f, &c, &picked, &olders);
    eprintln!("{cases} cases, bases {picked:?}");
    assert!(cases > 10, "{cases} cases, bases {bases:?}");
    assert!(
        failures.is_empty(),
        "{} of {cases} cases read a copy the restore took back:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Frames of a split whose first `open` calls are lost (the target stays
/// sealed and not opened for a while), every actor flushed after each
/// event, so that a frame holds each step the source takes (its steps past
/// the commit are otherwise in the bucket only at its next flush).
fn flushed_frames(seed: u64) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, _| {
            if op == "open" && n < 3 {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    split_half(&mut r);
    let flush_all = |w: &World| {
        for n in 0..SHARDS {
            w.ctx(&shard(n), true).flush().unwrap();
        }
    };
    flush_all(&r.w);
    let mut out = vec![r.w.frame()];
    for _ in 0..5_000 {
        let done = r.go(1, 1);
        flush_all(&r.w);
        out.push(r.w.frame());
        if done && r.w.quiescent() {
            r.w.faults(false);
            return (out, r.c);
        }
    }
    panic!("the split did not end");
}

/// #786, what a source past its commit does with a target put back behind
/// it, in [`flushed_frames`]. The target is put back alone to
/// every earlier frame, with no hold and the policy off, and every alarm
/// runs.
///
/// - The source `committed`: it still holds the rows. `check` reads the map
///   clean, the target's `open` is refused as not sealed (or the target is
///   in no change), and the source copies the range again. Every key then
///   reads what the source held at the restore.
/// - The source `cleaning` or `finishing`, the target put back to its copy
///   sealed in the source's round: complete. `check` reads the map clean,
///   and the source opens it again when `done` answers `not open`. Every
///   key then reads what the target's copy held.
/// - The source `cleaning` or `finishing`, any other target: `check` reports
///   `lost`, which blocks, and the source keeps the keeper's grant. A
///   source `cleaning` deletes no more of its rows, every alarm run.
#[test]
fn a_target_put_back_behind_a_committed_source_recovers_or_is_lost() {
    let seed = 61;
    let (f, c) = flushed_frames(seed);
    let (source, target) = (shard(0), shard(1));
    let rows: Vec<(Option<change::ChangeRow>, Option<change::ChangeRow>)> = f
        .iter()
        .map(|fr| {
            let w = restored(seed, fr, &[]);
            (w.change_row(&source), w.change_row(&target))
        })
        .collect();
    let step_at = |i: usize| rows[i].0.as_ref().map(|r| r.step);
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for base in 0..f.len() {
        let Some(step) = step_at(base)
            .filter(|s| matches!(s, Step::Committed | Step::Cleaning | Step::Finishing))
        else {
            continue;
        };
        // One base of each step: its first frame.
        if base > 0 && step_at(base - 1) == Some(step) {
            continue;
        }
        let round = rows[base].0.as_ref().unwrap().round;
        for t in 0..base {
            let case = format!("{step:?} at {base}, target put back to frame {t}");
            let w = restored(seed, &f[base], &[(&target, &f[t])]);
            let tgt = w.change_row(&target);
            let opened = node::ranges_in(&mut w.ctx(&target, true))
                .unwrap()
                .0
                .iter()
                .any(|r| r.state == State::Serving && r.lo == HALF);
            if opened {
                // Put back after it opened: nothing is behind.
                continue;
            }
            let sealed = tgt.as_ref().is_some_and(|r| {
                r.side == change::Side::Target && r.step == Step::Incoming && r.sealed == round
            });
            let report = w.report(Some(SHARDS - 1));
            let lost: Vec<String> = report
                .lines
                .iter()
                .map(ToString::to_string)
                .filter(|l| l.starts_with("lost "))
                .collect();
            if step != Step::Committed && !sealed {
                assert_eq!(lost, [format!("lost 0 1 {HALF:x}-max")], "{case}");
                assert!(!report.clean(), "{case}");
                // The source deletes no row of the range while its target
                // has not opened it: what is left is never lost too.
                let rows_of = |w: &World| {
                    w.ctx(&source, true)
                        .query(
                            "SELECT count(*) FROM wasmkeep_shard_kv WHERE point >= ?1",
                            &[node::pt(HALF)],
                        )
                        .unwrap()[0][0]
                        .clone()
                };
                let before = rows_of(&w);
                for _ in 0..200 {
                    let Some((at, name)) = w.next_alarm() else {
                        break;
                    };
                    w.now.set(w.now.get().max(at));
                    w.fire(&name);
                }
                assert_eq!(rows_of(&w), before, "{case}: the source deleted rows");
                let again = w.report(Some(SHARDS - 1));
                assert!(
                    again
                        .lines
                        .iter()
                        .any(|l| l.to_string().starts_with("lost ")),
                    "{case}: {:?}",
                    again.lines
                );
                *seen.entry(format!("{step:?} lost")).or_default() += 1;
                continue;
            }
            assert!(report.clean(), "{case}: {:?}", report.lines);
            // What each key should read: the source's rows (it still holds
            // them), or the target's sealed copy (the source cleaned its).
            let expected: BTreeMap<Vec<u8>, Option<Vec<u8>>> = c
                .keys
                .iter()
                .map(|key| {
                    let on = if directory::point(key) >= HALF && step != Step::Committed {
                        &target
                    } else {
                        &source
                    };
                    let v = w
                        .ctx(on, true)
                        .query(
                            "SELECT value FROM wasmkeep_shard_kv WHERE key = ?1",
                            &[Value::Blob(key.clone())],
                        )
                        .unwrap();
                    (key.clone(), v.first().and_then(|r| node::blob(r.first())))
                })
                .collect();
            let mut n = 0;
            while !w.quiescent() && n < 5_000 {
                let Some((at, name)) = w.next_alarm() else {
                    break;
                };
                w.now.set(w.now.get().max(at));
                w.fire(&name);
                one_server(&w, &c, &case);
                n += 1;
            }
            assert!(w.quiescent(), "{case}: not quiescent");
            settled_after_restore(&w, &c, &case);
            let wrong = served_values(&w, &expected);
            assert!(wrong.is_empty(), "{case}: {wrong:?}");
            let how = if step == Step::Committed {
                "copied again"
            } else {
                "opened again"
            };
            *seen.entry(format!("{step:?} {how}")).or_default() += 1;
        }
    }
    eprintln!("{seen:?}");
    // A source finishing ends in the event that reaches that step, so the
    // frames hold `cleaning` past the commit.
    for k in [
        "Committed copied again",
        "Cleaning lost",
        "Cleaning opened again",
    ] {
        assert!(seen.contains_key(k), "no case {k}: {seen:?}");
    }
}

/// Frames of an automatic split whose first `lost` attempts of a walk page
/// (`walk: true`, a page past the first) or of a page of `delta` (`walk:
/// false`) are lost before they reach the target, with clients writing
/// between events: a retry of a page carries what the clients wrote since
/// the lost attempt.
fn lost_page_frames(seed: u64, walk: bool, lost: u32) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.set_auto(Policy {
        split_above: 200,
        merge_below: 0,
        max_shards: 2,
        ..small_policy()
    });
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, body| {
            let hit = op == "page"
                && Page::decode(body).is_ok_and(|p| {
                    if walk {
                        p.seq > 1 && p.after != change::WALKED
                    } else {
                        p.after == change::WALKED
                    }
                });
            if hit && n < lost {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let mut out = vec![r.w.frame()];
    let mut started = false;
    for _ in 0..5_000 {
        let done = r.go(1, 3);
        out.push(r.w.frame());
        started |= r.w.any_change_row();
        if started && done && r.w.quiescent() && r.w.map().entries.len() == 2 {
            r.w.faults(false);
            return (out, r.c);
        }
    }
    panic!("the split did not end: {:?}", r.w.auto());
}

/// #686, item 1, inside one page (the review of #801): a page lost before it
/// reaches the target, a client write in its range, and the retry of the
/// page, with the same `seq` and what the write left, applied. A source put
/// back between the two attempts has the row as it was, and a mark of that
/// `seq`: the target's `have` equals it, but its page is the other attempt.
/// The bases are the frames where the target holds pages; the source is
/// put back to every earlier frame of the change, for a walk page and for a
/// page of `delta`, over several seeds.
#[test]
fn a_source_put_back_between_two_attempts_of_a_page_leaves_the_copy_to_a_repair() {
    let (source, target) = (shard(0), shard(1));
    let mut total = 0;
    let mut failures = Vec::new();
    for walk in [true, false] {
        let seeds = if walk { 40..43 } else { 49..52 };
        for seed in seeds {
            let (f, c) = lost_page_frames(seed, walk, 4);
            let rows: Vec<(Option<change::ChangeRow>, Option<change::ChangeRow>)> = f
                .iter()
                .map(|fr| {
                    let w = restored(seed, fr, &[]);
                    (w.change_row(&source), w.change_row(&target))
                })
                .collect();
            let granted = |i: usize| {
                rows[i].0.as_ref().is_some_and(|r| {
                    r.op.is_some()
                        && matches!(
                            r.step,
                            Step::Copying | Step::Closed | Step::Sealed | Step::Committed
                        )
                })
            };
            let bases: BTreeSet<usize> = (0..f.len())
                .filter(|i| {
                    granted(*i)
                        && rows[*i]
                            .1
                            .as_ref()
                            .is_some_and(|t| t.step == Step::Incoming && t.have.unwrap_or(0) > 1)
                })
                .collect();
            // Three bases, spread over the copy.
            let all: Vec<usize> = bases.into_iter().collect();
            let bases: BTreeSet<usize> = [0, all.len() / 2, all.len().saturating_sub(1)]
                .into_iter()
                .filter_map(|i| all.get(i).copied())
                .collect();
            let olders: Vec<usize> = (0..f.len()).filter(|i| granted(*i)).collect();
            let (cases, failed) = source_put_back(seed, &f, &c, &bases, &olders);
            eprintln!(
                "seed {seed} walk {walk}: {cases} cases, {} failed",
                failed.len()
            );
            total += cases;
            let what = if walk { "walk" } else { "delta" };
            failures.extend(
                failed
                    .into_iter()
                    .map(|e| format!("{what}, seed {seed}, {e}")),
            );
        }
    }
    assert!(total > 50, "{total} cases");
    assert!(
        failures.is_empty(),
        "{} of {total} cases read a page the restore took back:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The frames of an automatic split whose source loses its first
/// `progress` calls: it stays granted, with no page sent, for several
/// alarms.
fn lost_progress_frames(seed: u64, lost: u32) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.set_auto(Policy {
        split_above: 200,
        merge_below: 0,
        max_shards: 2,
        ..small_policy()
    });
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, _| {
            if op == "progress" && n < lost {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let mut out = vec![r.w.frame()];
    let mut started = false;
    for _ in 0..5_000 {
        let done = r.go(1, 3);
        out.push(r.w.frame());
        started |= r.w.any_change_row();
        if started && done && r.w.quiescent() && r.w.map().entries.len() == 2 {
            r.w.faults(false);
            return (out, r.c);
        }
    }
    panic!("the split did not end: {:?}", r.w.auto());
}

/// #686, item 1, before the first page (the second review of #801): a
/// source put back to a frame where it has sent no page of the copy, asked
/// (`start` flushes the row) or granted with its first `progress` calls
/// lost, while the target holds pages of the same round. With no page
/// sent, the source must not take the target's `have` and cursor as its
/// own.
#[test]
fn a_source_put_back_before_its_first_page_leaves_the_copy_to_a_repair() {
    let (source, target) = (shard(0), shard(1));
    let nothing_sent = [&b"wk-sent:"[..], &0u64.to_be_bytes()].concat();
    let (mut total, mut asked) = (0, 0);
    let mut failures = Vec::new();
    // Each seed pairs about 130 pre-page frames with three target copies.
    // Seed 42 has a short copy. Opt in to all six schedules and every frame.
    let full = std::env::var_os("WASMKEEP_SHARD_SEEDS").is_some();
    let seeds = if full { 40..46 } else { 42..43 };
    for seed in seeds {
        let (f, c) = lost_progress_frames(seed, 3);
        let rows: Vec<(Option<change::ChangeRow>, Option<change::ChangeRow>)> = f
            .iter()
            .map(|fr| {
                let w = restored(seed, fr, &[]);
                (w.change_row(&source), w.change_row(&target))
            })
            .collect();
        let granted = |r: &change::ChangeRow| {
            r.op.is_some()
                && matches!(
                    r.step,
                    Step::Copying | Step::Closed | Step::Sealed | Step::Committed
                )
        };
        let all: Vec<usize> = (0..f.len())
            .filter(|i| {
                rows[*i].0.as_ref().is_some_and(granted)
                    && rows[*i]
                        .1
                        .as_ref()
                        .is_some_and(|t| t.step == Step::Incoming && t.have.unwrap_or(0) > 0)
            })
            .collect();
        let bases: BTreeSet<usize> = [0, all.len() / 2, all.len().saturating_sub(1)]
            .into_iter()
            .filter_map(|i| all.get(i).copied())
            .collect();
        // Every frame of the source before its first page.
        let mut olders: Vec<usize> = (0..f.len())
            .filter(|i| {
                rows[*i].0.as_ref().is_some_and(|r| {
                    r.side == change::Side::Source
                        && (r.step == Step::Asked || granted(r))
                        && (r.last_id.is_empty() || r.last_id == nothing_sent)
                })
            })
            .collect();
        let is_asked = |i: usize| rows[i].0.as_ref().is_some_and(|r| r.step == Step::Asked);
        if !full {
            // Exercise both sides of the grant, including the last lost progress.
            let asked_frame = olders.iter().copied().find(|&i| is_asked(i)).unwrap();
            let mut grants = olders.iter().copied().filter(|&i| !is_asked(i));
            olders = vec![
                asked_frame,
                grants.next().unwrap(),
                grants.next_back().unwrap(),
            ];
        }
        asked += olders.iter().filter(|&&i| is_asked(i)).count();
        let (cases, failed) = source_put_back(seed, &f, &c, &bases, &olders);
        eprintln!(
            "seed {seed}: {} frames before the first page, {cases} cases, {} failed",
            olders.len(),
            failed.len()
        );
        total += cases;
        failures.extend(failed.into_iter().map(|e| format!("seed {seed}, {e}")));
    }
    assert!(asked > 0, "no asked frame");
    if full {
        assert!(total > 100, "{total} cases");
    } else {
        assert_eq!(total, 9, "three source frames at each of three bases");
    }
    assert!(
        failures.is_empty(),
        "{} of {total} cases kept a copy the source never sent:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
