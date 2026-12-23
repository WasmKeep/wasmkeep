//! Several actors of one map put back under one hold, each to a moment when
//! no change ran: one after another, with a repair until clean between them
//! (what the guide says), or all before one repair (what it warns of, #943).
//! Every durable commit of a history is a live state here, so every step of
//! a change is one, also those that one alarm goes through.
use super::super::repairs::repair_once;
use super::*;

const ACTORS: [&str; 5] = ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER, "directory"];

/// Quiet writes, a split, quiet writes, then a second change of the range
/// it gave, or none, and quiet writes: each commit a frame.
struct Film {
    frames: Vec<Frame>,
    /// Those with no change on any shard nor at the keeper.
    quiet: Vec<usize>,
    keys: Vec<Vec<u8>>,
    ledger: Ledger,
}
#[derive(Clone, Copy, Debug)]
enum Second {
    None,
    Back,
    Third,
}
fn film(seed: u64, second: Second) -> Film {
    let mut r = Run::new(seed, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    faults_off_but(&r.w, Box::new(|_, _, _, _| Fate::Deliver));
    FILM.with_borrow_mut(|f| *f = Some(Vec::new()));
    let (mut rng, mut n) = (Rng::new(seed), 0);
    let mut write = |r: &mut Run, often: f64| {
        for _ in 0..2 {
            if rng.chance(often) {
                n += 1;
                let k = keys[rng.below(keys.len() as u64) as usize].clone();
                put_known(r, &k, format!("w{n}").as_bytes());
            }
        }
        for a in 0..3 {
            r.w.ctx(&shard(a), true).flush().unwrap();
        }
        r.w.ctx(KEEPER, true).flush().unwrap();
        FILM.with_borrow_mut(|f| f.as_mut().unwrap().push(r.w.frame()));
    };
    let keep = directory::Keep::Left;
    let at = HALF + HALF / 4;
    let next = match second {
        Second::None => None,
        Second::Back => Some((HALF, Kind::Merge { keep })),
        Second::Third => Some((HALF, Kind::Split { at })),
    };
    for change in [Some((0, Kind::Split { at: HALF })), next, None] {
        for _ in 0..2 {
            r.w.now.set(r.w.now.get() + 60_000);
            write(&mut r, 1.0);
        }
        let Some((lo, kind)) = change else { continue };
        let source = r.start(lo, kind).unwrap();
        for _ in 0..5_000 {
            write(&mut r, 0.4);
            if r.w.change_row(&source).is_none() || r.go(1, 0) && r.w.quiescent() {
                break;
            }
        }
        assert!(r.go(5_000, 0));
    }
    let mut frames = FILM.with_borrow_mut(|f| f.take().unwrap());
    let mut seen = std::collections::HashSet::new();
    frames.retain(|f| seen.insert(format!("{:?}{:?}", f.buckets, f.dir)));
    let quiet = |f: &Frame| {
        let w = live(f);
        !w.keeper_busy() && (0..SHARDS).all(|n| w.change_row(&shard(n)).is_none())
    };
    let quiet = (0..frames.len()).filter(|i| quiet(&frames[*i])).collect();
    Film {
        quiet,
        keys,
        ledger: Ledger::new(&frames),
        frames,
    }
}
/// Three stories for each 500 seeds from a multiple of 500 on, so that a
/// seed has the same one whatever range it is run in.
fn films_of(block: u64) -> [Film; 3] {
    [Second::None, Second::Back, Second::Third].map(|kind| film(700 + block, kind))
}
fn live(f: &Frame) -> World {
    restored_with(small(), 7, f, &[])
}
fn now_of(w: &World) -> Frame {
    for n in 0..SHARDS {
        w.ctx(&shard(n), true).flush().unwrap();
    }
    w.ctx(KEEPER, true).flush().unwrap();
    w.frame()
}
fn settle(w: &World) {
    for _ in 0..600 {
        if w.quiescent() {
            return;
        }
        let Some((at, name)) = w.next_alarm() else {
            return;
        };
        w.now.set(w.now.get().max(at) + 7);
        w.fire(&name);
    }
}

/// How a history ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Ended {
    /// Clean, the hold lifted, every key served by the shard the map names.
    Clean,
    /// Clean, and a key has no server once the hold is lifted.
    NotServed,
    /// Clean, and no more once the hold is lifted.
    NotCleanAfter,
    /// Not clean: the map stays held, and the operator has the lines.
    Held,
    /// A repair, or the lift, took the last copy of a value.
    Lost,
}
impl Film {
    /// `back`, each to its frame, then one repair.
    fn repaired(&self, at: &Frame, back: &[(&str, usize)]) -> (World, Result<Report, Error>, bool) {
        let back: Vec<_> = back.iter().map(|(n, t)| (*n, &self.frames[*t])).collect();
        let w = restored_with(small(), 7, at, &back);
        let before = Ledger::facts(&w);
        let r = repair_once(&w);
        let lost = !self.ledger.gone(&before, &w).is_empty();
        (w, r, lost)
    }
    /// The hold lifted: what becomes of it.
    fn lift(&self, w: &World) -> Ended {
        let before = Ledger::facts(w);
        w.set_hold(None);
        settle(w);
        let map = w.map();
        let served = |k: &Vec<u8>| {
            let p = directory::point(k);
            serves_point(w, &map.lookup(p).unwrap().target, p)
        };
        if !self.ledger.gone(&before, w).is_empty() {
            Ended::Lost
        } else if !self.keys.iter().all(served) {
            Ended::NotServed
        } else if w.report(Some(SHARDS - 1)).clean() {
            Ended::Clean
        } else {
            Ended::NotCleanAfter
        }
    }
    fn all_at_once(&self, now: usize, back: &[(&str, usize)]) -> Ended {
        let (w, r, lost) = self.repaired(&self.frames[now], back);
        match r {
            _ if lost => Ended::Lost,
            Ok(r) if r.clean() => self.lift(&w),
            _ => Ended::Held,
        }
    }
    /// Each in turn. While `check` is not clean, the same one goes back to
    /// another quiet moment, the latest first; none clean, the map stays
    /// held. `hasty`: on to the next one all the same, against the guide.
    fn in_turn(&self, now: usize, back: &[(&str, usize)], hasty: bool) -> Ended {
        let mut at: Option<Frame> = None;
        let mut last = None;
        for (name, t) in back {
            let others = self.quiet.iter().rev().filter(|q| **q < now && *q != t);
            let mut clean = false;
            for t in [t].into_iter().chain(others) {
                let from = at.as_ref().unwrap_or(&self.frames[now]);
                let (w, r, lost) = self.repaired(from, &[(name, *t)]);
                if lost {
                    return Ended::Lost;
                }
                clean = r.is_ok_and(|r| r.clean());
                at = Some(now_of(&w));
                last = Some(w);
                if clean || hasty {
                    break;
                }
            }
            if !clean && !hasty {
                return Ended::Held;
            }
        }
        let w = last.unwrap();
        if w.report(Some(SHARDS - 1)).clean() {
            self.lift(&w)
        } else {
            Ended::Held
        }
    }
}

/// #943: a shard past its commit keeps the newest rows until its target has
/// opened their copy. The target is put back to before it, and so is a third
/// shard, which serves the range again with old rows: `check` cannot say
/// `lost`. The keeper is put back too, so that a repair takes the change
/// over. Before 0.18 the repair then deleted the newest rows, moved the old
/// ones to the target, and `check` was clean.
///
/// Now the target gets them, unless the source had begun to clean: it then
/// keeps them aside, and the advice names it. One actor at a time, in any
/// order, and even on to the next while `check` is not clean, nothing is
/// lost.
#[test]
fn a_repair_deletes_no_copy_that_its_target_does_not_hold() {
    let names = Names::new("kv", "m");
    let from = HALF + HALF / 4;
    let (mut ends, mut met) = (BTreeMap::<_, u64>::new(), [0, 0]);
    for seed in 0..histories(1).div_ceil(100) {
        let film = film(700 + seed, Second::Third);
        let past = |i: &usize| {
            let w = live(&film.frames[*i]);
            state_of(&w, "kv/m.1", from) == Some(State::Closed)
                && w.map().entries.iter().any(|e| e.target == "kv/m.2")
        };
        let lives: Vec<_> = (0..film.frames.len()).filter(past).collect();
        let mut rng = Rng::new(seed);
        // Unless more are asked for, one of each: committed, and cleaning.
        let step = |i: &usize| live(&film.frames[*i]).change_row("kv/m.1").unwrap().step;
        let mut steps = Vec::new();
        for now in lives {
            let step = step(&now);
            if histories(1) == 1 && steps.contains(&step) {
                continue;
            }
            steps.push(step);
            let newest: Held = live(&film.frames[now])
                .held_by("kv/m.1")
                .into_iter()
                .filter(|(k, _)| directory::point(k) >= from)
                .collect();
            for _ in 0..histories(2).min(12) {
                let quiet: Vec<_> = film.quiet.iter().filter(|t| **t < now).collect();
                let any = |rng: &mut Rng, n: usize| *quiet[rng.below(n as u64) as usize];
                let back = [
                    ("kv/m.0", any(&mut rng, 2)),
                    ("kv/m.2", any(&mut rng, quiet.len())),
                    (KEEPER, any(&mut rng, 2)),
                ];
                let context = format!("seed {seed} live {now} {back:?}");
                let (w, r, lost) = film.repaired(&film.frames[now], &back);
                assert!(!lost, "{context}: {:?}", r.map(|r| r.lines));
                let has = |n: &str| {
                    let held = w.held_by(n);
                    newest
                        .iter()
                        .all(|(k, v)| held.get(k).is_some_and(|h| h.1 == v.1))
                };
                if state_of(&w, "kv/m.2", from) == Some(State::Serving) && has("kv/m.2") {
                    met[0] += 1;
                } else if has("kv/m.1") {
                    met[1] += 1;
                    let r = w.report(Some(SHARDS - 1));
                    let advice = crate::shard::advice::advice(&names, &r).join("\n");
                    let told = advice.contains("Next") && advice.contains("kv/m.1");
                    assert!(told, "{context}: {:?} {advice}", r.lines);
                }
                for order in [
                    [0, 1, 2],
                    [0, 2, 1],
                    [1, 0, 2],
                    [1, 2, 0],
                    [2, 0, 1],
                    [2, 1, 0],
                ] {
                    for hasty in [false, true] {
                        let end = film.in_turn(now, &order.map(|i| back[i]), hasty);
                        let context = format!("{context} {order:?} hasty {hasty}");
                        assert!(
                            matches!(end, Ended::Clean | Ended::Held),
                            "{context}: {end:?}"
                        );
                        *ends.entry((hasty, end)).or_default() += 1;
                    }
                }
            }
        }
    }
    let [given, aside] = met;
    assert!(given > 0 && aside > 0, "{met:?}");
    eprintln!("the newest rows: {given} times served, {aside} aside; in turn (hasty): {ends:?}");
}

/// The keeper has committed a change in the map, and its source has not
/// heard: the directory alone is put back to before it. Nothing in the
/// report is wrong, and the change goes on once the hold is lifted. It is
/// then made in the map again, so that the target it opens is the one named.
#[test]
fn a_change_committed_in_a_map_put_back_since_is_made_there_again() {
    let film = film(700, Second::None);
    let mut met = 0;
    for now in 0..film.frames.len() {
        let w = live(&film.frames[now]);
        let at = w.change_row("kv/m.0").map(|c| c.step);
        let grant = w.report(Some(SHARDS - 1)).keeper.and_then(|k| k.current);
        if at != Some(Step::Sealed) || grant.is_none_or(|g| g.state != "committed") {
            continue;
        }
        met += 1;
        let end = film.all_at_once(now, &[("directory", film.quiet[0])]);
        assert_eq!(end, Ended::Clean, "live {now}");
    }
    assert!(met > 0);
}

/// The map and a third shard are put back to when that shard had the range,
/// with no hold, while a change of it is about to commit. The commit fails,
/// and the source does not serve again beside the shard the map names.
#[test]
fn a_source_whose_commit_fails_asks_the_map_before_it_serves_again() {
    let film = film(700, Second::Third);
    let (from, quiet) = (HALF + HALF / 4, film.quiet[0]);
    let mut met = 0;
    for now in 0..film.frames.len() {
        let w = live(&film.frames[now]);
        let at = w.change_row("kv/m.1").map(|c| c.step);
        let grant = w.report(Some(SHARDS - 1)).keeper.and_then(|k| k.current);
        if at != Some(Step::Sealed) || grant.is_none_or(|g| g.state != "granted") {
            continue;
        }
        met += 1;
        let old = &film.frames[quiet];
        let back: [(&str, &Frame); 2] = [("directory", old), ("kv/m.0", old)];
        let w = restored_with(small(), 7, &film.frames[now], &back);
        let own = w.held_by("kv/m.1");
        settle(&w);
        assert!(w.change_row("kv/m.1").is_none(), "live {now}: over");
        assert_eq!(state_of(&w, "kv/m.0", 0), Some(State::Serving));
        assert_eq!(
            state_of(&w, "kv/m.1", from),
            Some(State::Aside),
            "live {now}"
        );
        assert_eq!(w.held_by("kv/m.1"), own, "live {now}");
    }
    assert!(met > 0);
}

/// Each of two shards is put back into a change towards the other: one into
/// its cleaning of the split, which the keeper grants, the other into its
/// copy of the merge back, which a repair cancels. That one does not wait
/// for the other's end, which the hold keeps from coming.
#[test]
fn a_repair_cancels_a_change_towards_a_shard_that_waits_for_the_hold() {
    let film = film(700, Second::Back);
    let of = |name: &str, step: Step| {
        let is = |f: &&Frame| {
            let row = live(f).change_row(name);
            row.is_some_and(|c| c.side == Side::Source && c.step == step)
        };
        film.frames.iter().find(is).unwrap()
    };
    let cleaning = of("kv/m.0", Step::Cleaning);
    let copying = of("kv/m.1", Step::Copying);
    let last = film.frames.last().unwrap();
    let back = [
        ("kv/m.0", cleaning),
        (KEEPER, cleaning),
        ("directory", cleaning),
        ("kv/m.1", copying),
    ];
    let w = restored_with(small(), 7, last, &back);
    let before = Ledger::facts(&w);
    let r = repair_once(&w);
    assert!(r.is_ok(), "{r:?}");
    assert!(w.change_row("kv/m.1").is_none(), "cancelled");
    w.set_hold(None);
    settle(&w);
    assert!(w.change_row("kv/m.0").is_none(), "and the other ends");
    assert!(film.ledger.gone(&before, &w).is_empty());
}

/// Both shards put back to the same moment of a copy, which then ends once
/// more: the same change, range and round, but not the same copy. A source
/// put back to its cleaning after the first deletes nothing against the
/// second, though the target has the range open. No incarnation tells the
/// two apart here, as after a backup restored whole: only the pages' ids do.
#[test]
fn a_source_cleans_only_against_the_copy_it_sent() {
    let mut r = Run::new(62, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"v");
    }
    r.w.no_header.set(true);
    let (source, target) = (split_half(&mut r), shard(1));
    r.w.faults(false);
    let to = |step: Step| {
        until(&r.w, &source, step.as_str(), &|| {
            r.w.change_row(&source).is_some_and(|c| c.step == step)
        });
        for name in [&source, &target] {
            r.w.ctx(name, true).flush().unwrap();
        }
        (r.w.bucket_of(&source), r.w.bucket_of(&target))
    };
    let copying = to(Step::Copying);
    let first = to(Step::Cleaning);
    r.w.put_back(&target, &copying.1);
    r.w.put_back(&source, &copying.0);
    to(Step::Cleaning);
    let row = r.w.change_row(&source).unwrap();
    let w = &r.w;
    w.put_back(&source, &first.0);
    let own = w.held_by(&source);
    let again = w.change_row(&source).unwrap();
    assert_eq!((again.op, again.round), (row.op, row.round));
    assert_ne!(again.last_id, row.last_id, "another copy");
    runs(w, &source);
    assert_eq!(w.held_by(&source), own, "nothing deleted");
    assert_eq!(state_of(w, &source, HALF), Some(State::Aside));
    assert_eq!(state_of(w, &target, HALF), Some(State::Serving));
}

/// A range goes to a shard, takes new values there, and comes back. In that
/// second change three restores, with no hold, make every answer about it
/// true and wrong at once: the target serves the range (from before it ever
/// gave it away) and has ended the change (by the source's own cancel). The
/// source deletes nothing on that. The rows it alone has are aside, the
/// advice leads from there to a map that answers with them, and a policy
/// then goes on.
#[test]
fn three_restores_over_a_range_that_came_back_cost_no_row() {
    let mut r = Run::new(62, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    let (source, target) = (shard(1), shard(0));
    let flushed = |w: &World| {
        w.ctx(&source, true).flush().unwrap();
        w.ctx(&target, true).flush().unwrap();
    };
    flushed(&r.w);
    let before_all = r.w.bucket_of(&target);
    split_half(&mut r);
    assert!(r.go(5_000, 0));
    let mut ledger = Ledger::default();
    for k in &keys {
        put_known(&mut r, k, b"new");
        ledger.wrote(k, None, Some(b"new"));
    }
    let keep = directory::Keep::Left;
    r.start(HALF, Kind::Merge { keep }).unwrap();
    r.w.faults(false);
    let step = |step: Step| {
        until(&r.w, &source, step.as_str(), &|| {
            r.w.change_row(&source).is_some_and(|c| c.step == step)
        });
        flushed(&r.w);
        r.w.bucket_of(&source)
    };
    let copying = step(Step::Copying);
    let cleaning = step(Step::Cleaning);
    let w = &r.w;
    let own = w.held_by(&source);
    assert!(own.values().all(|v| v.1 == b"new") && !own.is_empty());
    w.put_back(&target, &before_all);
    runs(w, &source);
    assert_eq!(w.held_by(&source), own, "the target serves older rows");
    w.put_back(&source, &copying);
    runs(w, &source);
    w.put_back(&source, &cleaning);
    runs(w, &source);
    assert_eq!(w.held_by(&source), own, "ended, and served: no proof");
    let report = w.report(Some(SHARDS - 1));
    let aside = |l: &Line| matches!(l, Line::Aside { shard: 1, .. });
    assert!(report.lines.iter().any(aside), "{:?}", report.lines);

    let past = BTreeMap::new();
    let mut operator = Operator {
        w,
        held: false,
        past: &past,
        exports: BTreeMap::new(),
    };
    let mut trace = Vec::new();
    let end = operator.follow(&mut trace);
    assert!(end.starts_with("clean"), "{end}: {trace:#?}");
    operator.write_again(&ledger);
    // But for the rows it had cleaned, on the target's word, before the
    // restore took the target's away: they are in the target's history.
    let taken = (keys.len() - own.len()) as u64;
    let want = Answers {
        taken,
        ..Answers::default()
    };
    assert_eq!(ledger.answers(w, &keys), want, "{trace:#?}");
    let report = w.report(Some(SHARDS - 1));
    assert!(report.clean() && !report.lines.iter().any(aside));

    // Before, that line would have stopped it.
    let policy = crate::shard::auto::Policy {
        interval_ms: 40,
        split_above: 100,
        merge_below: 10,
        merge_after: 2,
        gap_ms: 40,
        max_shards: 3,
        min_shards: 1,
        reopen_limit: 3,
        max_numbers: SHARDS,
    };
    crate::shard::auto::set_policy(&mut w.ctx(KEEPER, true), policy).unwrap();
    let entries = w.map().entries.len();
    w.actors[KEEPER].borrow_mut().alarm = Some(w.now.get());
    assert!(r.go(3_000, 0) || r.w.map().entries.len() > entries);
    assert!(r.w.map().entries.len() > entries, "the policy splits");
}

/// Any one to three actors, a change running now or not: no value is lost,
/// and once the hold is lifted over a clean map every key is served.
#[test]
fn several_actors_put_back_under_one_hold_lose_nothing() {
    let mut films = (u64::MAX, None);
    let mut ends = BTreeMap::<_, u64>::new();
    for seed in seeds(120) {
        let _named = Seed(seed);
        if films.0 != seed / 500 {
            films = (seed / 500, Some(films_of(seed / 500)));
        }
        let film = &films.1.as_ref().unwrap()[(seed % 3) as usize];
        let mut rng = Rng::new(seed ^ 0x7365_7665);
        for _ in 0..4 {
            rng.next();
        }
        let now = 1 + rng.below(film.frames.len() as u64 - 1) as usize;
        let quiet: Vec<_> = film.quiet.iter().filter(|t| **t < now).collect();
        let mut names = ACTORS.to_vec();
        let back: Vec<_> = (0..1 + rng.below(3))
            .map(|_| {
                let name = names.remove(rng.below(names.len() as u64) as usize);
                (name, *quiet[rng.below(quiet.len() as u64) as usize])
            })
            .collect();
        let runs = [
            ("one at a time", film.in_turn(now, &back, false)),
            ("on though not clean", film.in_turn(now, &back, true)),
            ("all, then a repair", film.all_at_once(now, &back)),
        ];
        for (how, end) in runs {
            let context = format!("seed {seed} live {now} {back:?} {how}");
            assert!(
                matches!(end, Ended::Clean | Ended::Held),
                "{context}: {end:?}"
            );
            *ends.entry((how, end)).or_default() += 1;
        }
    }
    eprintln!("several put back: {ends:?}");
}
