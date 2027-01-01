//! Who may serve (ADR 0049, "who may serve"). The rule itself is asserted at
//! each commit of every test ([`World::starts`]); here are the schedules that
//! broke it, and every combination of steps that restores can make.
use super::*;
use std::rc::Rc;

const PART: u64 = HALF + HALF / 4;

/// Runs every alarm that is due, up to `n`. The rule is asserted inside.
fn runs_all(w: &World, n: usize) {
    for _ in 0..n {
        let Some((at, name)) = w.next_alarm() else {
            return;
        };
        w.now.set(w.now.get().max(at) + 7);
        w.fire(&name);
        w.never_two(&name);
    }
}
/// The frames of `film` in which `name` is at `step` of change `op`.
fn at<'f>(film: &'f Film, name: &str, op: u64, step: Step) -> Vec<&'f Frame> {
    let is = |f: &&Frame| {
        let row = live(f).change_row(name);
        row.is_some_and(|c| c.op == Some(op) && c.step == step)
    };
    film.frames.iter().filter(is).collect()
}
/// The last sealed copy of change `op` at `name`, not open.
fn sealed_copy<'f>(film: &'f Film, name: &str, op: u64) -> &'f Frame {
    let all = at(film, name, op, Step::Incoming);
    let sealed = |f: &&&Frame| live(f).change_row(name).unwrap().sealed > 0;
    all.iter().rfind(sealed).unwrap()
}

/// The keeper commits a change, and its call to the directory is slow: the keeper
/// gives up waiting, and the call is still on its way. The source is put back, to each
/// moment before; the keeper hears of it, and the change ends. Then the call lands,
/// after each number of steps. It changes nothing any more: what the source serves
/// again, and takes writes for, stays its own.
///
/// At this size it catches: a keeper ends the grant with the call on its way.
#[test]
fn a_slow_commit_lands_after_its_source_was_put_back() {
    let ((parts, part), mut n) = (part_of(7), 0);
    let (mut met, mut served, mut made) = (0, 0, 0);
    for (second, op) in [(Second::None, 1), (Second::Back, 2), (Second::Third, 2)] {
        let film = film(700, second);
        // The source at its last moment before the commit.
        let still = |n: u64, f: &Frame| {
            let w = live(f);
            w.change_row(&shard(n)).is_some_and(|c| {
                let named = w.map().lookup(c.lo).unwrap().target == shard(n);
                c.op == Some(op) && c.side == Side::Source && named
            })
        };
        let last = |n: u64| film.frames.iter().rposition(|f| still(n, f));
        let (source, now) = (0..3).find_map(|n| Some((shard(n), last(n)?))).unwrap();
        let from = &film.frames[now];
        let lo = live(from).change_row(&source).unwrap().lo;
        let mut moments = std::collections::HashSet::new();
        for back in film.frames[..=now].iter().rev() {
            if !moments.insert(format!("{:?}", back.buckets[&source])) {
                continue;
            }
            for steps in 0..14 {
                n += 1;
                if n % parts != part {
                    continue;
                }
                let w = restored_with(small(), 7, from, &[]);
                faults_off_but(&w, Box::new(|_, _, _, _| Fate::Deliver));
                let slow = |yes: bool| {
                    let late = f64::from(u8::from(yes));
                    w.f.borrow_mut().p = Probs {
                        late,
                        ..Probs::default()
                    };
                };
                slow(true);
                for _ in 0..40 {
                    if !w.dir_late.borrow().is_empty() {
                        break;
                    }
                    w.now.set(w.now.get() + 1_000);
                    w.fire(&source);
                }
                slow(false);
                let late = w.dir_late.borrow_mut().split_off(0);
                assert!(!late.is_empty(), "no commit on its way");
                w.put_back(&source, &back.buckets[&source].clone());
                runs_all(&w, steps);
                let again = serves_point(&w, &source, lo);
                let context = format!("{second:?}, back to {}, after {steps}", back.now);
                for c in &late {
                    w.late_dir(c);
                }
                w.never_two(&context);
                let named = w.map().lookup(lo).unwrap().target.clone();
                if again {
                    assert_eq!(named, source, "{context}: given away while it served");
                }
                made += u32::from(named != source);
                served += u32::from(again);
                runs_all(&w, 60);
                w.never_two(&context);
                met += 1;
            }
        }
    }
    eprintln!("{met} slow commits: {served} after the source served again, {made} made");
    assert!(served > 0 && made > 0);
}

/// Both splits are over. The source, its target and the keeper are put back
/// into the first, sealed and committed. The keeper answers the commit as it
/// did then, and that answer says nothing of the part that went to a third
/// shard since: the target asks for itself, and does not open.
#[test]
fn an_answer_given_again_lets_no_shard_serve() {
    let film = film(700, Second::Third);
    let last = film.frames.last().unwrap();
    let copy = sealed_copy(&film, "kv/m.1", 1);
    let mut met = 0;
    for source in at(&film, "kv/m.0", 1, Step::Sealed) {
        let mut keepers = std::collections::HashSet::new();
        for keeper in &film.frames {
            if !keepers.insert(format!("{:?}", keeper.buckets[KEEPER])) {
                continue;
            }
            let back = [("kv/m.0", source), ("kv/m.1", copy), (KEEPER, keeper)];
            let w = restored_with(small(), 7, last, &back);
            let before = Ledger::facts(&w);
            runs_all(&w, 80);
            assert!(!serves_point(&w, "kv/m.1", PART), "beside the third shard");
            assert!(film.ledger.gone(&before, &w).is_empty());
            met += 1;
        }
    }
    assert!(met > 1, "{met}");
}

/// A source fenced and not sealed is put back long after its change ended:
/// its clock says that its budget ran out, or that it gives up. It serves
/// again only what the map gives it, which is nothing.
#[test]
fn a_clock_lets_no_shard_serve() {
    let film = film(700, Second::Third);
    let last = film.frames.last().unwrap();
    let mut met = 0;
    for source in at(&film, "kv/m.0", 1, Step::Closed) {
        for target in [None, at(&film, "kv/m.1", 1, Step::Incoming).pop()] {
            let mut back = vec![("kv/m.0", source)];
            back.extend(target.map(|t| ("kv/m.1", t)));
            let w = restored_with(small(), 7, last, &back);
            let before = Ledger::facts(&w);
            runs_all(&w, 200);
            assert!(!serves_point(&w, "kv/m.0", HALF));
            assert!(film.ledger.gone(&before, &w).is_empty());
            met += 1;
        }
    }
    assert!(met > 0);
}

/// Without the keeper's answer a fenced range stays closed, past its budget
/// and through a cancel; it serves as soon as the keeper answers.
#[test]
fn a_closed_range_waits_for_the_keeper() {
    for cancels in [false, true] {
        let mut r = Run::new(61, small());
        for k in upper_keys(&r) {
            put_known(&mut r, &k, b"v");
        }
        let (source, target) = (split_half(&mut r), shard(1));
        let silent = Rc::new(Cell::new(true));
        let deaf = silent.clone();
        faults_off_but(
            &r.w,
            Box::new(move |_, to, op, body| {
                let last = op == "page" && Page::decode(body).is_ok_and(|p| p.last > 0);
                if last || (deaf.get() && to == KEEPER && op == "named") {
                    return Fate::LostBefore;
                }
                Fate::Deliver
            }),
        );
        let step = || r.w.change_row(&source).map(|c| c.step);
        until(&r.w, &source, "closed", &|| step() == Some(Step::Closed));
        if cancels {
            let mut b = Writer::default();
            let request = r.w.change_row(&source).unwrap().request;
            b.u64(0).bytes(&request);
            let a = r.w.deliver(DRIVER, &source, "cancel", &b.finish()).unwrap();
            assert_eq!(a.0, 200);
        }
        runs(&r.w, &source);
        assert_eq!(state_of(&r.w, &source, HALF), Some(State::Closed));
        silent.set(false);
        until(&r.w, &source, "it serves", &|| {
            serves_point(&r.w, &source, HALF)
        });
        assert!(!serves_point(&r.w, &target, HALF));
    }
}

/// A range that serves but is held is put back so, long after its change:
/// what releases it asks the map again.
#[test]
fn a_held_range_is_released_only_where_the_map_says() {
    let mut r = Run::new(62, small());
    for k in upper_keys(&r) {
        put_known(&mut r, &k, b"v");
    }
    let (source, target) = (split_half(&mut r), shard(1));
    let w = &r.w;
    w.faults(false);
    let step = |s: Step| w.change_row(&source).is_some_and(|c| c.step == s);
    until(w, &source, "copying", &|| step(Step::Copying));
    // As a reopening leaves it, before its release.
    w.ctx(&source, true).flush().unwrap();
    let hold = "UPDATE wasmkeep_shard_ranges SET held = 1 WHERE hi IS NULL";
    w.ctx(&source, true).exec(hold, &[]).unwrap();
    w.ctx(&source, true).flush().unwrap();
    let held = w.bucket_of(&source);
    until(w, &source, "over", &|| w.change_row(&source).is_none());
    assert!(serves_point(w, &target, HALF));
    w.put_back(&source, &held);
    runs(w, &source);
    assert!(!serves_point(w, &source, HALF));
    assert_eq!(state_of(w, &source, HALF), Some(State::Aside));
    assert!(serves_point(w, &target, HALF));
}

/// The map alone is put back, to any quiet moment of its past, and an operator does
/// what is said, to the letter: with the map held or not, from `check`, from the
/// list of `repair` before it is accepted, or once such a repair has taken the
/// ranges out of service. The directory goes forward again: every key is served
/// with its last value, and no row was exported first. Once its history has not
/// that moment any more, the other way ends as well.
#[test]
fn a_map_put_back_alone_goes_forward_again() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum From {
        Check,
        List,
        Repaired,
    }
    let wrong = |a: &Answers| a.wrong + a.back + a.taken + a.unserved;
    let (mut forward, mut other, mut same) = (0, 0, 0);
    for film in films(0..histories(3)) {
        let (n, last) = (film.frames.len() - 1, film.frames.last().unwrap());
        let mut seen = BTreeSet::new();
        for map in film.quiet.iter().map(|q| &film.frames[*q].dir) {
            // Who has what: a map that differs only by its version is as good.
            let entries = |d: &Option<directory::State>| {
                let all = &d.as_ref().unwrap().map.entries;
                let all = all.iter().map(|e| (e.lo, e.hi, e.target.clone()));
                format!("{:x?}", all.collect::<Vec<_>>())
            };
            if !seen.insert(entries(map)) {
                continue;
            }
            for (from, held, gone) in [
                (From::Check, false, false),
                (From::Check, true, false),
                (From::List, true, false),
                (From::Repaired, true, false),
                (From::Check, true, true),
            ] {
                let context = format!("{from:?}, held {held}, gone {gone}: {}", entries(map));
                let w = restored_with(small(), 7, last, &[]);
                let older = entries(map) != entries(&last.dir);
                w.dir_back(map);
                w.set_hold(held.then_some("m"));
                let names = Names::new("kv", "m");
                if from != From::Check {
                    let said = super::repairs::list_of(&w);
                    assert_eq!(said.is_some(), older, "{context}: {said:?}");
                    if let Some(text) = said {
                        for words in [
                            "serve now, and nothing is wrong",
                            "nobody serves them",
                            "--at ",
                        ] {
                            assert!(text.contains(words), "{context}: {text}");
                        }
                    }
                }
                if from == From::Repaired {
                    repair_once(&w).unwrap();
                }
                let text = crate::shard::advice::advice(&names, &w.report(Some(SHARDS - 1)));
                let offers = text.join(" ").contains("actor restore directory/");
                assert_eq!(offers, older, "{context}: {text:?}");
                if !older {
                    same += 1;
                    continue;
                }
                let all = [0, 1, 2].map(|n| {
                    let of = film.frames.iter().map(|f| f.buckets[&shard(n)].clone());
                    (shard(n), of.collect::<Vec<_>>())
                });
                let mut operator = Operator {
                    w: &w,
                    held,
                    past: &BTreeMap::from(all),
                    maps: &[],
                    times: if gone { &[] } else { &film.frames[..=n] },
                    forgot: false,
                    exports: BTreeMap::new(),
                };
                let mut trace = Vec::new();
                let end = operator.follow(&mut trace);
                assert!(end.starts_with("clean"), "{context}: {end} {trace:#?}");
                let exports = operator.exports.len();
                let before = film.ledger.answers(&w, &film.keys);
                if gone {
                    // Its price: rows that an export alone has, written again.
                    assert!(exports > 0, "{context}");
                    operator.write_again(&film.ledger);
                    other += 1;
                } else {
                    assert_eq!(wrong(&before), 0, "{context}: {before:?} {trace:#?}");
                    assert_eq!(entries(&w.dir.borrow()), entries(&last.dir), "{context}");
                    forward += 1;
                }
                let now = film.ledger.answers(&w, &film.keys);
                assert_eq!(wrong(&now), 0, "{context}: {now:?} {trace:#?}");
            }
        }
    }
    eprintln!("{forward} forward, {other} with that history gone, {same} of the same map");
    assert!(forward > 0 && other > 0 && same > 0);
}

/// The map alone is put back, to before both splits, and later to before the
/// second, while every shard serves what it had. A repair that insists on that map
/// moves nothing: until the map is confirmed no shard may serve what it gives
/// another, so those ranges go aside, whole, and the report says so. No shard is
/// then in a move that a later restore could bring back. The advice ends it.
#[test]
fn a_map_put_back_alone_has_nothing_moved() {
    let film = film(700, Second::Third);
    let (n, last) = (film.frames.len() - 1, film.frames.last().unwrap());
    let split = at(&film, "kv/m.1", 2, Step::Copying)[0];
    // The later map gives shard 1 what it has: only shard 2 is on the list.
    for (map, listed) in [(&film.frames[0], 2), (split, 1)] {
        // A shard that was put back itself serves nothing: named again first.
        let w = restored_with(small(), 7, last, &[]);
        walked(&film, n, &w, "as it was");
        w.dir_back(&map.dir);
        let rows = [0, 1, 2].map(|n| w.held_by(&shard(n)));
        FILM.with_borrow_mut(|f| *f = Some(Vec::new()));
        w.set_hold(Some("m"));
        // It names both shards' rows first, and goes on once they are accepted.
        assert_eq!(super::repairs::stops_for(&w), listed);
        let report = w.report(Some(SHARDS - 1));
        let steps = FILM.with_borrow_mut(Option::take).unwrap();
        assert!(!steps.is_empty());
        for f in &steps {
            let l = live(f);
            assert!((0..SHARDS).all(|n| l.change_row(&shard(n)).is_none()));
        }
        let none = |l: &Line| matches!(l, Line::Unserved { .. });
        assert!(report.lines.iter().any(none), "{:?}", report.lines);
        assert_eq!([0, 1, 2].map(|n| w.held_by(&shard(n))), rows);
        assert_eq!(state_of(&w, "kv/m.2", PART), Some(State::Aside));
        // Every row is still there, and what the advice then deletes it has
        // exported first.
        walked(&film, n, &w, "the advice");
    }
}

/// An `open` that names no copy, as a source of 0.17 sends it. A target that was
/// put back is in no change, and refuses it, though its round matches. One that was
/// not, whose source was put back, has a sealed copy of that round: it opens it.
#[test]
fn an_open_that_names_no_copy_opens_none_that_was_put_back() {
    let mut r = Run::new(62, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    let (source, target) = (split_half(&mut r), shard(1));
    let w = &r.w;
    let flushed = || {
        for name in [&source, &target] {
            w.ctx(name, true).flush().unwrap();
        }
        (w.bucket_of(&source), w.bucket_of(&target))
    };
    let asked = flushed();
    let lost = |_: &str, _: &str, op: &str, _: &[u8]| match op {
        "open" => Fate::LostBefore,
        _ => Fate::Deliver,
    };
    faults_off_but(w, Box::new(lost));
    let step = |s: Step| w.change_row(&source).is_some_and(|c| c.step == s);
    until(w, &source, "committed", &|| step(Step::Committed));
    let first = flushed();
    // Another copy, with a write that the first does not have: both put back by a
    // node, and of an SDK, that did not see it.
    w.left_as(&source, &asked.0);
    w.left_as(&target, &asked.1);
    until(w, &source, "a page", &|| !w.held_by(&target).is_empty());
    assert_eq!(put_at(w, &source, &keys[0], b"late"), 200);
    until(w, &source, "committed again", &|| step(Step::Committed));
    let second = flushed();
    let c = w.change_row(&source).unwrap();
    let mut open = Writer::default();
    open.u64(c.op.unwrap()).u64(c.round).u64(c.version.unwrap());
    let open = open.finish();
    let ask = || w.deliver(&source, &target, "open", &open).unwrap();
    // The target put back, to the first copy: it is in no change.
    w.put_back(&target, &first.1);
    let r = ask();
    assert!(
        r.0 == 409 && r.1.starts_with(b"stale: no such change"),
        "{r:?}"
    );
    assert!(!serves_point(w, &target, HALF));
    // The source put back, of an SDK that does not look: it is still in the change,
    // and its host says that it is another one. Its target has a sealed copy of the
    // very change and round, with the later write, and opens that: nothing goes.
    w.left_as_now(&target, &second.1, false);
    w.left_as_now(&source, &first.0, true);
    let rows = w.held_by(&target);
    let r = ask();
    assert_eq!(r.0, 200, "{r:?}");
    assert!(serves_point(w, &target, HALF));
    assert_eq!(w.held_by(&target), rows);
    assert_eq!(value_at(w, &target, &keys[0]).unwrap().1, b"late");
}

/// Seed 5010151. The map goes back to before a second split, and both shards of the
/// first into it, while the third shard is still in the change that gave it its
/// part. The map names the target for all of the range, and the target has a sealed
/// copy of it. No shard opens it beside the third: the two that were put back are in
/// no change, the third is set aside, and what is left is the operator's.
#[test]
fn a_repair_sets_every_other_server_aside_before_a_shard_opens() {
    let film = film(700, Second::Third);
    let last = film.frames.last().unwrap();
    let map = at(&film, "kv/m.1", 2, Step::Copying)[0];
    let copy = sealed_copy(&film, "kv/m.1", 1);
    let third = *at(&film, "kv/m.2", 2, Step::Open).last().unwrap();
    let source = *at(&film, "kv/m.0", 1, Step::Sealed).last().unwrap();
    for third in [None, Some(third)] {
        let mut back = vec![("directory", map), ("kv/m.0", source), ("kv/m.1", copy)];
        back.extend(third.map(|t| ("kv/m.2", t)));
        let w = restored_with(small(), 7, last, &back);
        let before = Ledger::facts(&w);
        let report = repair_once(&w).unwrap();
        assert!(film.ledger.gone(&before, &w).is_empty());
        assert_eq!(state_of(&w, "kv/m.2", PART), Some(State::Aside));
        assert_eq!(state_of(&w, "kv/m.1", HALF), Some(State::Aside));
        let none = |l: &Line| matches!(l, Line::Unserved { .. });
        assert!(
            !report.clean() && report.lines.iter().any(none),
            "{:?}",
            report.lines
        );
        // The way out: the shard that has the range whole serves again, the copy
        // that never opened goes, and a repair brings it to where the map says.
        w.set_hold(Some("m"));
        clear_aside(
            &w,
            (1, HALF),
            crate::shard::auto::AsideHow::Drop {
                rows: 0,
                of: String::new(),
            },
        )
        .expect_err("the only copy that the map names is not to be dropped yet");
    }
}

/// What a frame is, to a change: each actor's step, in which change, whether
/// sealed, and what its ranges are. Frames alike but for a clock are one.
fn kind_of(copy: &Snapshot) -> String {
    let ranges: Vec<_> = bucket_ranges(copy)
        .into_iter()
        .map(|r| (r.lo, r.hi, r.state, r.held))
        .collect();
    format!("{} {ranges:?}", step_in(copy))
}

/// Not drawn, but walked: each shard, the keeper and the map put back to each
/// step it was ever at, in every combination, with no hold and then with a
/// repair. The rule is asserted at each commit; a repair never makes two
/// serve; no row goes; a clean map, its hold lifted, serves every key. By
/// default one in some dozens, evenly; all of them (some 27,000 for the
/// first) with `WASMKEEP_SHARD_SEEDS=100`.
#[test]
fn every_combination_of_steps_of_two_splits() {
    every_combination(Second::Third);
}
#[test]
fn every_combination_of_steps_of_a_split_merged_back() {
    every_combination(Second::Back);
}
fn every_combination(second: Second) {
    let film = film(700, second);
    let last = film.frames.len() - 1;
    let names = ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER];
    // One frame of each kind for each actor, and one of each map.
    let kinds = names.map(|n| {
        let mut seen = BTreeSet::new();
        let keeper = |f: &Frame| {
            let w = live(f);
            let k = w.report(Some(SHARDS - 1)).keeper;
            format!(
                "{:?}",
                k.map(|k| (k.current.map(|g| (g.op, g.state)), k.last_ended))
            )
        };
        let mut new = |f: &Frame| {
            seen.insert(if n == KEEPER {
                keeper(f)
            } else {
                kind_of(&f.buckets[n])
            })
        };
        (0..=last)
            .filter(|i| new(&film.frames[*i]))
            .collect::<Vec<_>>()
    });
    let mut seen = BTreeSet::new();
    let mut new = |f: &Frame| {
        // Each map, and not each note of it: the sample stays what it was.
        let map = f.dir.as_ref().map(|d| (&d.map, &d.last_op));
        seen.insert(format!("{map:?}"))
    };
    let maps: Vec<_> = (0..=last).filter(|i| new(&film.frames[*i])).collect();
    let sizes = [
        kinds[0].len(),
        kinds[1].len(),
        kinds[2].len(),
        kinds[3].len(),
        maps.len(),
    ];
    let all: usize = sizes.iter().map(|n| n + 1).product();
    let each = (all as u64 / (histories(10) * 60)).max(1);
    // Coprime with every size, so that the stride meets all of each.
    let each = (each..)
        .find(|e| sizes.iter().all(|n| gcd(*e, *n as u64 + 1) == 1))
        .unwrap();
    let (from, mut met) = (histories(1) % each, 0u64);
    for i in (from..all as u64).step_by(each as usize) {
        let mut rest = i as usize;
        let mut back: Vec<(&str, usize)> = Vec::new();
        let who = names.iter().copied().chain(["directory"]);
        for ((name, n), all) in who.zip(sizes).zip(kinds.iter().chain([&maps])) {
            let k = rest % (n + 1);
            rest /= n + 1;
            // The last: not put back.
            if k < n {
                back.push((name, all[k]));
            }
        }
        let context = format!("combination {i}: {back:?}");
        let _named = Named(context.clone());
        let frames: Vec<_> = back.iter().map(|(n, t)| (*n, &film.frames[*t])).collect();
        let w = restored_with(small(), 7, &film.frames[last], &frames);
        let before = Ledger::facts(&w);
        runs_all(&w, 40);
        assert!(
            film.ledger.gone(&before, &w).is_empty(),
            "{context}, no hold"
        );
        ended(&film, &w, &before, &format!("{context}, then held"));
        // The repair alone, from the same restores.
        let w = restored_with(small(), 7, &film.frames[last], &frames);
        ended(&film, &w, &before, &format!("{context}, held"));
        met += 1;
    }
    eprintln!("every combination: {met} of {all}, sizes {sizes:?}");
}
/// A repair, and the hold lifted if the map is clean then.
fn ended(film: &Film, w: &World, before: &BTreeSet<Fact>, context: &str) {
    let r = repair_once(w);
    assert!(film.ledger.gone(before, w).is_empty(), "{context}");
    left_to_the_operator(&r);
    if r.is_ok_and(|r| r.clean()) {
        let end = film.lift(w);
        let ok = !matches!(end, Ended::Lost | Ended::NotServed);
        assert!(ok, "{context}: {end:?}");
    }
}
fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 { a } else { gcd(b, a % b) }
}
/// Names the case when any assertion in it fails.
struct Named(String);
impl Drop for Named {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("in {}", self.0);
        }
    }
}

/// Every combination of the steps of a map's shards, keeper and directory, put
/// back and then repaired. `CUT` cuts the first repair off after that many of
/// its steps, lifts the hold, writes, and repairs again.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn every_combination_of_steps_ends_repaired() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let ((parts, part), cut) = (part_of(397), num("CUT", 0));
    let second = if set("BACK") {
        Second::Back
    } else {
        Second::Third
    };
    let film = film(700, second);
    let last = film.frames.len() - 1;
    let names = ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER];
    let kinds = names.map(|n| {
        let mut seen = BTreeSet::new();
        let keeper = |f: &Frame| {
            let k = live(f).report(Some(SHARDS - 1)).keeper;
            format!(
                "{:?}",
                k.map(|k| (k.current.map(|g| (g.op, g.state)), k.last_ended))
            )
        };
        let mut new = |f: &Frame| {
            seen.insert(if n == KEEPER {
                keeper(f)
            } else {
                kind_of(&f.buckets[n])
            })
        };
        (0..=last)
            .filter(|i| new(&film.frames[*i]))
            .collect::<Vec<_>>()
    });
    let mut seen = BTreeSet::new();
    let mut new = |f: &Frame| seen.insert(format!("{:?}", f.dir));
    let maps: Vec<_> = (0..=last).filter(|i| new(&film.frames[*i])).collect();
    let sizes = [
        kinds[0].len(),
        kinds[1].len(),
        kinds[2].len(),
        kinds[3].len(),
        maps.len(),
    ];
    let all: usize = sizes.iter().map(|n| n + 1).product();
    let mut out = BTreeMap::<String, (u64, usize)>::new();
    let (mut n, mut wrong) = (0u64, 0u64);
    for i in (part..all).step_by(parts) {
        let mut rest = i;
        let mut back: Vec<(&str, usize)> = Vec::new();
        let who = names.iter().copied().chain(["directory"]);
        for ((name, n), all) in who.zip(sizes).zip(kinds.iter().chain([&maps])) {
            let k = rest % (n + 1);
            rest /= n + 1;
            if k < n {
                back.push((name, all[k]));
            }
        }
        n += 1;
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let frames: Vec<_> = back.iter().map(|(n, t)| (*n, &film.frames[*t])).collect();
            let mut said = Vec::new();
            for held in [false, true] {
                let w = restored_with(small(), 7, &film.frames[last], &frames);
                let before = Ledger::facts(&w);
                w.never_two("the restores");
                if !held {
                    runs_all(&w, 40);
                }
                if !film.ledger.gone(&before, &w).is_empty() {
                    said.push(format!("held {held} LOST before the repair"));
                }
                if cut > 0 {
                    CUT.with(|c| c.set(cut));
                    let _ = repair_once(&w);
                    CUT.with(|c| c.set(0));
                    w.set_hold(None);
                    // Clients write to whoever takes it, for each key.
                    for (j, k) in film.keys.iter().enumerate() {
                        for s in 0..3 {
                            put_at(&w, &shard(s), k, format!("cut{j}").as_bytes());
                        }
                    }
                    let writes = Ledger::facts(&w);
                    runs_all(&w, 30);
                    let lost = |f: &&Fact| f.1.starts_with(b"cut");
                    let after = Ledger::facts(&w);
                    if writes.difference(&after).any(|f| lost(&f)) {
                        said.push(format!("held {held} LOST a write after the cut"));
                    }
                }
                let r = repair_once(&w);
                if cut == 0 && !film.ledger.gone(&before, &w).is_empty() {
                    said.push(format!("held {held} LOST in the repair"));
                }
                match r {
                    Err(Error::Refused(m)) if m.starts_with("lost ") || m.starts_with("stale ") => {
                        said.push(format!("held {held} operator"))
                    }
                    Err(e) => said.push(format!(
                        "held {held} ERROR {}",
                        format!("{e:?}")
                            .chars()
                            .map(|c| if c.is_ascii_digit() { '#' } else { c })
                            .take(90)
                            .collect::<String>()
                    )),
                    Ok(r) if !r.clean() => said.push(format!("held {held} operator")),
                    Ok(_) if cut == 0 => {
                        let end = film.lift(&w);
                        said.push(format!("held {held} {end:?}"));
                    }
                    Ok(_) => said.push(format!("held {held} Clean")),
                }
            }
            said
        }));
        match r {
            Ok(said) => {
                for s in said {
                    let x = out.entry(s).or_insert((0, i));
                    x.0 += 1;
                }
            }
            Err(e) => {
                wrong += 1;
                let text = e.downcast_ref::<String>().cloned().unwrap_or_default();
                let k: String = text
                    .chars()
                    .map(|c| if c.is_ascii_digit() { '#' } else { c })
                    .take(100)
                    .collect();
                let x = out.entry(format!("PANIC {k}")).or_insert((0, i));
                x.0 += 1;
            }
        }
    }
    eprintln!("WALK cut {cut} part {part}/{parts} n {n} of {all} panics {wrong}");
    for (k, (c, i)) in &out {
        eprintln!("WALK    {c} x {k} (first {i})");
    }
    assert!(
        out.keys()
            .all(|k| k.ends_with(" Clean") || k.ends_with(" operator"))
    );
}

/// Every call that was ever sent to an actor arrives once more, or for the first
/// time, just after that actor was put back, at each step of a live map and from
/// each step it can be put back to. So a call need not say whom it was for.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn a_late_call_to_an_actor_put_back_takes_nothing() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    CALLS.with_borrow_mut(|c| *c = Some(Vec::new()));
    let second = if set("BACK") {
        Second::Back
    } else {
        Second::Third
    };
    let film = film(700, second);
    let mut calls = CALLS.with_borrow_mut(Option::take).unwrap();
    // This story cancels nothing: the calls that delete, as its sources
    // would have sent them beside each page.
    let pages: Vec<_> = calls
        .iter()
        .filter(|(_, c)| c.2 == "page")
        .cloned()
        .collect();
    for (at, (from, to, _, body, by)) in pages {
        let op = Page::decode(&body).unwrap().op;
        let drop = incarnation::Dropped {
            op,
            held: Some(false),
        };
        calls.push((
            at,
            (
                from.clone(),
                to.clone(),
                "drop".into(),
                drop.encode(),
                by.clone(),
            ),
        ));
        for round in [1, 2] {
            let reset = incarnation::Reset {
                op,
                round,
                token: Some(Vec::new()),
                held: false,
            };
            calls.push((
                at,
                (
                    from.clone(),
                    to.clone(),
                    "reset".into(),
                    reset.encode(),
                    by.clone(),
                ),
            ));
        }
    }
    let (parts, part) = part_of(79);
    let mut out = BTreeMap::<String, (u64, String)>::new();
    let (mut n, mut seen) = (0usize, BTreeSet::new());
    for (live_at, now) in film.frames.iter().enumerate() {
        let all: Vec<_> = ["kv/m.0", "kv/m.1", "kv/m.2"]
            .map(|a| kind_of(&now.buckets[a]))
            .into();
        if !seen.insert(all) {
            continue;
        }
        for who in ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER] {
            let mut to = BTreeSet::new();
            for (t, then) in film.frames[..=live_at].iter().enumerate() {
                if !to.insert(if who == KEEPER {
                    format!("{:?}", then.buckets[KEEPER])
                } else {
                    kind_of(&then.buckets[who])
                }) {
                    continue;
                }
                let sent = calls.iter().filter(|(at, c)| *at <= now.now && c.1 == who);
                for (at, (from, to, op, body, by)) in sent {
                    n += 1;
                    if n % parts != part {
                        continue;
                    }
                    let context =
                        format!("live {live_at}, {who} back to {t}, late {op} from {from} at {at}");
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        MAPS.with(|m| m.set(now.dir.as_ref().map_or(0, |d| d.map.version)));
                        let w = restored_with(small(), 7, now, &[(who, then)]);
                        let before = Ledger::facts(&w);
                        let a = w.deliver_as(by, from, to, op, body);
                        w.never_two("the late call");
                        runs_all(&w, 60);
                        if !film.ledger.gone(&before, &w).is_empty() {
                            return format!("{op} LOST");
                        }
                        let map = w.map();
                        let served = [0, HALF, PART, u64::MAX]
                            .iter()
                            .all(|p| serves_point(&w, &map.lookup(*p).unwrap().target, *p));
                        let ok = a.is_ok_and(|r| r.0 == 200);
                        format!(
                            "{} late {op}: taken {ok}, served {served}",
                            if who == KEEPER { "keeper" } else { "shard" }
                        )
                    }));
                    let k = r.unwrap_or_else(|e| {
                        format!(
                            "PANIC {op} {}",
                            e.downcast_ref::<String>()
                                .cloned()
                                .unwrap_or_default()
                                .chars()
                                .map(|c| if c.is_ascii_digit() { '#' } else { c })
                                .take(70)
                                .collect::<String>()
                        )
                    });
                    let x = out.entry(k).or_insert((0, context));
                    x.0 += 1;
                }
            }
        }
    }
    eprintln!("LATE part {part}/{parts} of {n}");
    for (k, (c, at)) in &out {
        eprintln!("LATE    {c} x {k} (first: {at})");
    }
    assert!(
        !out.keys()
            .any(|k| k.contains("LOST") || k.contains("PANIC"))
    );
}

/// One restore, of each actor, at each step of a live map, to each
/// step it was at before. What goes wrong, and how each pair of states ends with
/// no operator: the restored member and its partner in the change that ran.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn one_restore_at_each_step_ends_without_an_operator() {
    let (parts, part) = part_of(31);
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let second = if set("BACK") {
        Second::Back
    } else {
        Second::Third
    };
    let film = film(700, second);
    let mut bad = BTreeMap::<String, (u64, String)>::new();
    let mut pairs = BTreeMap::<String, (u64, String)>::new();
    let (mut n, mut seen) = (0u64, BTreeSet::new());
    let role = |f: &Frame, name: &str| {
        live(f)
            .change_row(name)
            .map_or("no change".to_owned(), |c| {
                let side = if c.side == Side::Source {
                    "source"
                } else {
                    "target"
                };
                format!("{side} {}", c.step.as_str())
            })
    };
    for (at, now) in film.frames.iter().enumerate() {
        let all: Vec<_> = ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER]
            .map(|a| {
                if a == KEEPER {
                    format!("{:?}", now.dir)
                } else {
                    kind_of(&now.buckets[a])
                }
            })
            .into();
        if !seen.insert(all) {
            continue;
        }
        // The two of the change that runs now, if one does.
        let of = |side: Side| {
            ["kv/m.0", "kv/m.1", "kv/m.2"]
                .into_iter()
                .find(|n| live(now).change_row(n).is_some_and(|c| c.side == side))
        };
        let (source, target) = (of(Side::Source), of(Side::Target));
        for who in ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER, "directory"] {
            let mut to = BTreeSet::new();
            for (t, then) in film.frames[..=at].iter().enumerate() {
                let kind = match who {
                    "directory" => format!("{:?}", then.dir),
                    KEEPER => format!("{:?}", then.buckets[KEEPER]),
                    _ => kind_of(&then.buckets[who]),
                };
                if !to.insert(kind) {
                    continue;
                }
                n += 1;
                if n % parts as u64 != part as u64 {
                    continue;
                }
                let context = format!("live {at}, {who} back to {t}");
                let partner = if Some(who) == source {
                    target
                } else if Some(who) == target {
                    source
                } else {
                    None
                };
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    MAPS.with(|m| m.set(now.dir.as_ref().map_or(0, |d| d.map.version)));
                    let w = restored_with(small(), 7, now, &[(who, then)]);
                    let before = Ledger::facts(&w);
                    w.never_two("the restore");
                    runs_all(&w, 400);
                    let lost = !film.ledger.gone(&before, &w).is_empty();
                    let map = w.map();
                    let served = [0, HALF, PART, u64::MAX]
                        .iter()
                        .all(|p| serves_point(&w, &map.lookup(*p).unwrap().target, *p));
                    // As it is, not as last uploaded.
                    let end = |n: &str| {
                        w.change_row(n).map_or("no change".to_owned(), |c| {
                            let side = if c.side == Side::Source {
                                "source"
                            } else {
                                "target"
                            };
                            format!("{side} {}", c.step.as_str())
                        })
                    };
                    let ends = partner.map(|p| (end(who), end(p)));
                    let busy = w.keeper_busy();
                    let open = ends
                        .as_ref()
                        .is_some_and(|(a, b)| busy || a != "no change" || b != "no change");
                    if !served || open {
                        let said: String = repair_and_lift(&w).chars().take(60).collect();
                        let now = [0, HALF, PART, u64::MAX]
                            .iter()
                            .all(|p| serves_point(&w, &w.map().lookup(*p).unwrap().target, *p));
                        let lost = !film.ledger.gone(&before, &w).is_empty();
                        eprintln!(
                            "REP {} | {who}: {} | served {now} lost {lost} | {said} | {context}",
                            if partner.is_some() { "member" } else { "other" },
                            if let Some((a, b)) = &ends {
                                format!("{a}, partner {b}")
                            } else {
                                String::new()
                            }
                        );
                    }
                    (lost, served, ends, busy)
                }));
                match r {
                    Ok((lost, served, ends, busy)) => {
                        if lost {
                            bad.entry("LOST".into()).or_insert((0, context.clone())).0 += 1;
                        }
                        if let Some((mine, theirs)) = ends {
                            let was = role(now, who);
                            let k = format!(
                                "{was} | partner {} | back to {} | ends: {mine}, partner {theirs}, served {served}, grant {}",
                                role(now, partner.unwrap()),
                                role(then, who),
                                if busy { "open" } else { "ended" }
                            );
                            pairs.entry(k).or_insert((0, context.clone())).0 += 1;
                        }
                    }
                    Err(e) => {
                        let text = e.downcast_ref::<String>().cloned().unwrap_or_default();
                        let k: String = text.chars().take(46).collect();
                        bad.entry(k).or_insert((0, context.clone())).0 += 1;
                    }
                }
            }
        }
    }
    eprintln!("ONE {n} restores");
    for (k, (c, at)) in &bad {
        eprintln!("ONE  BAD {c} x {k} (first: {at})");
    }
    for (k, (c, at)) in pairs {
        eprintln!("PAIR {c} x {k} (first: {at})");
    }
    assert!(bad.is_empty(), "{bad:?}");
}

fn all_served(w: &World) -> bool {
    let map = w.map();
    [0, HALF, PART, u64::MAX]
        .iter()
        .all(|p| serves_point(w, &map.lookup(*p).unwrap().target, *p))
}
/// A member that has stored who it is runs on a node that does not say it.
#[test]
fn a_node_that_says_no_incarnation_serves_no_shard() {
    let film = film(700, Second::None);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    assert!(all_served(&w));
    w.lives.set(false);
    for a in ["kv/m.0", "kv/m.1"] {
        let r = w.client(a, b"k", KeyOp::Get);
        assert!(!matches!(r, Ok((200 | 404, _))), "{a} answered {r:?}");
    }
    let r = w.deliver(
        "kv/m.0",
        KEEPER,
        "named",
        &crate::shard::keeper::Named::ask(0, None),
    );
    assert!(!matches!(r, Ok((200, _))), "the keeper answered {r:?}");
    w.lives.set(true);
    assert!(all_served(&w));
}
/// Shard 0 begins again with an empty database, its map split since.
#[test]
fn a_first_shard_born_again_serves_nothing_of_others() {
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    let empty = World::new(small(), 9).frame();
    let w = restored_with(small(), 7, last, &[]);
    assert!(all_served(&w));
    let w = restored_with(small(), 7, last, &[("kv/m.0", &empty)]);
    runs_all(&w, 50);
    assert!(!serves_point(&w, "kv/m.0", 0), "an empty shard serves");
    assert!(serves_point(&w, "kv/m.1", HALF));
    eprintln!(
        "BORN {:?}: {}",
        node::ranges_in(&mut w.ctx("kv/m.0", true)).unwrap().0,
        repair_and_lift(&w)
    );
}
/// The keeper is put back, and only a repair from before this rule comes.
#[test]
fn a_repair_from_before_0_19_confirms_no_keeper() {
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    let w = restored_with(small(), 7, last, &[(KEEPER, &film.frames[0])]);
    let ask = || {
        w.deliver(
            "kv/m.0",
            KEEPER,
            "named",
            &crate::shard::keeper::Named::ask(0, None),
        )
    };
    assert!(matches!(ask(), Ok((503, _))), "{:?}", ask());
    crate::shard::model::OLDER_REPAIR.with(|o| o.set(true));
    let old = repair_and_lift(&w);
    assert!(
        matches!(ask(), Ok((503, _))),
        "confirmed by an older one: {old}"
    );
    crate::shard::model::OLDER_REPAIR.with(|o| o.set(false));
    let new = repair_and_lift(&w);
    assert!(matches!(ask(), Ok((200, _))), "{new}");
}

/// The keeper dies between the directory's commit and its note of it, at each
/// call it makes in that event; then the target alone is put back, to each
/// moment before. No other restore.
#[test]
fn a_keeper_that_dies_before_its_own_note_finds_it_in_the_map() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Back);
    let sealed: Vec<_> = film
        .frames
        .iter()
        .filter(|f| {
            f.dir.as_ref().unwrap().map.version == 2
                && live(f).change_row("kv/m.1").is_some_and(|c| {
                    c.side == Side::Source && matches!(c.step, Step::Closed | Step::Sealed)
                })
        })
        .collect();
    let now = sealed.last().expect("the merge, sealed");
    let (mut hit, mut ends) = (0, BTreeMap::<String, u64>::new());
    let mut some = Cases::new();
    for n in (1..60).filter(|_| some.take()) {
        let crash = || {
            let w = restored_with(small(), 7, now, &[]);
            {
                let mut f = w.f.borrow_mut();
                f.on = true;
                f.p = Probs::default();
                f.ops.clear();
                f.kill_at = Some((KEEPER.into(), n));
            }
            for _ in 0..40 {
                if w.f.borrow().kills > 0 {
                    break;
                }
                let Some((at, name)) = w.next_alarm() else {
                    break;
                };
                w.now.set(w.now.get().max(at) + 7);
                w.fire(&name);
            }
            let died = w.f.borrow().kills > 0;
            w.f.borrow_mut().on = false;
            died.then_some(w)
        };
        let Some(w) = crash() else { break };
        let q = "SELECT state FROM wasmkeep_shard_grants WHERE op = 2";
        let note = w.ctx(KEEPER, true).query(q, &[]).unwrap();
        let note = node::text(note.first().and_then(|r| r.first()));
        if w.map().version != 3 || note.as_deref() != Some("granted") {
            continue;
        }
        hit += 1;
        let mut kinds = BTreeSet::new();
        for (to, then) in film.frames.iter().enumerate() {
            if then.now > now.now || !kinds.insert(kind_of(&then.buckets["kv/m.0"])) {
                continue;
            }
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let w = crash().unwrap();
                w.put_back("kv/m.0", &then.buckets["kv/m.0"]);
                w.never_two("the restore");
                // The restored target first, then whatever is due.
                w.fire("kv/m.0");
                runs_all(&w, 300);
                all_served(&w)
            }));
            let k = match r {
                Ok(s) => format!("served {s}"),
                Err(e) => e
                    .downcast_ref::<String>()
                    .map_or("?".into(), |t| t.chars().take(30).collect()),
            };
            eprintln!("CRASH call {n}, target back to {to}: {k}");
            *ends.entry(k).or_default() += 1;
        }
    }
    eprintln!("CRASHES {hit} between the two; {ends:?}");
    assert!(hit > 0, "the stop was never where it was meant");
    assert!(ends.keys().all(|k| k.starts_with("served ")));
}

/// The map has a change open. `repair` takes that note out only if no shard is
/// in the change: never with a shard silent, nor with fewer read than there are.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn a_repair_takes_out_the_note_of_no_running_change() {
    let ((parts, part), mut met) = (part_of(13), 0);
    let mut c = BTreeMap::<String, u64>::new();
    for second in [Second::Third, Second::Back] {
        let film = film(700, second);
        let mut seen = BTreeSet::new();
        for (at, now) in film.frames.iter().enumerate() {
            let Some(open) = now.dir.as_ref().and_then(|d| d.open.clone()) else {
                continue;
            };
            let op: u64 = open.op.parse().unwrap();
            let kinds: Vec<_> = ["kv/m.0", "kv/m.1", "kv/m.2"]
                .map(|a| kind_of(&now.buckets[a]))
                .into();
            if !seen.insert(kinds) {
                continue;
            }
            // Nobody back; the source; the target; both; and the keeper each time.
            for mask in 0..8u8 {
                let start = &film.frames[0];
                let mut back = vec![(KEEPER, start)];
                for (n, a) in ["kv/m.0", "kv/m.1", "kv/m.2"].into_iter().enumerate() {
                    if mask & (1 << n) != 0 {
                        back.push((a, start));
                    }
                }
                for silent in [None, Some(0u64), Some(1), Some(2), Some(3)] {
                    for highest in [SHARDS - 1, 1, 0] {
                        met += 1;
                        if met % parts != part {
                            continue;
                        }
                        let w = restored_with(small(), 7, now, &back);
                        let owners = |w: &World| {
                            (0..3)
                                .filter(|n| {
                                    w.change_row(&shard(*n)).is_some_and(|c| c.op == Some(op))
                                })
                                .count()
                        };
                        let had = owners(&w);
                        SILENT.with(|s| s.set(silent));
                        HIGHEST.with(|h| h.set(Some(highest)));
                        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            crate::shard::model::repairs::repair_first(&w)
                        }));
                        SILENT.with(|s| s.set(None));
                        HIGHEST.with(|h| h.set(None));
                        let there = w
                            .dir
                            .borrow()
                            .as_ref()
                            .unwrap()
                            .open
                            .as_ref()
                            .is_some_and(|o| o.op == op.to_string());
                        let what = match r {
                            Ok(Ok(())) => "raised".to_owned(),
                            Ok(Err(e)) => format!("{e}").chars().take(34).collect(),
                            Err(_) => "PANIC".into(),
                        };
                        let k = format!(
                            "owners {} | {} | highest {} | {what} | note {}",
                            had.min(1),
                            if silent.is_some_and(|s| s <= highest) {
                                "one silent"
                            } else {
                                "all answer"
                            },
                            if highest == SHARDS - 1 {
                                "right"
                            } else {
                                "too low"
                            },
                            if there { "kept" } else { "TAKEN OUT" }
                        );
                        c.entry(k).and_modify(|n| *n += 1).or_insert(1);
                        let _ = at;
                    }
                }
            }
        }
    }
    for (k, n) in &c {
        eprintln!("NOTE {n} x {k}");
    }
    assert!(
        !c.keys().any(|k| {
            k.contains("PANIC") || k.starts_with("owners 1") && k.ends_with("TAKEN OUT")
        })
    );
}

/// The part of a walk with two restores, whose second goes to every state that
/// follows the first: finding those takes longer than the cases. So it takes some
/// of the first restores, and of what follows them one in [`Taken::EACH`].
struct Taken {
    parts: usize,
    part: usize,
    firsts: usize,
    thens: usize,
}
impl Taken {
    const EACH: usize = 13;
    fn of(firsts: usize) -> Self {
        let (parts, _) = part_of(firsts);
        Self {
            parts,
            part: num("PART", 0) % (parts * Self::EACH),
            firsts: 0,
            thens: 0,
        }
    }
    fn first(&mut self) -> bool {
        self.firsts += 1;
        self.firsts % self.parts == self.part % self.parts
    }
    fn then(&mut self) -> bool {
        self.thens += 1;
        self.thens % Self::EACH == self.part / self.parts
    }
}
/// One member put back, and repaired or not.
fn once(now: &Frame, who: &str, first: &Frame, repaired: bool) -> World {
    let w = restored_with(small(), 7, now, &[(who, first)]);
    if repaired {
        let _ = crate::shard::model::repairs::repair_first(&w);
        w.set_hold(None);
    }
    w
}
/// The wrong moment, then another one: one member of a live map put back twice,
/// to each pair of moments, earlier or later than the first, the second time at
/// each state that the map goes through after the first; with or without a repair
/// between. No operator, then one.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn one_actor_put_back_twice_ends_repaired() {
    let mut taken = Taken::of(97);
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let mut out = BTreeMap::<String, (u64, String)>::new();
    let mut n = 0;
    for second in [Second::Third, Second::Back] {
        let film = film(700, second);
        let mut seen = BTreeSet::new();
        for (at, now) in film.frames.iter().enumerate() {
            let kinds: Vec<_> = ["kv/m.0", "kv/m.1", "kv/m.2"]
                .map(|a| kind_of(&now.buckets[a]))
                .into();
            if !seen.insert(kinds) {
                continue;
            }
            for who in ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER] {
                let mut kinds = BTreeSet::new();
                let to: Vec<_> = (0..=at)
                    .filter(|t| {
                        let copy = &film.frames[*t].buckets[who];
                        kinds.insert(if who == KEEPER {
                            format!("{copy:?}")
                        } else {
                            kind_of(copy)
                        })
                    })
                    .collect();
                // The second time at each state that the map goes through after
                // the first.
                let mut pairs = Vec::new();
                for (first, repaired) in to.iter().flat_map(|a| [(*a, false), (*a, true)]) {
                    if !taken.first() {
                        continue;
                    }
                    MAPS.with(|m| m.set(now.dir.as_ref().map_or(0, |d| d.map.version)));
                    let w = once(now, who, &film.frames[first], repaired);
                    let mut states = BTreeSet::new();
                    for events in 0..60 {
                        let state = ["kv/m.0", "kv/m.1", "kv/m.2"].map(|a| {
                            let row = w.change_row(a);
                            row.map(|c| (c.side, c.op, c.step, c.round, c.sealed == c.round))
                        });
                        if states.insert(format!("{state:?} {}", w.keeper_busy())) {
                            pairs.extend(to.iter().map(|t| ((first, *t), (repaired, events))));
                        }
                        runs_all(&w, 1);
                    }
                }
                for ((first, then), (repaired, events)) in pairs {
                    if !taken.then() {
                        continue;
                    }
                    n += 1;
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        MAPS.with(|m| m.set(now.dir.as_ref().map_or(0, |d| d.map.version)));
                        let w = once(now, who, &film.frames[first], repaired);
                        runs_all(&w, events);
                        w.put_back(who, &film.frames[then].buckets[who]);
                        let before = Ledger::facts(&w);
                        w.never_two("the second restore");
                        runs_all(&w, 300);
                        let served = all_served(&w);
                        // A fenced source beside its open target has nothing
                        // left to do but end: a repair would hide that it does
                        // not. A keeper put back answers nobody until then.
                        let endless = who != KEEPER
                            && (0..3).filter_map(|n| w.change_row(&shard(n))).any(|c| {
                                let fenced =
                                    matches!(c.step, Step::Closed | Step::Sealed | Step::Committed);
                                let peer = c.peer.as_deref().and_then(|p| w.change_row(p));
                                c.side == Side::Source
                                    && fenced
                                    && peer.is_some_and(|p| p.op == c.op && p.step == Step::Open)
                            });
                        let end = repair_and_lift(&w);
                        let end = end.split([',', '(', '{', ':']).next().unwrap().trim();
                        let lost = !film.ledger.gone(&before, &w).is_empty();
                        format!(
                            "{}{}served {served}, then {end}",
                            if lost { "LOST " } else { "" },
                            if endless { "ENDLESS " } else { "" }
                        )
                    }));
                    let k = r.unwrap_or_else(|e| {
                        let t = e.downcast_ref::<String>().cloned().unwrap_or_default();
                        format!("PANIC {}", t.chars().take(80).collect::<String>())
                    });
                    let context = format!(
                        "{} live {at}, {who} back to {first}, then to {then}, repaired {repaired}, {events} events",
                        film.frames.len()
                    );
                    out.entry(k).or_insert((0, context)).0 += 1;
                }
            }
        }
    }
    eprintln!("TWICE {n} cases");
    for (k, (c, at)) in &out {
        eprintln!("TWICE    {c} x {k} (first: {at})");
    }
    let known = ["then ok", "then operator", "then Refused"];
    assert!(
        out.keys()
            .all(|k| { k.starts_with("served") && known.iter().any(|e| k.contains(e)) })
    );
}

/// Whether a fenced source still asks its open target, though the keeper answers.
fn endless(w: &World) -> bool {
    let unconfirmed = |k: &crate::shard::keeper::KeeperStatus| k.unconfirmed;
    if w.report(Some(SHARDS - 1))
        .keeper
        .as_ref()
        .is_none_or(unconfirmed)
    {
        return false;
    }
    (0..3).filter_map(|n| w.change_row(&shard(n))).any(|c| {
        let peer = c.peer.as_deref().and_then(|p| w.change_row(p));
        c.side == Side::Source
            && matches!(c.step, Step::Closed | Step::Sealed | Step::Committed)
            && peer.is_some_and(|p| p.op == c.op && p.step == Step::Open)
    })
}
/// The directory and one member of a live map put back, a moment apart, each to
/// every step it was at, in either order: the second at each state that the map
/// goes through after the first, with or without a repair between. What an
/// operator does who restores a whole map, one actor after the other.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn the_directory_and_a_member_put_back_in_turn_end_repaired() {
    let mut taken = Taken::of(97);
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let mut out = BTreeMap::<String, (u64, String)>::new();
    let mut n = 0;
    for second in [Second::Third, Second::Back] {
        let film = film(700, second);
        let back = |w: &World, who: &str, t: usize| {
            if who == "directory" {
                w.dir_back(&film.frames[t].dir);
            } else {
                w.put_back(who, &film.frames[t].buckets[who]);
            }
        };
        let kind = |who: &str, t: usize| match who {
            "directory" => format!("{:?}", film.frames[t].dir),
            KEEPER => format!("{:?}", film.frames[t].buckets[KEEPER]),
            _ => kind_of(&film.frames[t].buckets[who]),
        };
        let mut seen = BTreeSet::new();
        for (at, now) in film.frames.iter().enumerate() {
            let state: Vec<_> = ["kv/m.0", "kv/m.1", "kv/m.2", "directory"]
                .iter()
                .map(|a| kind(a, at))
                .collect();
            if !seen.insert(state) {
                continue;
            }
            // Each kind once, but the one that is there now: it is no restore.
            let to = |who: &str| {
                let mut kinds = BTreeSet::from([kind(who, at)]);
                let new = |t: &usize| kinds.insert(kind(who, *t));
                (0..=at).filter(new).collect::<Vec<_>>()
            };
            let once = |who: &str, t: usize, repaired: bool| {
                MAPS.with(|m| m.set(now.dir.as_ref().map_or(0, |d| d.map.version)));
                let w = restored_with(small(), 7, now, &[]);
                back(&w, who, t);
                if repaired {
                    let _ = crate::shard::model::repairs::repair_first(&w);
                    w.set_hold(None);
                }
                w
            };
            for member in ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER] {
                for (a, b) in [("directory", member), (member, "directory")] {
                    let mut cases = Vec::new();
                    for (first, repaired) in to(a).iter().flat_map(|t| [(*t, false), (*t, true)]) {
                        if !taken.first() {
                            continue;
                        }
                        let w = once(a, first, repaired);
                        let mut states = BTreeSet::new();
                        for events in 0..60 {
                            let rows = ["kv/m.0", "kv/m.1", "kv/m.2"].map(|a| {
                                let row = w.change_row(a);
                                row.map(|c| (c.side, c.op, c.step, c.round, c.sealed == c.round))
                            });
                            let note = w.dir.borrow().as_ref().map(|d| d.open.is_some());
                            if states.insert(format!("{rows:?} {} {note:?}", w.keeper_busy())) {
                                cases.extend(to(b).iter().map(|t| (first, repaired, events, *t)));
                            }
                            runs_all(&w, 1);
                        }
                    }
                    for (first, repaired, events, then) in cases {
                        if !taken.then() {
                            continue;
                        }
                        n += 1;
                        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let w = once(a, first, repaired);
                            runs_all(&w, events);
                            back(&w, b, then);
                            let before = Ledger::facts(&w);
                            runs_all(&w, 300);
                            let mut never = endless(&w);
                            let end = repair_and_lift(&w);
                            let end = end.split([',', '(', '{', ':']).next().unwrap().trim();
                            never |= end == "ok" && endless(&w);
                            let lost = !film.ledger.gone(&before, &w).is_empty();
                            format!(
                                "{}{}{end}, served {}",
                                if lost { "LOST " } else { "" },
                                if never { "ENDLESS " } else { "" },
                                all_served(&w)
                            )
                        }));
                        let k = r.unwrap_or_else(|e| {
                            let t = e.downcast_ref::<String>().cloned().unwrap_or_default();
                            format!("PANIC {}", t.chars().take(80).collect::<String>())
                        });
                        let k = format!("{} {k}", if a == "directory" { "first" } else { "then" });
                        let context = format!(
                            "{} live {at}, {a} to {first}, repaired {repaired}, {events} events, {b} to {then}",
                            film.frames.len()
                        );
                        out.entry(k).or_insert((0, context)).0 += 1;
                    }
                }
            }
        }
    }
    eprintln!("BOTH {n} cases");
    for (k, (c, at)) in &out {
        eprintln!("BOTH    {c} x the directory {k} (first: {at})");
    }
    let known = ["first ok, served true", "then ok, served true"];
    let left = [
        "first operator",
        "then operator",
        "first Refused",
        "then Refused",
    ];
    assert!(
        out.keys()
            .all(|k| { known.contains(&k.as_str()) || left.iter().any(|l| k.starts_with(l)) })
    );
}

/// A change whose target has opened and takes writes, while its source, which
/// never hears the answer, stays committed; each commit a frame. `parts`: a merge
/// of a range that had two servers before, so that an earlier map gives this
/// source a part of it.
fn unheard(parts: bool) -> (Film, String, String) {
    let mut r = Run::new(700, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    faults_off_but(&r.w, Box::new(|_, _, _, _| Fate::Deliver));
    FILM.with_borrow_mut(|f| *f = Some(Vec::new()));
    let keep = directory::Keep::Left;
    let settle = |r: &mut Run| assert!(r.go(5_000, 0));
    if parts {
        for (lo, kind) in [
            (0, Kind::Split { at: HALF }),
            (HALF, Kind::Split { at: PART }),
            (PART, Kind::Merge { keep }),
        ] {
            r.w.now.set(r.w.now.get() + 60_000);
            r.start(lo, kind).unwrap();
            settle(&mut r);
            put_known(&mut r, &keys[0], b"between");
        }
        r.w.now.set(r.w.now.get() + 60_000);
    }
    let deaf: Script = Box::new(|_, _, op, _| {
        if op == "open" {
            Fate::LostAfter
        } else {
            Fate::Deliver
        }
    });
    faults_off_but(&r.w, deaf);
    let (lo, kind) = if parts {
        (HALF, Kind::Merge { keep })
    } else {
        (0, Kind::Split { at: HALF })
    };
    let source = r.start(lo, kind).unwrap();
    let mut target = String::new();
    for _ in 0..200 {
        r.go(1, 0);
        for a in 0..3 {
            r.w.ctx(&shard(a), true).flush().unwrap();
        }
        r.w.ctx(KEEPER, true).flush().unwrap();
        FILM.with_borrow_mut(|f| f.as_mut().unwrap().push(r.w.frame()));
        target =
            r.w.change_row(&source)
                .and_then(|c| c.peer)
                .unwrap_or_default();
        if r.w
            .change_row(&target)
            .is_some_and(|c| c.step == Step::Open)
        {
            break;
        }
    }
    let step = |w: &World, n: &str| w.change_row(n).map(|c| c.step);
    assert_eq!(step(&r.w, &target), Some(Step::Open));
    for (n, k) in keys.iter().take(4).enumerate() {
        put_known(&mut r, k, format!("after{n}").as_bytes());
        r.w.ctx(&target, true).flush().unwrap();
        FILM.with_borrow_mut(|f| f.as_mut().unwrap().push(r.w.frame()));
    }
    assert_eq!(step(&r.w, &source), Some(Step::Committed));
    let mut frames = FILM.with_borrow_mut(|f| f.take().unwrap());
    let mut seen = std::collections::HashSet::new();
    frames.retain(|f| f.dir.is_some() && seen.insert(format!("{:?}{:?}", f.buckets, f.dir)));
    let film = Film {
        quiet: Vec::new(),
        keys,
        ledger: Ledger::new(&frames),
        frames,
    };
    (film, source, target)
}
/// The rows that the map's shard lacks, or has at a lower version, and who has
/// them: what `repair`'s list is to name, but for a row under the note.
fn elsewhere(w: &World) -> BTreeSet<String> {
    let map = w.map();
    let mut out = BTreeSet::new();
    for n in 0..4 {
        let me = shard(n);
        for (k, v) in versions_of(&w.actors[&me].borrow().conn) {
            let named = &map.lookup(directory::point(&k)).unwrap().target;
            let theirs = versions_of(&w.actors[named].borrow().conn);
            if *named != me && theirs.get(&k).is_none_or(|t| *t < v) {
                out.insert(me.clone());
            }
        }
    }
    out
}
/// The directory back with the target: the target first to before its copy, so
/// that the source copies again; at each state after that the target to after it
/// had opened and the directory to each map before, in either order; then a
/// repair. And the directory back once the change has ended.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn the_directory_and_the_target_put_back_end_repaired() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let mut out = BTreeMap::<String, (u64, String)>::new();
    let ((of, part), mut n) = (part_of(997), 0);
    for parts in [false, true] {
        let (film, source, target) = unheard(parts);
        let last = film.frames.len() - 1;
        let now = &film.frames[last];
        let version = |f: &Frame| f.dir.as_ref().unwrap().map.version;
        let row = |t: usize| live(&film.frames[t]).change_row(&target);
        let op = row(last).unwrap().op;
        // The last moment before it had anything of this change.
        let before = (0..last)
            .rfind(|t| row(*t).is_none_or(|c| c.op != op))
            .unwrap();
        let opened: Vec<_> = (0..=last)
            .filter(|t| row(*t).is_some_and(|c| c.op == op && c.step == Step::Open))
            .collect();
        let mut dirs = BTreeMap::new();
        for (t, f) in film.frames.iter().enumerate() {
            dirs.insert(format!("{:?}", f.dir), t);
        }
        let early = |repaired: bool, ended: bool| {
            MAPS.with(|m| m.set(version(now)));
            let w = restored_with(small(), 7, now, &[]);
            if ended {
                // The source is told, and gives way: put back twice, and told.
                w.put_back(&target, &film.frames[before].buckets[&target]);
                runs_all(&w, 3);
                w.put_back(&target, &now.buckets[&target]);
                runs_all(&w, 300);
                return w;
            }
            w.put_back(&target, &film.frames[before].buckets[&target]);
            if repaired {
                let _ = crate::shard::model::repairs::repair_first(&w);
                w.set_hold(None);
            }
            w
        };
        let mut cases = Vec::new();
        for repaired in [false, true] {
            let w = early(repaired, false);
            let mut states = BTreeSet::new();
            for events in 0..60 {
                let said = [&source, &target].map(|a| {
                    let c = w.change_row(a);
                    c.map(|c| (c.op, c.step, c.round, c.sealed == c.round, c.pages))
                });
                if states.insert(format!("{said:?}")) {
                    for (d, t) in dirs
                        .values()
                        .flat_map(|d| opened.iter().map(move |t| (*d, *t)))
                    {
                        for first in ["directory", "target"] {
                            for gap in [0, 3] {
                                cases.push((repaired, events, Some(t), d, first, gap));
                            }
                        }
                    }
                }
                runs_all(&w, 1);
            }
        }
        for d in dirs.values() {
            cases.push((false, 0, None, *d, "directory", 0));
        }
        for (repaired, events, t, d, first, gap) in cases {
            n += 1;
            if n % of != part {
                continue;
            }
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let w = early(repaired, t.is_none());
                runs_all(&w, events);
                let step = w.change_row(&source).map_or("no row", |c| c.step.as_str());
                let dir = || w.dir_back(&film.frames[d].dir);
                if first == "directory" {
                    dir();
                    runs_all(&w, gap);
                }
                if let Some(t) = t {
                    w.put_back(&target, &film.frames[t].buckets[&target]);
                }
                if first == "target" {
                    runs_all(&w, gap);
                    dir();
                }
                let facts = Ledger::facts(&w);
                runs_all(&w, 60);
                let keeper = w.report(Some(SHARDS - 1)).keeper.unwrap();
                let lines = w.report(Some(SHARDS - 1));
                let told = lines.lines.iter().any(|l| matches!(l, Line::Unconfirmed));
                assert_eq!(keeper.unconfirmed, told, "unconfirmed, and no line says so");
                let lower = version(&film.frames[d]) < version(now);
                assert!(
                    told || !lower,
                    "a lower map, and check does not say unconfirmed"
                );
                // The other way round, the target came back while the map gave it
                // the range: it has not been put back since, and serves on.
                if told && first == "directory" && t.is_some() {
                    let p = if parts { HALF } else { u64::MAX };
                    for n in [&source, &target] {
                        assert!(!serves_point(&w, n, p), "{n} serves, not confirmed");
                    }
                }
                let list = elsewhere(&w);
                let entries = w.map().entries;
                let mut never = endless(&w);
                let end = repair_and_lift(&w);
                let end = end
                    .split([',', '(', '{', ':'])
                    .next()
                    .unwrap()
                    .trim()
                    .to_owned();
                never |= end == "ok" && endless(&w);
                assert!(!never, "ENDLESS at {step}, then {end}");
                assert!(
                    film.ledger.gone(&facts, &w).is_empty(),
                    "LOST at {step}, then {end}"
                );
                // Rows that end up on a shard that the list did not name.
                let after: Vec<_> = elsewhere(&w).difference(&list).cloned().collect();
                let moved = if w.map().entries == entries {
                    ""
                } else {
                    ", THE MAP MOVED"
                };
                let who = w.map().lookup(HALF).unwrap().target.clone();
                let who = [(&source, "source"), (&target, "target")]
                    .iter()
                    .find(|(n, _)| **n == who)
                    .map_or("a third", |x| x.1);
                format!(
                    "{}{step}, map lower {lower}: {end}, the map names the {who}{moved}{}",
                    if t.is_none() {
                        "W2 "
                    } else if parts {
                        "W1 in part, "
                    } else {
                        "W1 "
                    },
                    if after.is_empty() {
                        String::new()
                    } else {
                        format!(
                            ", NOT ON THE LIST: {}",
                            if after == [source.clone()] {
                                "source"
                            } else {
                                "another"
                            }
                        )
                    }
                )
            }));
            let k = r.unwrap_or_else(|e| {
                let t = e.downcast_ref::<String>().cloned();
                let t = t.or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_owned()));
                format!(
                    "PANIC {}",
                    t.unwrap_or_default().chars().take(150).collect::<String>()
                )
            });
            let context = format!(
                "of {last}, repaired {repaired}, {events} events, target to {t:?}, directory to {d}, {first} first, gap {gap}"
            );
            out.entry(k).or_insert((0, context)).0 += 1;
        }
    }
    eprintln!("DT part {part}/{of} of {n}");
    for (k, (c, at)) in &out {
        eprintln!("DT {c} x {k} (first: {at})");
    }
    assert!(
        !out.keys()
            .any(|k| k.starts_with("PANIC") || k.contains("never"))
    );
}

/// Versions are a number per shard: the source serves again after its target had
/// opened, and takes the last write of a key. It was put back, so it gives a higher
/// number than the target ever has. Then the map and the target come back to after the
/// opening. What is said of that write?
#[test]
fn a_last_write_on_a_shard_that_was_put_back_is_told() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let (film, source, target) = unheard(false);
    let now = film.frames.last().unwrap();
    let start = &film.frames[0];
    let w = restored_with(small(), 7, now, &[]);
    // The whole map to before the change, one after the other.
    w.put_back(&target, &start.buckets[&target]);
    w.put_back(&source, &start.buckets[&source]);
    w.dir_back(&start.dir);
    let first = repair_and_lift(&w);
    runs_all(&w, 100);
    let key = film.keys[3].clone();
    eprintln!("W3 the first repair: {first}; served {}", all_served(&w));
    let put = put_at(&w, &source, &key, b"the last write");
    let mine = value_at(&w, &source, &key);
    w.put_back(&target, &now.buckets[&target]);
    w.dir_back(&now.dir);
    let theirs = value_at(&w, &target, &key);
    assert_eq!(put, 200);
    let number = |v: &Option<(u64, Vec<u8>)>| v.as_ref().unwrap().0;
    assert!(number(&mine) > number(&theirs), "{mine:?} {theirs:?}");
    let said = w.report(Some(SHARDS - 1));
    let end = repair_and_lift(&w);
    let after = w.report(Some(SHARDS - 1));
    let lines: Vec<_> = after.lines.iter().map(ToString::to_string).collect();
    eprintln!("W3 put {put}; source {mine:?}, target {theirs:?}");
    eprintln!(
        "W3 before: {:?}",
        said.lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    );
    eprintln!(
        "W3 {end}; clean {}; {lines:?}; {:?}",
        after.clean(),
        value_at(&w, &source, &key)
    );
    // Kept, and its shard named, whatever the numbers say.
    let named = |l: &Line| matches!(l, Line::Aside { shard, .. } if self::shard(*shard) == source);
    assert!(after.lines.iter().any(named));
    assert_eq!(value_at(&w, &source, &key).map(|v| v.1), mine.map(|v| v.1));
}

/// An actor deleted: the next call finds an empty one, of a new scope, never
/// restored. A map's keeper or directory is set up again by the app's start.
fn deleted(w: &World, who: &str) {
    if who == "directory" {
        *w.dir.borrow_mut() = None;
        w.dir_scope.set(w.dir_scope.get() + 1);
        w.dir_restores.set(0);
    } else {
        let empty = World::new(small(), 1).bucket_of(who);
        w.put_back(who, &empty);
        {
            let mut a = w.actors[who].borrow_mut();
            a.scope += 1;
            a.restores = 0;
            a.conn = restore(&empty);
        }
        mapped::init_with(&mut w.ctx(who, true)).unwrap();
    }
    let _ = w.set_up();
}
/// How an end is counted, and whether it is one that may be.
fn ended_well(w: &World, end: &str) -> Result<String, String> {
    let end = end.split([',', '(', '{', ':']).next().unwrap().trim();
    let served = all_served(w);
    match end {
        "ok" if endless(w) => Err("ENDLESS after a clean repair".into()),
        "ok" if !served => Err("clean, and not served".into()),
        "ok" | "operator" | "Refused" => Ok(format!("{end}, served {served}")),
        end => Err(format!("BAD end: {end}")),
    }
}
fn told(e: Box<dyn std::any::Any + Send>) -> String {
    let t = e.downcast_ref::<String>().cloned();
    let t = t.or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_owned()));
    let t = t.unwrap_or_default();
    let t: String = t
        .chars()
        .map(|c| if c.is_ascii_digit() { '#' } else { c })
        .collect();
    format!("BAD {}", t.chars().take(130).collect::<String>())
}
/// The whole map put back, repaired, and then to another moment, earlier or
/// later: the second time one actor after the other, in each of the 24 orders,
/// a few events between them; a client writes between the two.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn the_whole_map_put_back_twice_ends_repaired() {
    let (parts, part) = part_of(7993);
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    // `SOME`: the second time one, two or three of them only, the others left in
    // the line of the first repair.
    let some = set("SOME");
    let mut fewer = Vec::new();
    let mut orders = vec![vec![]];
    let all = ["kv/m.0", "kv/m.1", KEEPER, "directory"];
    for _ in 0..all.len() {
        orders = orders
            .into_iter()
            .flat_map(|o: Vec<&str>| {
                all.iter()
                    .filter(|a| !o.contains(a))
                    .map(|a| [o.clone(), vec![*a]].concat())
                    .collect::<Vec<_>>()
            })
            .collect();
        if orders[0].len() < all.len() {
            fewer.extend(orders.clone());
        }
    }
    if some {
        orders = fewer;
    }
    let (mut n, mut out) = (0, BTreeMap::<String, (u64, String)>::new());
    for second in [Second::None, Second::Back] {
        let film = film(700, second);
        let last = film.frames.last().unwrap();
        let mut seen = BTreeSet::new();
        let moments: Vec<_> = (0..film.frames.len())
            .filter(|t| {
                let f = &film.frames[*t];
                seen.insert(format!(
                    "{:?}{:?}{:?}",
                    kind_of(&f.buckets["kv/m.0"]),
                    kind_of(&f.buckets["kv/m.1"]),
                    f.dir
                ))
            })
            .collect();
        for (a, b) in moments
            .iter()
            .flat_map(|a| moments.iter().map(move |b| (*a, *b)))
        {
            for (order, gap) in orders.iter().flat_map(|o| [0, 4].map(|g| (o, g))) {
                n += 1;
                if a == b || n % parts != part {
                    continue;
                }
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    MAPS.with(|m| m.set(last.dir.as_ref().map_or(0, |d| d.map.version)));
                    let to = |w: &World, who: &str, t: usize| match who {
                        "directory" => w.dir_back(&film.frames[t].dir),
                        who => w.put_back(who, &film.frames[t].buckets[who]),
                    };
                    let w = restored_with(small(), 7, last, &[]);
                    for who in all {
                        to(&w, who, a);
                    }
                    let first = repair_and_lift(&w);
                    if !first.starts_with("ok") {
                        return Ok("the first repair is the operator's".to_owned());
                    }
                    let k = &film.keys[0];
                    let named = w.map().lookup(directory::point(k)).unwrap().target.clone();
                    put_at(&w, &named, k, b"between the two");
                    w.ctx(&named, true).flush().unwrap();
                    for who in order {
                        to(&w, who, b);
                        w.never_two("a restore");
                        runs_all(&w, gap);
                    }
                    let before = Ledger::facts(&w);
                    runs_all(&w, 60);
                    let end = repair_and_lift(&w);
                    if !film.ledger.gone(&before, &w).is_empty() {
                        return Err("LOST".to_owned());
                    }
                    ended_well(&w, &end)
                }));
                let k = r
                    .unwrap_or_else(|e| Err(told(e)))
                    .unwrap_or_else(|e| format!("BAD {e}"));
                let context = format!("{second:?}: to {a}, then to {b}, {order:?}, gap {gap}");
                out.entry(k).or_insert((0, context)).0 += 1;
            }
        }
    }
    eprintln!("MAP part {part}/{parts} of {n}");
    for (k, (c, at)) in &out {
        eprintln!("MAP {c} x {k} (first: {at})");
    }
    assert!(!out.keys().any(|k| k.contains("BAD")));
}
/// Source, target, third shard, keeper and directory of a live map, each put back
/// up to twice, to any moment, in any order, or deleted and set up again; between
/// two of them events, a client's writes, a repair, or nothing. Drawn, not
/// complete.
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn any_actors_put_back_or_deleted_twice_end_repaired() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let films = [
        film(700, Second::Third),
        film(700, Second::Back),
        unheard(false).0,
        unheard(true).0,
    ];
    let mut out = BTreeMap::<String, (u64, String)>::new();
    let deletes = set("DELETED");
    for seed in seeds(12) {
        let mut rng = Rng::new(seed ^ 0x7177);
        let film = &films[rng.below(4) as usize];
        let at = rng.below(film.frames.len() as u64) as usize;
        let mut did = Vec::new();
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let now = &film.frames[at];
            MAPS.with(|m| m.set(now.dir.as_ref().map_or(0, |d| d.map.version)));
            let w = restored_with(small(), 7, now, &[]);
            let mut left: Vec<&str> = Vec::new();
            for who in ["kv/m.0", "kv/m.1", "kv/m.2", KEEPER, "directory"] {
                for _ in 0..rng.below(3) {
                    left.push(who);
                }
            }
            let mut writes = 0;
            // The moments of this very history, from its first restore on.
            let mut own: Vec<Frame> = Vec::new();
            let after = set("AFTER");
            while !left.is_empty() {
                let who = left.swap_remove(rng.below(left.len() as u64) as usize);
                if deletes && rng.chance(0.25) && [KEEPER, "directory"].contains(&who) {
                    did.push(format!("{who} deleted"));
                    deleted(&w, who);
                } else {
                    // A moment that was: the live one is the last of the film.
                    let then = if after && !own.is_empty() && rng.chance(0.6) {
                        let t = rng.below(own.len() as u64) as usize;
                        did.push(format!("{who} to its own moment {t}"));
                        &own[t]
                    } else {
                        let t = rng.below(at as u64 + 1) as usize;
                        did.push(format!("{who} to {t}"));
                        &film.frames[t]
                    };
                    match who {
                        "directory" => w.dir_back(&then.dir),
                        who => w.put_back(who, &then.buckets[who]),
                    }
                }
                own.push(w.frame());
                w.never_two("a restore");
                let events = [0, 0, 1, 3, 12, 60][rng.below(6) as usize];
                did.push(format!("{events} events"));
                for _ in 0..events {
                    runs_all(&w, 1);
                    if after && own.len() < 60 {
                        own.push(w.frame());
                    }
                }
                if rng.chance(0.3) {
                    let k = &film.keys[rng.below(film.keys.len() as u64) as usize];
                    let to = format!("kv/m.{}", rng.below(3));
                    writes += 1;
                    let s = put_at(&w, &to, k, format!("late{writes}").as_bytes());
                    did.push(format!("a write to {to}: {s}"));
                }
                own.push(w.frame());
                if rng.chance(0.3) {
                    let end = repair_and_lift(&w);
                    w.set_hold(None);
                    did.push(format!(
                        "a repair: {}",
                        end.chars().take(40).collect::<String>()
                    ));
                }
            }
            runs_all(&w, 100);
            // What each shard has now is not lost by what follows.
            let rows = Ledger::facts(&w);
            let mut end = repair_and_lift(&w);
            // An operator who is told that the plan was for another one, or that a
            // number is too low, runs it again.
            for _ in 0..2 {
                if end.starts_with("ok") {
                    break;
                }
                end = repair_and_lift(&w);
            }
            let after = Ledger::facts(&w);
            // A copy has the same row on two shards, and a later one of a key
            // takes the place of an earlier: a key gone everywhere is lost.
            let keys = |f: &BTreeSet<Fact>| f.iter().map(|f| f.0.clone()).collect::<BTreeSet<_>>();
            if !keys(&rows).is_subset(&keys(&after)) {
                return Err("LOST a key".to_owned());
            }
            ended_well(&w, &end)
        }));
        let k = r
            .unwrap_or_else(|e| Err(told(e)))
            .unwrap_or_else(|e| format!("BAD {e}"));
        if k.contains("BAD") {
            eprintln!("NOW seed {seed}, live {at}: {k}: {did:?}");
        }
        out.entry(k)
            .or_insert((0, format!("seed {seed}, live {at}: {did:?}")))
            .0 += 1;
    }
    for (k, (c, at)) in &out {
        eprintln!("ANY {c} x {k} (first: {at})");
    }
    assert!(!out.keys().any(|k| k.contains("BAD")));
}

fn seen_of(w: &World, n: &str) -> u64 {
    change::meta(&mut w.ctx(n, true)).unwrap().0
}
fn start_at(w: &World, lo: u64, hi: Option<u64>, kind: Kind) -> Result<(u16, Vec<u8>), String> {
    let mut b = Writer::default();
    change::Ask { lo, hi, kind }.encode(&mut b);
    let who = w.map().lookup(lo).unwrap().target.clone();
    w.deliver(DRIVER, &who, "start", &b.finish())
}
/// The keeper alone deleted, and set up again by the app's next start: it has
/// counted nothing, and the map has lived.
#[test]
fn a_new_keeper_over_a_map_that_lived_gives_no_old_number() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Back);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    let known = ["kv/m.0", "kv/m.1"]
        .map(|n| seen_of(&w, n))
        .into_iter()
        .max()
        .unwrap();
    assert!(known > 0);
    deleted(&w, KEEPER);
    let split = Kind::Split { at: HALF };
    let _ = start_at(&w, 0, None, split);
    runs_all(&w, 100);
    let grant = |w: &World| {
        let q =
            "SELECT op FROM wasmkeep_shard_grants WHERE op IS NOT NULL ORDER BY seq DESC LIMIT 1";
        let rows = w.ctx(KEEPER, true).query(q, &[]).unwrap();
        node::int(rows.first().and_then(|r| r.first()))
    };
    assert!(
        grant(&w).is_none_or(|op| op > known),
        "change {:?} was given before: the shards know {known}",
        grant(&w)
    );
    assert!(repair_and_lift(&w).starts_with("ok"));
    let _ = start_at(&w, 0, None, Kind::Split { at: HALF });
    runs_all(&w, 300);
    assert!(grant(&w).is_some_and(|op| op > known) && all_served(&w));
}
/// A number that everybody who knew it was put back from: the merge of a range,
/// asked again in the new history, and then its target put back to when it had
/// opened the merge of the old one. Whose rows does it serve?
///
/// At this size it catches: a repair gives a number that was given before.
#[test]
fn a_number_of_the_past_opens_no_old_copy() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Back);
    let last = film.frames.last().unwrap();
    let opened = at(&film, "kv/m.0", 2, Step::Open)[0];
    let quiet = film
        .quiet
        .iter()
        .map(|t| &film.frames[*t])
        .rfind(|f| f.dir.as_ref().is_some_and(|d| d.map.version == 2))
        .unwrap();
    let mut met = 0;
    let (parts, part) = part_of(5);
    for events in (1..40).filter(|e| e % parts == part) {
        MAPS.with(|m| m.set(3));
        let w = restored_with(small(), 7, last, &[]);
        for who in ["kv/m.0", "kv/m.1", KEEPER] {
            w.put_back(who, &quiet.buckets[who]);
        }
        w.dir_back(&quiet.dir);
        assert!(repair_and_lift(&w).starts_with("ok"));
        let k = &film.keys[0];
        assert_eq!(put_at(&w, "kv/m.1", k, b"of the new history"), 200);
        w.ctx("kv/m.1", true).flush().unwrap();
        let keep = directory::Keep::Left;
        assert_eq!(
            start_at(&w, HALF, None, Kind::Merge { keep }).unwrap().0,
            200
        );
        // The source never hears that its target has opened.
        let deaf: Script = Box::new(|_, _, op, _| {
            if op == "open" {
                Fate::LostAfter
            } else {
                Fate::Deliver
            }
        });
        faults_off_but(&w, deaf);
        runs_all(&w, events);
        w.faults(false);
        w.f.borrow_mut().script = None;
        // The source holds its rows still.
        let holds = value_at(&w, "kv/m.1", k).is_some_and(|v| v.1 == b"of the new history");
        let fenced = w
            .change_row("kv/m.1")
            .is_some_and(|c| matches!(c.step, Step::Closed | Step::Sealed | Step::Committed));
        if !holds || !fenced {
            continue;
        }
        met += 1;
        w.put_back("kv/m.0", &opened.buckets["kv/m.0"]);
        runs_all(&w, 300);
        let end = repair_and_lift(&w);
        let to = w.map().lookup(directory::point(k)).unwrap().target.clone();
        let has = value_at(&w, &to, k).map(|v| v.1);
        assert!(
            !end.starts_with("ok") || has.as_deref() == Some(b"of the new history"),
            "after {events} events {end}: {to} serves {:?}",
            has.map(|v| String::from_utf8_lossy(&v).into_owned())
        );
    }
    assert!(met > 0);
}
/// A change asked at version 2 of the map, and a map of the same version 2 from
/// another history, in which a third shard has the range: the commit is not made
/// there.
#[test]
fn a_change_is_not_made_in_another_map_of_the_same_version() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Third);
    let mut met = 0;
    for step in [Step::Copying, Step::Closed, Step::Sealed] {
        for asked in at(&film, "kv/m.1", 2, step) {
            let w = restored_with(small(), 7, asked, &[]);
            let mut other = asked.dir.clone().unwrap();
            if other.map.version != 2 {
                continue;
            }
            met += 1;
            other.map.entries[1].target = "kv/m.3".into();
            *w.dir.borrow_mut() = Some(other.clone());
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runs_all(&w, 200)));
            // The version moves on where the source has its change shut out.
            assert_eq!(
                w.map().entries,
                other.map.entries,
                "at {step:?}: a range of a third shard was given away"
            );
        }
    }
    assert!(met > 2);
}
/// Rows aside that an operator looked at, and the shard, or the one that serves
/// the range, put back since: nothing is deleted.
#[test]
fn a_drop_is_for_the_rows_that_were_read() {
    use crate::shard::auto::{AsideHow, encode_aside, servers};
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    // Shard 0 back to before the split: its old rows go aside.
    let w = restored_with(small(), 7, last, &[("kv/m.0", &film.frames[0])]);
    runs_all(&w, 50);
    w.set_hold(Some("m"));
    let read = w.report(Some(SHARDS - 1));
    let view = read.shards[0].clone().unwrap();
    let r = view
        .ranges
        .iter()
        .find(|r| r.state == State::Aside)
        .expect("rows aside");
    let how = AsideHow::Drop {
        rows: r.rows.unwrap(),
        of: view.incarnation.clone().unwrap(),
    };
    let body = encode_aside(r.lo, r.hi, &how, 1, &servers(&read, 0, r.lo, r.hi));
    let rows = w.held_by("kv/m.0").len();
    for who in ["kv/m.0", "kv/m.1"] {
        w.actors[KEEPER].borrow_mut().alarm = None;
        let copy = w.bucket_of(who);
        w.put_back(who, &copy);
        let said = w.deliver(DRIVER, "kv/m.0", "aside", &body).unwrap();
        assert_eq!(
            said.0,
            409,
            "{who} put back: {}",
            String::from_utf8_lossy(&said.1)
        );
        assert_eq!(w.held_by("kv/m.0").len(), rows);
        if who == "kv/m.0" {
            // The other case alone: this shard as it was read.
            w.actors[who].borrow_mut().restores -= 1;
            let mut db = w.ctx(who, true);
            db.exec("DELETE FROM wasmkeep_shard_life", &[]).unwrap();
        }
    }
}

/// What the list tells an operator, key by key: the directory put back to before a
/// split, whose target has written a key again since, and a client deleted one.
#[test]
fn the_list_says_which_keys() {
    use crate::shard::newer::{How, list};
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    // The source to before the split: it has its old rows, and one goes.
    let back = &film.frames[0];
    let w = restored_with(small(), 7, last, &[("kv/m.0", back), ("directory", back)]);
    let (written, gone) = (&film.keys[1], &film.keys[2]);
    assert_eq!(put_at(&w, "kv/m.1", written, b"since the split"), 200);
    w.set_hold(Some("m"));
    let _ = crate::shard::model::repairs::repair_first(&w);
    w.deletes.borrow_mut().insert(gone.clone(), 1_000);
    {
        let mut a = w.actors["kv/m.0"].borrow_mut();
        a.owes.clear();
        let n = a
            .conn
            .execute("DELETE FROM wasmkeep_shard_kv WHERE key = ?1", [gone]);
        assert_eq!(n.unwrap(), 1);
    }
    let report = w.report(Some(1));
    let got = list(
        &Names::new("kv", "m"),
        &report,
        Some(&[]),
        (&[], w.now.get()),
        &mut |to, op, body| {
            let r = w.deliver(DRIVER, to, op, &body).unwrap();
            assert_eq!(r.0, 200, "{}", String::from_utf8_lossy(&r.1));
            Ok(r.1)
        },
    )
    .unwrap();
    assert_eq!(got.len(), 1, "{got:?}");
    let (l, here, there) = (&got[0], w.held_by("kv/m.1"), w.held_by("kv/m.0"));
    eprintln!("LIST {l}");
    assert_eq!((l.shard, l.named), (1, 0));
    assert_eq!(
        l.of.as_deref(),
        report.shards[1].as_ref().unwrap().incarnation.as_deref()
    );
    // The truth, from the two databases.
    let mut truth = BTreeMap::new();
    for (k, (v, value)) in &here {
        let how = match there.get(k) {
            None => How::Gone,
            Some((t, x)) if t < v && x != value => How::Older,
            Some((t, x)) if t == v && x != value => How::Other,
            _ => continue,
        };
        truth.insert(k.clone(), (how, *v, there.get(k).map(|t| t.0)));
    }
    let said: BTreeMap<_, _> = l
        .keys
        .iter()
        .map(|k| (k.key.clone(), (k.how, k.here, k.there)))
        .collect();
    assert_eq!(said, truth);
    assert_eq!(said[gone].0, How::Gone);
    assert_eq!(said[written].0, How::Older);
    assert_eq!((l.gone + l.older + l.other) as usize, truth.len());
    assert!(
        l.keys[0].how != How::Gone,
        "the ones that a delete explains come last"
    );
}

fn unconfirmed(w: &World) -> bool {
    w.report(Some(SHARDS - 1)).keeper.unwrap().unconfirmed
}
/// A map in which every change was cancelled looks like a new one: version 1, one
/// entry. A keeper set up again over it is told by shard 0.
#[test]
fn a_map_whose_changes_were_all_cancelled_has_lived() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let mut r = Run::new(700, small());
    faults_off_but(&r.w, Box::new(|_, _, _, _| Fate::Deliver));
    let source = r.start(0, Kind::Split { at: HALF }).unwrap();
    assert!((0..50).any(|_| {
        r.go(1, 0);
        r.w.change_row(&source).is_some_and(|c| c.op.is_some())
    }));
    assert_eq!(r.cancel(&source).0, 200);
    r.go(5_000, 0);
    assert!(r.w.quiescent() && r.w.map().version == 1 && seen_of(&r.w, &source) > 0);
    r.w.faults(false);
    deleted(&r.w, KEEPER);
    assert!(unconfirmed(&r.w), "trusted, and it counts from 1 again");
    assert!(repair_and_lift(&r.w).starts_with("ok"));
    assert!(!unconfirmed(&r.w) && all_served(&r.w));
    // And a map that is new is one.
    let new = Run::new(701, small());
    deleted(&new.w, KEEPER);
    assert!(!unconfirmed(&new.w));
}
/// What a caller of an SDK before 0.19 sends, and what one of this SDK sends once
/// it has asked the first shard.
fn setup_body(lived: Option<u64>) -> Vec<u8> {
    let mut b = Writer::default();
    b.u64(8).bytes(b"directory");
    if let Some(lived) = lived {
        b.u64(lived);
    }
    b.finish()
}
fn has_keeper(w: &World) -> bool {
    let q = "SELECT 1 FROM wasmkeep_shard_keeper WHERE id = 1";
    !w.ctx(KEEPER, true).query(q, &[]).unwrap().is_empty()
}
/// A world in which nobody has set the map up yet.
fn not_set_up() -> World {
    let w = World::new(small(), 702);
    assert!(!has_keeper(&w));
    w
}
/// The four calls that set a map up, by one caller: asked with nothing, refused,
/// the first shard asked, and asked again with its answer.
#[test]
fn a_keeper_over_a_map_that_looks_new_is_set_up_only_with_the_first_shards_word() {
    let w = not_set_up();
    // An older caller: told what to do, and nothing is stored in the keeper.
    for _ in 0..2 {
        let r = w
            .deliver(DRIVER, KEEPER, "setup", &setup_body(None))
            .unwrap();
        assert_eq!(r.0, 409);
        assert!(r.1.starts_with(b"ask the first shard whether the map has lived"));
        assert!(!has_keeper(&w) && w.map().version == 1);
    }
    for other in [2, u64::MAX] {
        let r = w.deliver(DRIVER, KEEPER, "setup", &setup_body(Some(other)));
        assert_eq!(r.unwrap().0, 409, "{other} is no answer");
        assert!(!has_keeper(&w));
    }
    // One of this SDK, whichever of the steps an earlier caller died after.
    assert_eq!(w.set_up(), Ok(1));
    assert!(has_keeper(&w) && !unconfirmed(&w));
}
/// A caller dies after each of its calls; the next one ends.
#[test]
fn a_setup_whose_caller_died_between_its_steps_ends_at_the_next() {
    for steps in 0..=3 {
        let w = not_set_up();
        let mut left = steps;
        let r = crate::shard::set_up(&Names::new("kv", "m"), 8, |to, op, body| {
            if left == 0 {
                return Err(Error::Call("the caller is dead".into()));
            }
            left -= 1;
            w.deliver(DRIVER, to, op, &body).map_err(Error::Call)
        });
        assert_eq!(r.is_ok(), steps == 3, "{steps}: {r:?}");
        assert_eq!(w.set_up(), Ok(1), "after {steps} calls");
        assert!(has_keeper(&w) && !unconfirmed(&w), "after {steps} calls");
        assert_eq!(w.map().version, 1);
    }
}
/// Two callers at once, their calls in every order.
#[test]
fn two_setups_at_once_make_one_confirmed_keeper() {
    let mut orders = 0;
    // Bit n: whose call is the n-th of six.
    for order in (0u32..64).filter(|o| o.count_ones() == 3) {
        let w = not_set_up();
        let mut said = [None, None];
        let mut step = [0, 0];
        for n in 0..6 {
            let who = usize::from(order >> n & 1 != 0);
            let lived = said[who];
            let r = match step[who] {
                0 => w.deliver(DRIVER, KEEPER, "setup", &setup_body(None)),
                1 => w.deliver(DRIVER, &shard(0), "lived", &[]),
                _ => w.deliver(DRIVER, KEEPER, "setup", &setup_body(lived)),
            }
            .unwrap();
            // The other one may have set it up already: then nothing is asked.
            step[who] = match (step[who], r.0) {
                (0, 409) => 1,
                (1, 200) => {
                    said[who] = Reader::new(&r.1).u64();
                    2
                }
                (_, 200) => 0,
                other => panic!("{order:b} at {n}: {other:?}"),
            };
        }
        assert!(has_keeper(&w) && !unconfirmed(&w), "{order:b}");
        assert_eq!((w.map().version, w.map().entries.len()), (1, 1));
        orders += 1;
    }
    assert_eq!(orders, 20);
}
/// Set up again, a map that lives asks nobody and changes nothing. With its
/// keeper deleted, the new one is not confirmed.
#[test]
fn a_setup_of_a_map_that_lives_asks_nobody() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Back);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    let (map, before) = (w.map(), w.bucket_of(KEEPER));
    let names = Names::new("kv", "m");
    let set_up = |w: &World| {
        let mut calls = Vec::new();
        let r = crate::shard::set_up(&names, 8, |to, op, body| {
            calls.push(format!("{op} {to}"));
            w.deliver(DRIVER, to, op, &body).map_err(Error::Call)
        });
        (r, calls)
    };
    let once = vec![format!("setup {KEEPER}")];
    assert_eq!(set_up(&w), (Ok(map.entries.len() as u64), once.clone()));
    assert_eq!((w.map(), w.bucket_of(KEEPER)), (map.clone(), before));
    assert!(!unconfirmed(&w));
    // It sees by the map that this one has lived.
    let empty = World::new(small(), 1).bucket_of(KEEPER);
    w.put_back(KEEPER, &empty);
    assert_eq!(set_up(&w).1, once);
    assert!(has_keeper(&w) && unconfirmed(&w));
}
/// The keeper is put back to before the map was set up, or deleted, and nothing else
/// is wrong: `check` is not clean, and what the advice says ends clean, with the map
/// as it was. A map that nobody has set up reads as before.
#[test]
fn a_keeper_without_its_map_is_told_and_made_again() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Back);
    let last = film.frames.last().unwrap();
    let names = Names::new("kv", "m");
    let lines = |r: &Report| r.lines.iter().map(ToString::to_string).collect::<Vec<_>>();
    for gone in [false, true] {
        let w = restored_with(small(), 7, last, &[]);
        let map = w.map();
        let empty = World::new(small(), 1).bucket_of(KEEPER);
        w.put_back(KEEPER, &empty);
        if gone {
            // Another life of that name, never put back.
            let mut a = w.actors[KEEPER].borrow_mut();
            a.scope += 1;
            a.restores = 0;
        }
        w.set_hold(Some("m"));
        let report = w.report(Some(SHARDS - 1));
        assert_eq!(lines(&report), ["unconfirmed"], "deleted: {gone}");
        let advice = crate::shard::advice::advice(&names, &report);
        let next = "Next: Admin::setup(1), which makes it again and leaves the map as it is, \
                    then Admin::repair(5).";
        assert!(
            advice.last().is_some_and(|a| a.ends_with(next)),
            "{advice:?}"
        );
        assert!(crate::shard::model::repairs::repair_once(&w).is_err());
        let made = crate::shard::set_up(&names, 1, |to, op, body| {
            w.deliver(DRIVER, to, op, &body).map_err(Error::Call)
        });
        assert_eq!(made, Ok(map.entries.len() as u64));
        let end = crate::shard::model::repairs::repair_once(&w);
        assert!(end.as_ref().is_ok_and(Report::clean), "{end:?}");
        assert_eq!(lines(&w.report(Some(SHARDS - 1))), [""; 0]);
        assert_eq!(w.map(), map);
    }
    let w = not_set_up();
    let status = w.deliver(DRIVER, KEEPER, "status", &crate::shard::keeper::asks_all());
    let keeper = crate::shard::keeper::KeeperStatus::decode(&status.unwrap().1).unwrap();
    let new = crate::shard::restore::analyze(&names, Some(0), &[None], Some(&keeper), None);
    let new: Vec<_> = new.iter().map(ToString::to_string).collect();
    assert_eq!(new, ["no-map", "silent 0", "none 0-max"]);
}
/// A list that was accepted is not shown again, until one of its two shards is
/// put back.
#[test]
fn a_list_is_accepted_once() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let (last, back) = (film.frames.last().unwrap(), &film.frames[0]);
    let w = restored_with(small(), 7, last, &[("kv/m.0", back), ("directory", back)]);
    let stops = |w: &World| {
        w.set_hold(Some("m"));
        crate::shard::model::repairs::stops_for(w)
    };
    assert_eq!(
        stops(&w),
        1,
        "the split's target has rows that the map leaves behind"
    );
    assert_eq!(stops(&w), 0, "accepted, and shown again");
    assert_eq!(stops(&w), 0);
    let copy = w.bucket_of("kv/m.1");
    w.put_back("kv/m.1", &copy);
    assert_eq!(stops(&w), 1, "another incarnation, and nobody was told");
    let copy = w.bucket_of("kv/m.0");
    w.put_back("kv/m.0", &copy);
    assert_eq!(
        stops(&w),
        1,
        "the map's shard put back, and nobody was told"
    );
}
/// What was accepted holds for those rows. The hold is lifted and set again, and a
/// client has written meanwhile, on either side: the list is shown again.
#[test]
fn rows_written_between_two_holds_are_not_accepted_yet() {
    use super::repairs::{listed, repaired_with};
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let (last, back) = (film.frames.last().unwrap(), &film.frames[0]);
    let w = restored_with(small(), 7, last, &[("kv/m.0", back), ("directory", back)]);
    let write = |who: &str, key: &[u8], value: &[u8]| {
        w.set_hold(None);
        assert_eq!(put_at(&w, who, key, value), 200);
        w.set_hold(Some("m"));
    };
    w.set_hold(Some("m"));
    let first = listed(&w, &[]).expect("rows that the map leaves behind");
    // The split's target serves that range still, and takes a write in it.
    write("kv/m.1", &film.keys[1], b"after the list");
    let second = listed(&w, &first).expect("nobody has seen that row");
    assert!(first[0].of == second[0].of && first[0].latest < second[0].latest);
    assert!(second[0].keys.iter().any(|k| k.key == film.keys[1]));
    repaired_with(&w, &second);
    assert_eq!(listed(&w, &[]), None, "the keeper has it");
    // Now the map's shard serves it. The same key again: the rows aside are the
    // same, but what they stand beside is not.
    write("kv/m.0", &film.keys[1], b"and served");
    assert!(listed(&w, &[]).is_some(), "accepted beside another row");
}
/// Sessions: rows on both sides that expire, one each second, while an operator reads
/// the list. What is accepted is compared for the moment that it was read at.
#[test]
fn a_list_with_rows_that_expire_can_be_accepted() {
    use super::repairs::{listed, repaired_with};
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let (last, back) = (film.frames.last().unwrap(), &film.frames[0]);
    let w = restored_with(small(), 7, last, &[("kv/m.0", back), ("directory", back)]);
    let mut n = 0;
    for key in film.keys.iter().take(20) {
        let options = crate::kv::PutOptions {
            ttl_ms: Some(1_000 * (n + 1)),
            ..Default::default()
        };
        let value = format!("session {n}").into_bytes();
        let put = KeyOp::Put { value, options };
        n += u64::from(w.client("kv/m.1", key, put).is_ok_and(|r| r.0 == 200));
    }
    assert!(n > 5, "{n}");
    w.set_hold(Some("m"));
    let first = listed(&w, &[]).unwrap();
    let count = |l: &[crate::shard::Newer]| l.iter().map(|n| n.gone + n.older + n.other).sum();
    let all: u64 = count(&first);
    for second in 1..=3 {
        w.now.set(w.now.get() + 1_000);
        let now = listed(&w, &[]).unwrap();
        assert_eq!(count(&now), all - second, "one has expired");
        assert_eq!(listed(&w, &first), None, "and the list holds");
    }
    // A row written since is another list all the same, with or without an expiry.
    w.set_hold(None);
    assert_eq!(put_at(&w, "kv/m.1", &film.keys[1], b"after the list"), 200);
    w.set_hold(Some("m"));
    let second = listed(&w, &first).expect("a row that nobody has seen");
    assert_eq!(second[0].at, w.now.get(), "as it is now");
    repaired_with(&w, &second);
    w.now.set(w.now.get() + 5_000);
    assert_eq!(listed(&w, &[]), None, "the keeper has it, and its moment");
}
/// A keeper that has the list of 0.19 only: of which shards, not of which rows.
#[test]
fn a_list_that_0_19_kept_is_asked_for_again() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let (last, back) = (film.frames.last().unwrap(), &film.frames[0]);
    let w = restored_with(small(), 7, last, &[("kv/m.0", back), ("directory", back)]);
    let r = w.report(Some(1));
    let of = |n: usize| r.shards[n].as_ref().unwrap().incarnation.clone().unwrap();
    let mut old = Writer::default();
    old.u64(1).u64(1).bytes(of(1).as_bytes()).u64(HALF).u64(0);
    old.u64(0).bytes(of(0).as_bytes());
    w.ctx(KEEPER, true)
        .exec(
            "INSERT INTO wasmkeep_shard_accepted (id, list) VALUES (1, ?1)",
            &[Value::Blob(old.finish())],
        )
        .unwrap();
    w.set_hold(Some("m"));
    assert_eq!(crate::shard::model::repairs::stops_for(&w), 1);
    assert_eq!(crate::shard::model::repairs::stops_for(&w), 0);
}
/// A merge is running, its source fenced, and the directory and the shard that
/// receives are put back to before the split. The operator is shown the source's rows,
/// does not accept them, and lifts the hold: nobody serves the old rows then, since the
/// repair had taken no step. In 0.19.0 and 0.19.1 it had confirmed the keeper first.
#[test]
fn an_operator_who_stops_at_the_list_has_no_old_rows_served() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::Back);
    let before = &film.frames[0];
    let at = |f: &Frame| {
        let row = restored_with(small(), 7, f, &[]).change_row("kv/m.1")?;
        (row.side == change::Side::Source).then_some(row.step)
    };
    // Sealed, the plan that follows is refused: the target serves again, and has never
    // heard of the change.
    for (step, keeper) in [Step::Closed, Step::Sealed]
        .into_iter()
        .flat_map(|s| [(s, false), (s, true)])
    {
        let now = film.frames.iter().find(|f| at(f) == Some(step)).unwrap();
        let mut back = vec![("kv/m.0", before), ("directory", before)];
        back.extend(keeper.then_some((KEEPER, before)));
        let w = restored_with(small(), 7, now, &back);
        w.set_hold(Some("m"));
        let mut io = super::repairs::io_of(&w);
        let r = crate::shard::repair::run(&Names::new("kv", "m"), &mut io, &[]);
        let steps = io.steps.clone();
        w.set_hold(None);
        runs_all(&w, 60);
        let (here, there) = (w.held_by("kv/m.0"), w.held_by("kv/m.1"));
        let old = there.iter().filter(|(k, (version, _))| {
            let read = asked(&w, "kv/m.0", k, KeyOp::Get);
            read.is_ok_and(|r| r.0 == 200) && here.get(*k).is_some_and(|h| h.0 < *version)
        });
        let old: Vec<_> = old.map(|(k, _)| String::from_utf8_lossy(k)).collect();
        let context = format!("{step:?}, keeper back {keeper}, {steps:?}");
        assert!(old.is_empty(), "read old, {context}: {old:?}");
        let Err(Error::Newer(list, _)) = r else {
            panic!("no list, {context}: {r:?}")
        };
        assert_eq!((list[0].shard, list[0].named), (1, 0), "{context}");
        assert!(steps.is_empty(), "{context}");
        // The list accepted, the repair goes on as ever.
        let end = repair_and_lift(&w);
        if step == Step::Closed {
            assert!(end.starts_with("ok") && all_served(&w), "{context}: {end}");
        }
    }
}
/// A split is over, and both its shards are put back to before it: the source has every
/// row, and the map names the target, which has none. An operator who stops at the list
/// has nobody read those keys as absent.
#[test]
fn an_operator_who_stops_at_the_list_has_no_key_read_as_absent() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let (last, before) = (film.frames.last().unwrap(), &film.frames[0]);
    let back = [("kv/m.0", before), ("kv/m.1", before)];
    let w = restored_with(small(), 7, last, &back);
    w.put_back(KEEPER, &last.buckets[KEEPER]);
    w.set_hold(Some("m"));
    let mut io = super::repairs::io_of(&w);
    let r = crate::shard::repair::run(&Names::new("kv", "m"), &mut io, &[]);
    let steps = io.steps.clone();
    w.set_hold(None);
    runs_all(&w, 60);
    let has = w.held_by("kv/m.0");
    let absent = has.keys().filter(|k| {
        let read = asked(&w, "kv/m.1", k, KeyOp::Get);
        directory::point(k) >= HALF && read.is_ok_and(|r| r.0 == 404)
    });
    assert_eq!(absent.count(), 0, "read as absent, {steps:?}");
    assert!(matches!(r, Err(Error::Newer(..))), "{steps:?}: {r:?}");
    assert!(steps.is_empty(), "{steps:?}");
}
/// A repair is cut off right after it has confirmed the keeper, which keeps no list, and
/// the next call has none in hand: it does not know that an operator has accepted a
/// difference. No commit writes the source's rows over newer ones of its target all the
/// same, so nothing that was on the list is deleted.
#[test]
fn a_commit_without_the_list_deletes_nothing_that_was_on_it() {
    use super::repairs::{KEEPS_NOTHING, STEPS, repair_once};
    WHOLE.with_borrow_mut(|w| *w = None);
    KEEPS_NOTHING.with(|k| k.set(true));
    let (parts, part) = part_of(97);
    let (mut commits, mut lost, mut met) = (0, BTreeMap::new(), 0);
    for (second, seed) in [(Second::Back, 700), (Second::None, 701)] {
        let film = film(seed, second);
        for (now, frame) in film.frames.iter().enumerate() {
            let live = restored_with(small(), seed, frame, &[]);
            let source = |n: u64| live.change_row(&shard(n)).is_some_and(|c| c.op.is_some());
            if !source(0) && !source(1) {
                continue;
            }
            for (then, mask) in (0..now)
                .step_by(5)
                .flat_map(|t| (4..16u32).map(move |m| (t, m)))
            {
                met += 1;
                if met % parts != part {
                    continue;
                }
                let who = ["kv/m.0", "kv/m.1", KEEPER, "directory"];
                let back: Vec<_> = who
                    .into_iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, w)| (w, &film.frames[then]))
                    .collect();
                let world = || restored_with(small(), seed, frame, &back);
                let w = world();
                let _ = repair_once(&w);
                let steps = STEPS.with_borrow(Clone::clone);
                let raised = steps.iter().position(|s| s.starts_with("raise"));
                let Some(raised) = raised else { continue };
                let w = world();
                let told: Vec<_> = w.beside_the_map();
                let rows = |w: &World| {
                    let all = (0..SHARDS).flat_map(|n| w.held_by(&shard(n)));
                    all.map(|(k, (_, v))| (k, v)).collect::<BTreeSet<_>>()
                };
                let before: BTreeSet<_> = told
                    .iter()
                    .map(|(n, _, k, _)| (k.clone(), w.held_by(&shard(*n))[k].1.clone()))
                    .collect();
                CUT.with(|c| c.set(raised + 1));
                let _ = repair_once(&w);
                CUT.with(|c| c.set(0));
                let mut io = super::repairs::io_of(&w);
                let _ = crate::shard::repair::run(&Names::new("kv", "m"), &mut io, &[]);
                commits += u32::from(io.steps.iter().any(|s| s.contains("committed")));
                w.set_hold(None);
                runs_all(&w, 80);
                let gone: Vec<_> = before.difference(&rows(&w)).cloned().collect();
                if !gone.is_empty() {
                    let context = format!(
                        "seed {seed} now {now} then {then} {mask:04b} {:?}",
                        io.steps
                    );
                    lost.insert(context, gone.len());
                }
            }
        }
    }
    KEEPS_NOTHING.with(|k| k.set(false));
    eprintln!("COMMITS {commits}, lost in {}", lost.len());
    assert!(commits > 0);
    assert!(lost.is_empty(), "{lost:#?}");
}
/// A split at each moment up to its commit, which its target has not heard of: its call to
/// open is lost. Clients make a key at each of them, until the fence. Everything is in the
/// bucket at each of them.
fn committed_unheard() -> Vec<Frame> {
    committed(Fate::LostBefore)
}
/// Or (`Fate::LostAfter`) the target has opened, and its source does not know it.
fn committed(open: Fate) -> Vec<Frame> {
    let mut r = Run::new(700, small());
    let deaf: Script = Box::new(move |_, _, op, _| match op {
        "open" => open,
        _ => Fate::Deliver,
    });
    faults_off_but(&r.w, deaf);
    let mut frames = vec![r.w.frame()];
    r.start(0, Kind::Split { at: HALF }).unwrap();
    let mut fresh = (0..).map(|n| format!("fresh{n}").into_bytes());
    for _ in 0..200 {
        let key = fresh.find(|k| directory::point(k) >= HALF).unwrap();
        let step = r.w.change_row(&shard(0)).map(|c| c.step);
        if !matches!(step, Some(Step::Closed | Step::Sealed | Step::Committed)) {
            let put = KeyOp::Put {
                value: b"made meanwhile".to_vec(),
                options: crate::kv::PutOptions::default(),
            };
            assert_eq!(r.w.client(&shard(0), &key, put).unwrap().0, 200);
        }
        r.go(1, 0);
        for a in [&*shard(0), &*shard(1), KEEPER] {
            r.w.ctx(a, true).flush().unwrap();
        }
        frames.push(r.w.frame());
        let row = r.w.change_row(&shard(0));
        if row.is_some_and(|c| c.step == Step::Committed) {
            return frames;
        }
    }
    panic!("never committed")
}
/// The map names a split's target, which is put back to a moment of its copy, and the
/// keeper too, or not. The source has every row still, the newest ones: the commit brings
/// them. It does not set them aside because the target lacks some, and nobody would serve.
#[test]
fn a_target_that_only_lacks_rows_gets_them() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = committed_unheard();
    let (now, mut half, mut some) = (frames.last().unwrap(), 0, Cases::new());
    let all = frames.iter().flat_map(|f| [(f, false), (f, true)]);
    for (then, keeper) in all.filter(|_| some.take()) {
        let mut back = vec![("kv/m.1", then)];
        back.extend(keeper.then_some((KEEPER, &frames[0])));
        let w = restored_with(small(), 7, now, &back);
        let had = w.held_by("kv/m.1").len();
        half += u32::from(had > 0);
        let all: Vec<_> = w.held_by("kv/m.0").into_keys().collect();
        let r = super::repairs::repair_once(&w).unwrap();
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let context = format!("{had} rows, keeper back {keeper}: {lines:?} after {steps:?}");
        assert!(
            !steps.iter().any(|s| s.contains("forget-aside")),
            "{context}"
        );
        // What it has of a half copy is in the way, and the operator's to clear.
        if lines.iter().any(|l| l.starts_with("blocked 1")) {
            let has = w.held_by("kv/m.0");
            assert!(
                had > 0 && all.iter().all(|k| has.contains_key(k)),
                "{context}"
            );
        } else {
            w.set_hold(None);
            runs_all(&w, 60);
            assert!(all_served(&w), "{context}");
        }
    }
    assert!(half > 2);
}
/// A map in full run, not held, with rows aside that an operator has accepted. A client
/// writes one of those keys, so the list is another one at each `repair`, and by the time
/// that it is accepted it is another again. Without the hold it is information: the repair
/// ends, says that the map is not held, and names the range.
#[test]
fn a_repair_of_a_map_that_is_not_held_asks_for_nothing() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let names = Names::new("kv", "m");
    let (last, back) = (film.frames.last().unwrap(), &film.frames[0]);
    let w = restored_with(small(), 7, last, &[("kv/m.0", back), ("directory", back)]);
    assert!(super::repairs::repair_once(&w).unwrap().clean());
    w.set_hold(None);
    runs_all(&w, 60);
    let mut accepted = Vec::new();
    for n in 0..3 {
        writes(&w, "kv/m.0", &film.keys[1], &format!("later {n}"));
        let mut io = super::repairs::io_of(&w);
        let r = crate::shard::repair::run(&names, &mut io, &accepted);
        if let Err(Error::Newer(list, _)) = &r {
            accepted.clone_from(list);
        }
        let r = r.unwrap_or_else(|e| panic!("asked, the {n}. time: {e}"));
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        assert!(r.clean() && io.steps.is_empty(), "{lines:?} {:?}", io.steps);
        for part in ["not-held 0", "left-behind 1 8000000000000000-max 0 "] {
            assert!(
                lines.iter().any(|l| l.starts_with(part)),
                "{part}: {lines:?}"
            );
        }
    }
    // The comparison finds no answer, as when its shard still uploads: the report says
    // that nothing was compared, and is one.
    super::repairs::UPLOADS.with(|u| u.set(true));
    let mut io = super::repairs::io_of(&w);
    let r = crate::shard::repair::run(&names, &mut io, &[]).unwrap();
    let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
    let has = |part: &str| lines.iter().any(|l| l.starts_with(part));
    assert!(has("not-compared 1 8000000000000000-max 0"), "{lines:?}");
    assert!(r.clean() && !has("left-behind"), "{lines:?}");
    super::repairs::UPLOADS.with(|u| u.set(false));
    // Held, it asks, and the answer holds.
    w.set_hold(Some("m"));
    let again = super::repairs::listed(&w, &[]).expect("rows that nobody has seen");
    super::repairs::repaired_with(&w, &again);
    assert_eq!(super::repairs::listed(&w, &[]), None);
}
/// A client reads a key's version, and writes with it later. Meanwhile the shard that
/// serves the key is put back to before that version was given: that very version is
/// never given again, to another value.
#[test]
fn a_shard_that_was_put_back_gives_no_version_again() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    let w = restored_with(small(), 7, last, &[]);
    let copy = last.buckets["kv/m.1"].clone();
    let seen = (0..6).map(|_| writes(&w, "kv/m.1", &film.keys[1], "seen"));
    let seen = seen.max().unwrap();
    w.put_back("kv/m.1", &copy);
    runs_all(&w, 60);
    given_once(&w, "kv/m.1", &film.keys[1], seen);
}
/// No shard is put back, only the map: the source of a split has a key still, and its
/// target has served it since, with the same value in the end. Nothing differs, so
/// nothing is shown. The source serves it again, and has given fewer versions.
#[test]
fn a_shard_that_is_named_again_gives_no_version_that_another_gave() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let key = &film.keys[1];
    let mut met = [0, 0];
    for now in &film.frames {
        let live = restored_with(small(), 7, now, &[]);
        let there = live.held_by("kv/m.0").get(key).cloned();
        let (Some((_, value)), Some(State::Serving)) = (there, state_of(&live, "kv/m.1", HALF))
        else {
            continue;
        };
        // The target has every key still, or clients have deleted them all.
        for empty in [false, true] {
            let w = restored_with(small(), 7, now, &[]);
            for n in 0..6 {
                writes(&w, "kv/m.1", key, &format!("other {n}"));
            }
            let value = String::from_utf8(value.clone()).unwrap();
            let seen = writes(&w, "kv/m.1", key, &value);
            if empty {
                for key in w.held_by("kv/m.1").into_keys() {
                    let (expect, durable) = (crate::kv::Expect::Any, true);
                    let gone = w.client("kv/m.1", &key, KeyOp::Delete { expect, durable });
                    assert_eq!(gone.unwrap().0, 200);
                }
            }
            w.dir_back(&film.frames[0].dir);
            let _ = super::repairs::repair_once(&w);
            w.set_hold(None);
            runs_all(&w, 60);
            let serves = serves_point(&w, "kv/m.0", HALF);
            if serves && state_of(&w, "kv/m.0", 0) == Some(State::Serving) {
                met[usize::from(empty)] += 1;
                given_once(&w, "kv/m.0", key, seen);
            }
        }
    }
    assert!(met[0] > 0 && met[1] > 0, "{met:?}");
}
fn writes(w: &World, who: &str, key: &[u8], value: &str) -> u64 {
    let (value, options) = (value.as_bytes().to_vec(), crate::kv::PutOptions::default());
    let (status, body) = w.client(who, key, KeyOp::Put { value, options }).unwrap();
    assert_eq!(status, 200);
    Reader::new(&body).u64().unwrap()
}
/// 40 writes, each with a later version than `seen`; and a write by who has seen that one
/// is refused.
fn given_once(w: &World, who: &str, key: &[u8], seen: u64) {
    for n in 0..40 {
        let version = writes(w, who, key, &format!("later {n}"));
        assert!(version > seen, "{version} given again after {seen}");
    }
    let options = crate::kv::PutOptions {
        expect: crate::kv::Expect::Version(seen),
        ..Default::default()
    };
    let value = b"from what was seen".to_vec();
    let end = w.client(who, key, KeyOp::Put { value, options });
    assert!(end.is_err_and(|e| e.contains("conflict")));
}
/// A change is past its commit, and the directory is put back to before it: the map gives
/// the range to the source again, which has every row. It serves it again, and does not
/// set its rows aside because the map does not name the target.
#[test]
fn a_source_that_the_map_names_again_serves() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = committed_unheard();
    let now = frames.last().unwrap();
    for keeper in [false, true] {
        let mut back = vec![("directory", &frames[0])];
        back.extend(keeper.then_some((KEEPER, &frames[0])));
        let w = restored_with(small(), 7, now, &back);
        let rows = w.held_by("kv/m.0");
        let r = super::repairs::repair_once(&w).unwrap();
        w.set_hold(None);
        runs_all(&w, 80);
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let context = format!("keeper back {keeper}: {lines:?} after {steps:?}");
        assert!(all_served(&w), "{context}");
        assert!(
            rows.keys().all(|k| w.held_by("kv/m.0").contains_key(k)),
            "{context}"
        );
    }
}
/// The same, and the target had opened and taken a write, which the operator has seen on
/// the list and lets go. The source hears "ended" then, and the map names it all the same.
#[test]
fn a_source_that_the_map_names_again_serves_though_its_target_had_opened() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = committed(Fate::LostAfter);
    let live = restored_with(small(), 7, frames.last().unwrap(), &[]);
    let opened = live.change_row("kv/m.1").unwrap().step == Step::Open;
    let waits = live.change_row("kv/m.0").unwrap().step == Step::Committed;
    assert!(opened && waits);
    let key = live.held_by("kv/m.1").into_keys().next().unwrap();
    writes(&live, "kv/m.1", &key, "after it had opened");
    live.ctx("kv/m.1", true).flush().unwrap();
    let now = live.frame();
    // Every state that the directory was in. It writes the map and the note of a change in
    // one transaction, so there is none in which a change is noted and not made.
    let mut all: Vec<&Frame> = frames.iter().chain([&now]).collect();
    all.dedup_by_key(|f| f.dir.clone());
    let states = all.iter().map(|f| f.dir.as_ref().unwrap());
    let states: Vec<_> = states.map(|d| (d.map.version, d.open.is_some())).collect();
    assert_eq!(states, [(1, false), (2, true)]);
    for keeper in [false, true] {
        let mut back = vec![("directory", all[0])];
        back.extend(keeper.then_some((KEEPER, &frames[0])));
        let w = restored_with(small(), 7, &now, &back);
        let rows = w.held_by("kv/m.0");
        let r = super::repairs::repair_once(&w).unwrap();
        w.set_hold(None);
        runs_all(&w, 80);
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let context = format!("keeper back {keeper}: {lines:?} after {steps:?}");
        assert!(all_served(&w), "{context}");
        let has = w.held_by("kv/m.0");
        assert!(rows.keys().all(|k| has.contains_key(k)), "{context}");
        // What the target took is not lost: aside, and told.
        let aside = &w.held_by("kv/m.1")[&key].1;
        assert_eq!(aside, b"after it had opened", "{context}");
    }
}
/// The target is put back too, to when it had opened and taken a write: its range goes
/// aside once the keeper answers, by itself, and its row says "open" still. It refuses the
/// source's cancel for that, and the source serves all the same, since the map gives it
/// the range. The operator has seen that write before.
#[test]
fn a_source_that_the_map_names_again_serves_though_its_target_says_open() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = committed(Fate::LostAfter);
    let live = restored_with(small(), 7, frames.last().unwrap(), &[]);
    let key = live.held_by("kv/m.1").into_keys().next().unwrap();
    writes(&live, "kv/m.1", &key, "after it had opened");
    live.ctx("kv/m.1", true).flush().unwrap();
    let now = live.frame();
    for keeper in [false, true] {
        let mut back = vec![("directory", &frames[0]), ("kv/m.1", &now)];
        back.extend(keeper.then_some((KEEPER, &frames[0])));
        let w = restored_with(small(), 7, &now, &back);
        let rows = w.held_by("kv/m.0");
        w.set_hold(Some("m"));
        let list = super::repairs::listed(&w, &[]).expect("a write that the map leaves behind");
        let seen = |n: &crate::shard::newer::Newer| {
            n.shard == 1 && n.named == 0 && n.keys.iter().any(|k| k.key == key)
        };
        assert!(list.iter().any(seen), "{list:?}");
        let r = super::repairs::repair_once(&w).unwrap();
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let context = format!("keeper back {keeper}: {lines:?} after {steps:?}");
        w.set_hold(None);
        runs_all(&w, 80);
        assert!(all_served(&w), "{context}");
        let has = w.held_by("kv/m.0");
        assert!(rows.keys().all(|k| has.contains_key(k)), "{context}");
        let aside = &w.held_by("kv/m.1")[&key].1;
        assert_eq!(aside, b"after it had opened", "{context}");
        // Nothing of the change is left: the next split can come.
        let left = [0, 1].map(|n| w.change_row(&shard(n)).is_some());
        assert_eq!((left, w.keeper_busy()), ([false; 2], false), "{context}");
    }
}
/// The same, and then the target is put back once more, on a node that does not tell it
/// so: it goes on as it was, and serves. Its row says "open" as before. The map names the
/// source, which asks for its word, and does not serve beside it. (Once the source serves,
/// nothing keeps such a target from it: no shard asks another then.)
#[test]
fn a_source_does_not_serve_beside_a_target_that_does_not_know_of_its_restore() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = committed(Fate::LostAfter);
    let live = restored_with(small(), 7, frames.last().unwrap(), &[]);
    let now = live.frame();
    let copy = now.buckets["kv/m.1"].clone();
    let swapped = std::rc::Rc::new(Cell::new(0));
    for after in 0..5 {
        let back = [("directory", &frames[0]), ("kv/m.1", &now)];
        let w = restored_with(small(), 7, &now, &back);
        let (mut n, copy, swapped) = (0, copy.clone(), swapped.clone());
        MEANWHILE.with_borrow_mut(|m| {
            *m = Some(Box::new(move |w: &World| {
                let confirmed = w.report(Some(SHARDS - 1)).keeper.unwrap();
                n += u32::from(!confirmed.unconfirmed);
                if n == after + 1 && !serves_point(w, &shard(0), PART) {
                    swapped.set(swapped.get() + 1);
                    let own = w.incarnation("kv/m.1").caller.unwrap().to_string();
                    let mut a = w.actors["kv/m.1"].borrow_mut();
                    a.conn = restore(&copy);
                    let q = "UPDATE wasmkeep_shard_life SET own = ?1";
                    a.conn.execute(q, [own]).unwrap();
                    a.bucket = snapshot(&a.conn);
                }
            }));
        });
        w.set_hold(Some("m"));
        let mut io = super::repairs::io_of(&w);
        let accepted = super::repairs::listed(&w, &[]).unwrap_or_default();
        let _ = crate::shard::repair::run(&Names::new("kv", "m"), &mut io, &accepted);
        MEANWHILE.with_borrow_mut(|m| *m = None);
        w.set_hold(None);
        for _ in 0..80 {
            let Some((at, name)) = w.next_alarm() else {
                break;
            };
            w.now.set(w.now.get().max(at) + 7);
            w.fire(&name);
            let both = [0, 1].map(|n| serves_point(&w, &shard(n), PART));
            assert_ne!(both, [true; 2], "after {after}: {:?}", io.steps);
        }
        // `check` says which shard serves what the map gives another, and a repair ends it.
        let r = w.report(Some(SHARDS - 1));
        if serves_point(&w, &shard(1), PART) {
            let told = |l: &Line| matches!(l, Line::Unnamed { shard: 1, .. });
            assert!(!r.clean() && r.lines.iter().any(told), "{:?}", r.lines);
            let r = super::repairs::repair_once(&w).unwrap();
            w.set_hold(None);
            runs_all(&w, 80);
            let served = all_served(&w) && !serves_point(&w, &shard(1), PART);
            assert!(served, "{:?}", r.lines);
        }
    }
    assert!(swapped.get() > 2, "{}", swapped.get());
}
/// The mirror of it: the source is put back to a moment before its fence, and the target
/// has keys that were made since. The newest of each key is on some shard at the end, and
/// somebody serves the range, or a line says what is in the way.
#[test]
fn a_source_that_only_lacks_rows_loses_none() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = committed_unheard();
    let newest = |w: &World| {
        let mut out = BTreeMap::<Vec<u8>, (u64, Vec<u8>)>::new();
        for (k, row) in (0..SHARDS).flat_map(|n| w.held_by(&shard(n))) {
            let known = out.entry(k).or_insert_with(|| row.clone());
            if row.0 > known.0 {
                *known = row;
            }
        }
        out
    };
    let (now, mut ahead) = (frames.last().unwrap(), 0);
    for (then, keeper) in frames.iter().flat_map(|f| [(f, false), (f, true)]) {
        let mut back = vec![("kv/m.0", then)];
        back.extend(keeper.then_some((KEEPER, &frames[0])));
        let w = restored_with(small(), 7, now, &back);
        let (source, target) = (w.held_by("kv/m.0"), w.held_by("kv/m.1"));
        ahead += u32::from(target.keys().any(|k| !source.contains_key(k)));
        let before = newest(&w);
        let r = super::repairs::repair_once(&w).unwrap();
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        w.set_hold(None);
        runs_all(&w, 60);
        let context = format!("keeper back {keeper}: {lines:?} after {steps:?}");
        let after = newest(&w);
        let lost: Vec<_> = before
            .iter()
            .filter(|(k, v)| after.get(*k) != Some(v))
            .collect();
        assert!(lost.is_empty(), "{lost:?}, {context}");
        let told = lines
            .iter()
            .any(|l| l.starts_with("blocked") || l.starts_with("aside"));
        assert!(all_served(&w) || !r.clean() && told, "{context}");
    }
    assert!(ahead > 2);
}
/// A range went away in a split and comes back in a merge, and its first shard is put back
/// to before the split: it keeps rows of the range from then, aside once the keeper
/// answers. They are in the way of the merge, and the operator's to clear. Until that is
/// done the source keeps the only good rows behind its fence, `check` says `blocked`, and
/// nothing opens the range: not when the hold is lifted, nor if the keeper was put back
/// too and knows nothing of the change. Then the merge ends.
///
/// Meanwhile a third shard asks to merge into that target, and the target to split. If one
/// of them ran, its end would have the target forget the change that waits, and its source
/// set the only good rows aside.
#[test]
fn a_change_waits_for_the_rows_that_its_target_kept() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let mut met = BTreeMap::new();
    let (parts, part) = whole_part_of(3);
    for frames in [film(700, Second::Back).frames, three_entries()] {
        let some = |(at, _): &(usize, &Frame)| *at % parts == part;
        for (at, now) in frames.iter().enumerate().filter(some) {
            waits_for_rows(&frames[..at], now, &mut met);
        }
    }
    eprintln!("WAITED {met:?}");
    let third = |(entries, _): &&(usize, bool)| *entries > 1;
    assert!(
        met.keys().any(|k| third(&k)) && met.values().sum::<u32>() > 4,
        "{met:?}"
    );
}
/// While a change waits for rows aside, the directory is put back to before it: the map
/// gives the range to the source again. Nothing has to be cleared then: the source has
/// every row, and serves.
#[test]
fn a_change_that_waits_ends_if_the_map_gives_the_range_back() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = three_entries();
    let live = |f: &Frame| restored_with(small(), 7, f, &[]);
    let names = |f: &Frame, n: u64| live(f).map().lookup(PART).unwrap().target == shard(n);
    let fenced = |f: &&Frame| {
        let row = live(f).change_row(&shard(3));
        let step = row.filter(|c| c.op == Some(4)).map(|c| c.step);
        matches!(step, Some(Step::Closed | Step::Sealed)) && names(f, 1)
    };
    let now = frames.iter().position(|f| fenced(&f)).unwrap();
    let before = &frames[..now];
    let had = |f: &&Frame| serves_point(&live(f), &shard(1), PART);
    let then = before.iter().find(had).unwrap();
    let map = before.iter().rfind(|f| names(f, 3)).unwrap();
    for keeper in [false, true] {
        let mut back = vec![("kv/m.1", then)];
        back.extend(keeper.then_some((KEEPER, then)));
        let w = restored_with(small(), 7, &frames[now], &back);
        let r = super::repairs::repair_once(&w).unwrap();
        assert!(r.lines.iter().any(|l| l.to_string() == "blocked 1 4"));
        let waits = w.frame();
        let w = restored_with(small(), 7, &waits, &[("directory", map)]);
        let rows = w.held_by("kv/m.3");
        let r = super::repairs::repair_once(&w).unwrap();
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let context = format!("keeper back {keeper}: {lines:?} after {steps:?}");
        assert!(r.clean(), "{context}");
        w.set_hold(None);
        runs_all(&w, 60);
        assert!(serves_point(&w, &shard(3), PART), "{context}");
        assert_eq!(w.held_by("kv/m.3"), rows, "{context}");
    }
}
/// A repair takes back a range that a target has opened. That target served the part
/// before it already, in one range with it by now, and goes on with that.
#[test]
fn a_range_that_a_repair_takes_back_leaves_the_rest_serving() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = three_entries();
    let live = |f: &Frame| restored_with(small(), 7, f, &[]);
    let opened = |f: &&Frame| {
        let row = live(f).change_row(&shard(1));
        row.is_some_and(|c| c.op == Some(4) && c.step == Step::Open)
    };
    let w = live(frames.iter().find(opened).unwrap());
    let one = node::ranges_in(&mut w.ctx(&shard(1), true)).unwrap().0;
    assert!(one.len() == 1 && one[0].lo == HALF, "{one:?}");
    let rows = w.held_by(&shard(1));
    w.set_hold(Some("m"));
    let step = crate::shard::repair::RepairStep::Aside {
        shard: 1,
        lo: PART,
        hi: None,
        op: 4,
    };
    let body = crate::shard::repair::encode_step(&step).unwrap();
    assert_eq!(
        w.deliver(DRIVER, &shard(1), "repair", &body).unwrap().0,
        200
    );
    let serves = [HALF, PART - 1, PART, u64::MAX].map(|p| serves_point(&w, &shard(1), p));
    assert_eq!(serves, [true, true, false, false]);
    assert!(w.change_row(&shard(1)).is_none());
    assert_eq!(w.held_by(&shard(1)), rows);
}
/// A report is not of one moment: it can show a target before its last page beside a
/// source that has ended the change since. The step planned from it names that change,
/// which is no longer there, and the range is served by this shard alone by now.
#[test]
fn a_step_for_a_change_that_ended_takes_no_range_that_serves() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = three_entries();
    let live = |f: &Frame| restored_with(small(), 7, f, &[]);
    let opened = |f: &Frame| {
        let row = live(f).change_row(&shard(1));
        row.is_some_and(|c| c.op == Some(4) && c.step == Step::Open)
    };
    let at = frames.iter().position(opened).unwrap();
    let ended = |f: &&Frame| {
        let w = live(f);
        w.change_row(&shard(1)).is_none() && serves_point(&w, &shard(1), PART)
    };
    let w = live(frames[at..].iter().find(ended).expect("the change ended"));
    let rows = w.held_by(&shard(1));
    w.set_hold(Some("m"));
    let step = crate::shard::repair::RepairStep::Aside {
        shard: 1,
        lo: PART,
        hi: None,
        op: 4,
    };
    let body = crate::shard::repair::encode_step(&step).unwrap();
    let (status, said) = w.deliver(DRIVER, &shard(1), "repair", &body).unwrap();
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&said));
    let serves = [HALF, PART, u64::MAX].map(|p| serves_point(&w, &shard(1), p));
    assert_eq!(serves, [true, true, true]);
    assert_eq!(w.held_by(&shard(1)), rows);
}
/// Three entries, of shards 0, 2 and 1. The last of them has given its upper part away in
/// a split, and gets it back in a merge.
fn three_entries() -> Vec<Frame> {
    let mut r = Run::new(700, small());
    faults_off_but(&r.w, Box::new(|_, _, _, _| Fate::Deliver));
    // Each upload is a moment: the map holds a merge before its source hears of it.
    FILM.with_borrow_mut(|f| *f = Some(Vec::new()));
    let merge = Kind::Merge {
        keep: directory::Keep::Left,
    };
    for (lo, kind) in [
        (0, Kind::Split { at: HALF }),
        (0, Kind::Split { at: HALF / 2 }),
        (HALF, Kind::Split { at: PART }),
        (PART, merge),
        // Of this one only its target is left, further on.
        (0, Kind::Split { at: HALF / 4 }),
    ] {
        r.start(lo, kind).unwrap();
        assert!(r.go(5_000, 0));
        r.go(3, 9);
    }
    FILM.with_borrow_mut(|f| f.take().unwrap())
}
/// A keeper that was put back has granted another change beside the one that waits, as one
/// without this rule could. The target of that one is left over, with the higher number.
/// The keeper takes the one that waits all the same.
#[test]
fn the_keeper_takes_the_change_that_waits_and_not_a_later_leftover() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let frames = three_entries();
    let live = |f: &Frame| restored_with(small(), 7, f, &[]);
    let is = |f: &Frame, n: u64, side: Side, op: u64, steps: &[Step]| {
        let row = live(f).change_row(&shard(n));
        row.is_some_and(|c| c.side == side && c.op == Some(op) && steps.contains(&c.step))
    };
    let named = |f: &Frame| live(f).map().lookup(PART).unwrap().target == shard(1);
    let fenced = [Step::Closed, Step::Sealed];
    let now = |f: &&Frame| is(f, 3, Side::Source, 4, &fenced) && named(f);
    let now = frames.iter().find(now).unwrap();
    let later = |f: &&Frame| is(f, 4, Side::Target, 5, &[Step::Incoming]);
    let later = frames.iter().find(later).unwrap();
    let mut both = now.clone();
    both.buckets
        .insert(shard(4), later.buckets[&shard(4)].clone());
    // It served all of its range then, and had it whole.
    let had: Vec<_> = frames.iter().take_while(|f| f.now < now.now).collect();
    let mut had = had
        .into_iter()
        .filter(|f| serves_point(&live(f), &shard(1), PART));
    for then in [had.next().unwrap(), had.next_back().unwrap()] {
        let back = [("kv/m.1", then), (KEEPER, then)];
        let w = restored_with(small(), 7, &both, &back);
        assert_eq!(w.change_row(&shard(4)).unwrap().op, Some(5));
        let r = super::repairs::repair_once(&w).unwrap();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        assert!(
            lines.iter().any(|l| l == "blocked 1 4"),
            "{lines:?} after {steps:?}"
        );
        let current = r.keeper.as_ref().unwrap().current.as_ref();
        assert_eq!(current.map(|g| g.op), Some(4), "{lines:?} after {steps:?}");
    }
}
fn waits_for_rows(before: &[Frame], now: &Frame, met: &mut BTreeMap<(usize, bool), u32>) {
    let live = |f: &Frame| restored_with(small(), 7, f, &[]);
    let w = live(now);
    let fenced = |n: u64| {
        let c = w.change_row(&shard(n))?;
        let named = w.map().lookup(c.lo).unwrap().target == *c.peer.as_ref()?;
        let fenced = matches!(c.step, Step::Closed | Step::Sealed | Step::Committed);
        (c.side == Side::Source && fenced && named).then_some((n, c))
    };
    let Some((n, change)) = (0..SHARDS).find_map(fenced) else {
        return;
    };
    let (source, target) = (shard(n), change.peer.unwrap());
    let to = Names::new("kv", "m").shard_number(&target).unwrap();
    let had = |f: &&Frame| {
        let ranges = node::ranges_in(&mut live(f).ctx(&target, true)).unwrap().0;
        let over = |r: &crate::shard::Range| r.hi.is_none_or(|h| h > change.lo);
        let mut ranges = ranges.iter().filter(|r| over(r));
        ranges.any(|r| r.state != crate::shard::State::Incoming)
    };
    let then: Vec<_> = before.iter().filter(had).collect();
    let then: Vec<_> = then.iter().step_by(then.len() / 2 + 1).copied().collect();
    for (then, keeper) in then.iter().flat_map(|f| [(*f, false), (*f, true)]) {
        let mut back = vec![(&*target, then)];
        back.extend(keeper.then_some((KEEPER, then)));
        let w = restored_with(small(), 7, now, &back);
        let rows = w.held_by(&source);
        let r = super::repairs::repair_once(&w).unwrap();
        let lines: Vec<_> = r.lines.iter().map(ToString::to_string).collect();
        let steps = super::repairs::STEPS.with_borrow(Clone::clone);
        let context = format!("keeper back {keeper}: {lines:?} after {steps:?}");
        if serves_point(&w, &target, change.lo) {
            continue;
        }
        let blocked = format!("blocked {to}");
        assert!(lines.iter().any(|l| l.starts_with(&blocked)), "{context}");
        assert!(!r.clean(), "{context}");
        // The next step is the operator's: another repair would do nothing.
        let advice = crate::shard::advice::advice(&Names::new("kv", "m"), &r);
        let next = advice.last().unwrap();
        assert!(next.contains("Admin::clear_aside("), "{next}: {context}");
        w.set_hold(None);
        runs_all(&w, 80);
        let whole = |when: &str| {
            assert_eq!(w.held_by(&source), rows, "{when}: {context}");
            let served = serves_point(&w, &target, change.lo);
            assert!(
                w.change_row(&source).is_some() && !served,
                "{when}: {context}"
            );
        };
        whole("lifted");
        let entries = w.map().entries;
        *met.entry((entries.len(), keeper)).or_default() += 1;
        for e in &entries {
            let keep = |keep| Kind::Merge { keep };
            let at = e.lo + e.hi.map_or(u64::MAX - e.lo, |h| h - e.lo) / 2;
            let (left, right) = (keep(directory::Keep::Left), keep(directory::Keep::Right));
            for kind in [left, right, Kind::Split { at }] {
                let mut b = Writer::default();
                let (lo, hi) = (e.lo, e.hi);
                change::Ask { lo, hi, kind }.encode(&mut b);
                let _ = w.deliver(DRIVER, &e.target, "start", &b.finish());
                runs_all(&w, 80);
                whole(&format!("asked by {} from {lo:x}", e.target));
            }
        }
        assert_eq!(w.map().entries, entries, "{context}");
        w.set_hold(Some("m"));
        super::repairs::drops_aside(&w, to, change.lo);
        w.set_hold(None);
        runs_all(&w, 80);
        assert!(serves_point(&w, &target, change.lo), "{context}");
        let end = w.held_by(&target);
        let moved = |k: &[u8]| {
            let p = directory::point(k);
            change.lo <= p && change.hi.is_none_or(|h| p < h)
        };
        let kept = |(k, (_, v)): (&Vec<u8>, &(u64, Vec<u8>))| {
            !moved(k) || end.get(k).is_some_and(|e| e.1 == *v)
        };
        assert!(rows.iter().all(kept), "{context}");
    }
}
/// The directory alone is put back to before a split, and both shards have the same rows
/// yet: no row differs. The repair would take the range from the shard that serves it by
/// the later map, and a client's delete there would come undone. So it stops all the
/// same, says how to put the directory forward, and goes on only once that is accepted.
#[test]
fn a_shard_that_serves_by_a_later_map_is_not_stopped_unasked() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let names = Names::new("kv", "m");
    let last = film.frames.last().unwrap();
    let w = restored_with(small(), 7, last, &[("directory", &film.frames[0])]);
    // What the source gave away it has again, as if it had not cleaned it yet.
    for (k, (version, value)) in w.held_by("kv/m.1") {
        let point = directory::point(&k).to_be_bytes().to_vec();
        let row = [
            Value::Blob(k),
            Value::Blob(point),
            Value::Blob(value),
            Value::Integer(version as i64),
        ];
        let q = "INSERT OR REPLACE INTO wasmkeep_shard_kv (key, point, value, version) VALUES (?1, ?2, ?3, ?4)";
        w.ctx("kv/m.0", true).exec(q, &row).unwrap();
    }
    w.set_hold(Some("m"));
    let mut io = super::repairs::io_of(&w);
    let r = crate::shard::repair::run(&names, &mut io, &[]);
    let Err(Error::Newer(list, Some(first))) = r else {
        panic!("{r:?}")
    };
    assert!(io.steps.is_empty(), "{:?}", io.steps);
    let [one] = &list[..] else { panic!("{list:?}") };
    assert_eq!((one.shard, one.named, one.serves), (1, 0, true));
    assert_eq!(one.gone + one.older + one.other, 0);
    assert!(
        one.to_string()
            .contains("takes it from the one that serves"),
        "{one}"
    );
    assert!(first.contains("put the directory forward again"), "{first}");
    w.accepted.borrow_mut().extend(list.clone());
    crate::shard::repair::run(&names, &mut io, &list).unwrap();
    assert_eq!(io.steps[0], "aside 1 8000000000000000-max");
}
/// A source that a repair ends while the keeper is not confirmed: its range is closed,
/// and waits. Nobody has said yet whom the map names.
#[test]
fn a_change_that_is_ended_before_the_keeper_is_confirmed_serves_nothing_yet() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let film = film(700, Second::None);
    let closed = |f: &&Frame| {
        let row = restored_with(small(), 7, f, &[]).change_row("kv/m.0");
        row.is_some_and(|c| c.side == change::Side::Source && c.step == Step::Closed)
    };
    let now = film.frames.iter().find(closed).unwrap();
    let w = restored_with(small(), 7, now, &[(KEEPER, &film.frames[0])]);
    w.set_hold(Some("m"));
    let mut io = super::repairs::io_of(&w);
    CUT.with(|c| c.set(1));
    let _ = crate::shard::repair::run(&Names::new("kv", "m"), &mut io, &[]);
    CUT.with(|c| c.set(0));
    assert_eq!(io.steps[0], "adopt 0 1 forget");
    assert!(w.change_row("kv/m.0").is_none());
    assert_eq!(state_of(&w, "kv/m.0", HALF), Some(State::Closed));
    w.set_hold(None);
    runs_all(&w, 60);
    assert_eq!(
        state_of(&w, "kv/m.0", HALF),
        Some(State::Closed),
        "nobody has confirmed"
    );
    assert!(repair_and_lift(&w).starts_with("ok"));
    assert!(all_served(&w));
}
/// What clients read once the hold is lifted and everything has run: the keys for which
/// a shard has something newer than the answer, that no client has deleted and that is
/// on no accepted list.
fn older_than_it_is(w: &World) -> std::collections::BTreeSet<String> {
    w.set_hold(None);
    runs_all(w, 80);
    let (map, accepted) = (w.map(), w.accepted.borrow().clone());
    let deletes = w.deletes.borrow().clone();
    let mut out = std::collections::BTreeSet::new();
    let all: Vec<_> = (0..SHARDS).map(|n| w.held_by(&shard(n))).collect();
    for (n, rows) in (0..).zip(&all) {
        for (k, (version, value)) in rows {
            let p = directory::point(k);
            let to = map.lookup(p).unwrap().target.clone();
            let on = |a: &crate::shard::newer::Newer| {
                a.shard == n && a.lo <= p && a.hi.is_none_or(|h| p < h)
            };
            let known = deletes.get(k).is_some_and(|d| d >= version) || accepted.iter().any(on);
            if to == shard(n) || known {
                continue;
            }
            let Ok((status, _)) = asked(w, &to, k, KeyOp::Get) else {
                continue;
            };
            let has = w.held_by(&to).get(k).cloned();
            let older = has.is_some_and(|(v, there)| v < *version && there != *value);
            if status == 404 || status == 200 && older {
                out.insert(format!("{} of {n}", String::from_utf8_lossy(k)));
            }
        }
    }
    out
}
/// A repair is cut off after each of its steps, and the hold lifted there: nobody reads
/// an older row than another shard has, but for what an operator has accepted. And a
/// repair that has ended says the same when it is run again.
#[test]
fn the_hold_lifted_after_any_step_serves_nothing_older() {
    WHOLE.with_borrow_mut(|w| *w = None);
    let (parts, part) = part_of(1_999);
    let (mut worlds, mut lifts, mut bad) = (0, 0, BTreeMap::new());
    for (second, seed) in [(Second::Back, 700), (Second::None, 701)] {
        let film = film(seed, second);
        let n = film.frames.len();
        // And one that was red while a change still counted as bringing its rows.
        let once = matches!(second, Second::Back).then_some((99 + n) * 12 + 5);
        for i in (part..n * n * 12).step_by(parts).chain(once) {
            // Not confirmed: the keeper or the directory put back, or both, and any of
            // the shards.
            let (now, then, mask) = (i / 12 % n, i / 12 / n, i % 12 + 4);
            {
                if then > now {
                    continue;
                }
                let who = ["kv/m.0", "kv/m.1", KEEPER, "directory"];
                let back: Vec<_> = who
                    .into_iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, w)| (w, &film.frames[then]))
                    .collect();
                let world = || restored_with(small(), seed, &film.frames[now], &back);
                worlds += 1;
                let before = older_than_it_is(&world());
                for cut in 1..40 {
                    let w = world();
                    CUT.with(|c| c.set(cut));
                    let end = super::repairs::repair_once(&w);
                    CUT.with(|c| c.set(0));
                    let steps = super::repairs::STEPS.with_borrow(Clone::clone);
                    let whole = steps.len() <= cut;
                    if let (true, Ok(end)) = (whole, &end) {
                        let lines = |r: &Report| {
                            let all = r.lines.iter().map(ToString::to_string);
                            all.collect::<Vec<_>>()
                        };
                        let again = super::repairs::repair_once(&w);
                        assert_eq!(lines(end), lines(&again.unwrap()));
                    }
                    lifts += 1;
                    let older = older_than_it_is(&w);
                    let new: Vec<_> = older.difference(&before).collect();
                    if !new.is_empty() {
                        let last = &steps[steps.len().min(cut) - 1];
                        let kind = last.split(' ').next().unwrap().to_owned();
                        let first = format!(
                            "seed {seed} now {now} then {then} mask {mask:04b}, {:?}: {new:?}",
                            &steps[..steps.len().min(cut)]
                        );
                        bad.entry(kind).or_insert((0, first)).0 += 1;
                    }
                    if whole {
                        break;
                    }
                }
            }
        }
    }
    eprintln!("{worlds} worlds, the hold lifted {lifts} times");
    assert!(bad.is_empty(), "READ OLDER: {bad:#?}");
}
/// The keeper put back between a repair's reading and its first step.
#[test]
fn a_raise_is_for_the_keeper_that_was_read() {
    let film = film(700, Second::None);
    let w = restored_with(
        small(),
        7,
        film.frames.last().unwrap(),
        &[("directory", film.frames.last().unwrap())],
    );
    w.set_hold(Some("m"));
    let read = w.report(Some(SHARDS - 1));
    let steps = crate::shard::repair::plan(&Names::new("kv", "m"), &read).unwrap();
    let Some(RepairStep::Raise { op, shard, read }) = steps
        .into_iter()
        .find(|s| matches!(s, RepairStep::Raise { .. }))
    else {
        panic!("no raise")
    };
    let copy = w.bucket_of(KEEPER);
    w.put_back(KEEPER, &copy);
    let raise = crate::shard::repair::Raise { op, shard, read };
    let r = w.deliver(DRIVER, KEEPER, "raise", &raise.encode()).unwrap();
    assert_eq!(r.0, 409, "{}", String::from_utf8_lossy(&r.1));
    assert!(unconfirmed(&w));
}
/// The directory back, a repair, another change in the new line, stopped at each
/// of its steps or ended, and the directory forward to the first line, to each map
/// that it had.
///
/// No fault that was tried is caught here at this size.
#[test]
fn the_directory_put_back_and_forward_again_ends_repaired() {
    let ((parts, part), mut n) = (part_of(97), 0);
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let mut out = BTreeMap::<String, u64>::new();
    for second in [Second::None, Second::Third, Second::Back] {
        let film = film(700, second);
        let last = film.frames.last().unwrap();
        let mut dirs = BTreeMap::new();
        for (t, f) in film.frames.iter().enumerate() {
            dirs.insert(format!("{:?}", f.dir), t);
        }
        for (b, f) in dirs
            .values()
            .flat_map(|b| dirs.values().map(move |f| (*b, *f)))
        {
            for (at, events) in [HALF / 2, HALF, HALF + HALF / 8]
                .iter()
                .flat_map(|a| [1, 2, 3, 300].map(|e| (*a, e)))
            {
                n += 1;
                if n % parts != part {
                    continue;
                }
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    MAPS.with(|m| m.set(last.dir.as_ref().unwrap().map.version));
                    let w = restored_with(small(), 7, last, &[("directory", &film.frames[b])]);
                    if !repair_and_lift(&w).starts_with("ok") {
                        return Ok("the first repair is the operator's".to_owned());
                    }
                    let e = w.map().lookup(at).unwrap().clone();
                    let kind = if e.lo == at {
                        let keep = directory::Keep::Left;
                        Kind::Merge { keep }
                    } else {
                        Kind::Split { at }
                    };
                    let _ = start_at(&w, e.lo, e.hi, kind);
                    runs_all(&w, events);
                    w.dir_back(&film.frames[f].dir);
                    w.never_two("the directory forward");
                    let before = Ledger::facts(&w);
                    runs_all(&w, 100);
                    let end = repair_and_lift(&w);
                    if !film.ledger.gone(&before, &w).is_empty() {
                        return Err("LOST".to_owned());
                    }
                    ended_well(&w, &end)
                }));
                let k = r.unwrap_or_else(|e| Err(told(e)));
                let k = k.unwrap_or_else(|e| {
                    eprintln!(
                        "LINE {second:?} back to {b}, forward to {f}, at {at:x}, {events}: {e}"
                    );
                    format!("BAD {e}")
                });
                *out.entry(k).or_default() += 1;
            }
        }
    }
    eprintln!("LINES {out:?}");
    assert!(!out.keys().any(|k| k.contains("BAD")));
}

/// A keeper set up over a map that has lived dies at each of its calls and
/// statements, and what it had committed by then is in the bucket, as an upload of
/// that very moment leaves it. The app's next start sets it up again. Whenever it
/// has a map, it is not confirmed.
#[test]
fn a_keeper_that_dies_while_it_is_set_up_is_not_trusted() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::Back);
    let mut b = Writer::default();
    b.u64(8).bytes(b"directory");
    let setup = b.finish();
    let caller = format!("default/{DRIVER}");
    let (mut died, mut between) = (0, 0);
    for at in 1..200 {
        let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
        // Deleted, and not set up yet.
        let empty = World::new(small(), 1).bucket_of(KEEPER);
        w.put_back(KEEPER, &empty);
        {
            let mut a = w.actors[KEEPER].borrow_mut();
            a.scope += 1;
            a.restores = 0;
            a.conn = restore(&empty);
        }
        mapped::init_with(&mut w.ctx(KEEPER, true)).unwrap();
        {
            let mut f = w.f.borrow_mut();
            f.on = true;
            f.p = Probs::default();
            f.ops.clear();
            f.kill_at = Some((KEEPER.into(), at));
        }
        let mut ctx = w.ctx(KEEPER, false);
        let r = node::serve_keeper_with(&mut ctx, &mut MDir { w: &w }, &caller, "setup", &setup);
        w.f.borrow_mut().on = false;
        if !w.actors[KEEPER].borrow().dead {
            assert_eq!(r.unwrap().0, 200);
            break;
        }
        died += 1;
        {
            let mut a = w.actors[KEEPER].borrow_mut();
            a.bucket = snapshot(&a.conn);
        }
        w.finish(KEEPER);
        let has = |w: &World| {
            let q = "SELECT 1 FROM wasmkeep_shard_keeper WHERE id = 1";
            !w.ctx(KEEPER, true).query(q, &[]).unwrap().is_empty()
        };
        between += u32::from(has(&w));
        assert!(
            !has(&w) || unconfirmed(&w),
            "dead at {at}: set up, and trusted"
        );
        let r = w.deliver(DRIVER, KEEPER, "setup", &setup).unwrap();
        assert_eq!(r.0, 200, "{}", String::from_utf8_lossy(&r.1));
        assert!(
            has(&w) && unconfirmed(&w),
            "dead at {at}, set up again: trusted"
        );
        assert!(repair_and_lift(&w).starts_with("ok") && !unconfirmed(&w));
    }
    // It was stopped before, between and after the two.
    assert!(
        died > 3 && between > 0,
        "{died} deaths, {between} of them with a map"
    );
    eprintln!("SETUP {died} deaths, {between} of them with a map");
}

/// A shard was put back and its keeper is not confirmed, so nobody says yet what the
/// shard serves. Clients go on asking it: that is one question to the keeper in a
/// second, not one for each request.
#[test]
fn a_shard_that_waits_asks_the_keeper_once_a_second_whatever_its_clients_do() {
    let film = film(700, Second::None);
    let (first, last) = (&film.frames[0], film.frames.last().unwrap());
    let w = restored_with(small(), 7, last, &[("kv/m.0", first), (KEEPER, first)]);
    let below = |k: &&Vec<u8>| directory::point(k) < HALF;
    let held = w.held_by("kv/m.0");
    let key = held.keys().find(below).unwrap();
    for second in 1..=3 {
        w.now.set(w.now.get() + 1_000);
        CALLS.with_borrow_mut(|c| *c = Some(Vec::new()));
        for _ in 0..50 {
            let r = w.client("kv/m.0", key, KeyOp::Get).unwrap();
            assert_eq!(r.0, 503, "not confirmed: nothing is served");
            w.now.set(w.now.get() + 10);
        }
        let calls = CALLS.with_borrow_mut(Option::take).unwrap();
        assert!(calls.len() <= 1, "second {second}: {} calls", calls.len());
    }
    // Confirmed, it serves at the next question.
    assert!(repair_and_lift(&w).starts_with("ok"));
    w.now.set(w.now.get() + 1_000);
    assert_eq!(w.client("kv/m.0", key, KeyOp::Get).unwrap().0, 200);
}
/// A repair moves a range, and its source or its target is put back while it does, at
/// each step of the move, once or again in the move that follows. A move changes no
/// map, so there is nothing to shut out at the directory: its grant ends, the repair
/// goes on, and at the end a change can begin again.
#[test]
fn a_move_whose_source_or_target_is_put_back_ends() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let (first, last) = (&film.frames[0], film.frames.last().unwrap());
    let moves = |w: &World| {
        let of = |n: u64| w.change_row(&shard(n));
        let row = (0..SHARDS).find_map(|n| of(n).filter(|c| c.kind == Some(Kind::Move)));
        row.map(|c| format!("{:?} {:?} {:?}", c.op.is_some(), c.step, c.have))
    };
    let (mut met, mut ends) = (0, BTreeMap::<String, u64>::new());
    for who in ["kv/m.0", "kv/m.1"] {
        for times in [1, 2] {
            for at in 1.. {
                // Both back while the app ran an older SDK: shard 0 serves all, and the
                // map names shard 1 for a half.
                let back = [("kv/m.0", first), ("kv/m.1", first)];
                let w = crate::shard::model::repairs::left(7, last, &back);
                // The `at`-th state of a move that is new to this walk.
                let seen = Rc::new(std::cell::RefCell::new((
                    BTreeSet::new(),
                    0,
                    None::<String>,
                )));
                let hook = {
                    let seen = Rc::clone(&seen);
                    move |w: &World| {
                        let mut s = seen.borrow_mut();
                        let Some(state) = moves(w) else {
                            s.0.clear();
                            return;
                        };
                        if s.1 < times && s.0.insert(state.clone()) && s.0.len() == at {
                            s.1 += 1;
                            s.2 = Some(state);
                            s.0.clear();
                            let copy = w.bucket_of(who);
                            drop(s);
                            w.put_back(who, &copy);
                        }
                    }
                };
                MEANWHILE.with_borrow_mut(|m| *m = Some(Box::new(hook)));
                let end = repair_once(&w);
                MEANWHILE.with_borrow_mut(|m| *m = None);
                let (_, did, state) = seen.borrow().clone();
                let Some(state) = state else {
                    assert!(at > 4, "{who}: a move of {at} states");
                    break;
                };
                met += 1;
                let context = format!("{who} back {did} times, at {state}: {end:?}");
                w.set_hold(None);
                let told = repair_and_lift(&w);
                runs_all(&w, 200);
                let keeper = w.report(Some(SHARDS - 1)).keeper.unwrap();
                assert!(
                    keeper.current.is_none(),
                    "{context}: the grant stays, {told}"
                );
                assert!(!endless(&w), "{context}: {told}");
                let word = told
                    .split([',', '(', '{'])
                    .next()
                    .unwrap()
                    .trim()
                    .to_owned();
                *ends
                    .entry(format!("{word}, served {}", all_served(&w)))
                    .or_default() += 1;
            }
        }
    }
    eprintln!("{met} moves with a restore: {ends:?}");
    assert!(met > 16, "{met}");
}
/// The source has asked for its commit and is put back, while the keeper's call to
/// the directory is still on its way. The keeper hears another incarnation, ends
/// the grant, and the source serves all of its range again and takes a write. Then
/// that call arrives. It makes nothing: the write is where the map says.
#[test]
fn a_commit_that_lands_after_its_grant_ended_changes_nothing() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let mut met = 0;
    for repaired in [false, true] {
        for f in &film.frames {
            let w = live(f);
            let sealed = w
                .change_row("kv/m.0")
                .is_some_and(|c| c.step == Step::Sealed);
            let granted = w.report(Some(SHARDS - 1)).keeper.and_then(|k| k.current);
            if !sealed || granted.is_none_or(|g| g.state != "granted") {
                continue;
            }
            met += 1;
            let late = {
                let q = "SELECT change FROM wasmkeep_shard_grants WHERE state = 'granted'";
                let rows = w.ctx(KEEPER, true).query(q, &[]).unwrap();
                let bytes = node::blob(rows[0].first()).unwrap();
                crate::shard::keeper::decode_change(&bytes).unwrap()
            };
            w.put_back("kv/m.0", &f.buckets["kv/m.0"]);
            if repaired {
                let _ = repair_and_lift(&w);
            }
            runs_all(&w, 100);
            let key = &film.keys[0];
            assert!(serves_point(&w, "kv/m.0", directory::point(key)));
            assert_eq!(put_at(&w, "kv/m.0", key, b"after the restore"), 200);
            w.late_dir(&late);
            runs_all(&w, 100);
            let map = w.map();
            assert_eq!(map.entries.len(), 1, "the late call changed the map");
            let _ = repair_and_lift(&w);
            let named = map.lookup(directory::point(key)).unwrap().target.clone();
            let has = value_at(&w, &named, key).map(|v| v.1);
            assert_eq!(has.as_deref(), Some(&b"after the restore"[..]));
            assert!(all_served(&w));
        }
    }
    assert!(met > 1, "{met}");
}
/// The same with the target put back into its copy, which it keeps aside then. A repair
/// has the source cancel the change, while its commit is on its way to the directory. The
/// source serves its range again only once the directory has shut that commit out: before
/// 0.20.2 the map then gave the range to the target, and no shard that it names served it.
#[test]
fn a_commit_that_lands_after_a_repair_cancelled_it_changes_nothing() {
    use super::repairs::repair_once;
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let key = &film.keys[0];
    let point = directory::point(key);
    let (mut met, mut silent) = (0, 0);
    for (at, f) in film.frames.iter().enumerate() {
        let sealed = live(f)
            .change_row("kv/m.0")
            .is_some_and(|c| c.step == Step::Sealed);
        let report = live(f).report(Some(SHARDS - 1));
        let granted = report.keeper.and_then(|k| k.current);
        if !sealed || granted.is_none_or(|g| g.state != "granted") {
            continue;
        }
        for back in &film.frames[..at] {
            let w = live(f);
            let late = {
                let q = "SELECT change FROM wasmkeep_shard_grants WHERE state = 'granted'";
                let rows = w.ctx(KEEPER, true).query(q, &[]).unwrap();
                let bytes = node::blob(rows[0].first()).unwrap();
                crate::shard::keeper::decode_change(&bytes).unwrap()
            };
            w.put_back("kv/m.1", &back.buckets["kv/m.1"]);
            let _ = repair_once(&w);
            if !serves_point(&w, "kv/m.0", point) {
                silent += 1;
                continue;
            }
            met += 1;
            w.set_hold(None);
            assert_eq!(put_at(&w, "kv/m.0", key, b"after the repair"), 200);
            w.late_dir(&late);
            runs_all(&w, 100);
            let map = w.map();
            assert_eq!(map.entries.len(), 1, "the late call changed the map");
            let has = value_at(&w, "kv/m.0", key).map(|v| v.1);
            assert_eq!(has.as_deref(), Some(&b"after the repair"[..]));
            assert!(all_served(&w));
        }
    }
    eprintln!("{met} cancelled by the repair, {silent} not");
    assert!(met > 20, "{met}");
}
/// The same where a repair has the source forget the change, and the directory does not
/// answer in that moment: the source stays in it, closed. And one that is in no change any
/// more, its range closed by such a repair of 0.20.1, has the change shut out before it
/// serves.
#[test]
fn a_source_that_forgets_its_change_serves_only_once_its_commit_is_shut_out() {
    use crate::shard::repair::{Adopt, encode_step};
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let key = &film.keys[0];
    let point = directory::point(key);
    let mut met = 0;
    for f in &film.frames {
        let row = live(f).change_row("kv/m.0");
        let row = row.filter(|c| c.step == Step::Sealed);
        let report = live(f).report(Some(SHARDS - 1));
        let granted = report.keeper.and_then(|k| k.current);
        if row.is_none() || granted.is_none_or(|g| g.state != "granted") {
            continue;
        }
        for silent in 0..3 {
            met += 1;
            let w = live(f);
            let late = {
                let q = "SELECT change FROM wasmkeep_shard_grants WHERE state = 'granted'";
                let rows = w.ctx(KEEPER, true).query(q, &[]).unwrap();
                let bytes = node::blob(rows[0].first()).unwrap();
                crate::shard::keeper::decode_change(&bytes).unwrap()
            };
            w.set_hold(Some("m"));
            if silent == 0 {
                let q = "DELETE FROM wasmkeep_shard_change";
                w.ctx("kv/m.0", true).exec(q, &[]).unwrap();
            } else {
                let step = RepairStep::Adopt {
                    shard: 0,
                    op: row.as_ref().unwrap().op.unwrap(),
                    how: Adopt::Forget,
                    version: w.map().version,
                };
                // At the question itself, or before it, where the keeper reads the map.
                if silent == 1 {
                    w.fence_fails.set(1);
                } else {
                    NO_ANSWER.with(|n| n.set(1));
                }
                let body = encode_step(&step).unwrap();
                let (status, _) = w.deliver(DRIVER, "kv/m.0", "repair", &body).unwrap();
                assert_eq!(status, 503);
                assert!(w.change_row("kv/m.0").is_some() && !serves_point(&w, "kv/m.0", point));
                let (status, _) = w.deliver(DRIVER, "kv/m.0", "repair", &body).unwrap();
                assert_eq!(status, 200);
            }
            w.set_hold(None);
            assert_eq!(put_at(&w, "kv/m.0", key, b"after"), 200, "{silent}");
            w.late_dir(&late);
            assert_eq!(w.map().entries.len(), 1, "the late call changed the map");
        }
    }
    assert!(met > 1, "{met}");
}
/// The same past the commit, with the map put back to before it: the source has asked for
/// its commit again, and that call is on its way while a repair cancels the change.
#[test]
fn a_commit_made_again_is_shut_out_before_the_target_drops_its_copy() {
    use crate::shard::repair::{Adopt, encode_step};
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let mut met = 0;
    for f in &film.frames {
        let w = live(f);
        let row = w.change_row("kv/m.0");
        let keeper = w.report(Some(SHARDS - 1)).keeper.and_then(|k| k.current);
        let Some(row) = row.filter(|c| c.step == Step::Sealed) else {
            continue;
        };
        if keeper.is_none_or(|g| g.state != "granted") {
            continue;
        }
        met += 1;
        // Just before the commit, the map is the one that a restore gives after it: the
        // source and the keeper know that it was made.
        let made = "UPDATE wasmkeep_shard_change SET step = 'committed', version = 2";
        w.ctx("kv/m.0", true).exec(made, &[]).unwrap();
        let made = "UPDATE wasmkeep_shard_grants SET state = 'committed', version = 2 WHERE state = 'granted'";
        w.ctx(KEEPER, true).exec(made, &[]).unwrap();
        let late = {
            let q = "SELECT change FROM wasmkeep_shard_grants WHERE state = 'committed'";
            let rows = w.ctx(KEEPER, true).query(q, &[]).unwrap();
            let bytes = node::blob(rows[0].first()).unwrap();
            crate::shard::keeper::decode_change(&bytes).unwrap()
        };
        w.set_hold(Some("m"));
        let step = RepairStep::Adopt {
            shard: 0,
            op: row.op.unwrap(),
            how: Adopt::Cancel,
            version: w.map().version,
        };
        let body = encode_step(&step).unwrap();
        let (status, _) = w.deliver(DRIVER, "kv/m.0", "repair", &body).unwrap();
        assert_eq!(status, 200);
        w.late_dir(&late);
        assert_eq!(w.map().entries.len(), 1, "the late call changed the map");
        w.set_hold(None);
        runs_all(&w, 100);
        assert!(all_served(&w));
    }
    assert!(met > 0, "{met}");
}
/// The same, and the commit lands at any moment of the repair, not only at its end; and
/// the directory is slow at any one of its answers. The range has a server in the end, with
/// the rows of all.
#[test]
fn a_commit_that_lands_in_the_middle_of_a_repair_leaves_the_range_served() {
    use super::repairs::{drops_aside, repair_once};
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let point = directory::point(&film.keys[0]);
    let (parts, part) = whole_part_of(400);
    let (mut n, mut landed, mut made, mut waited) = (0, 0, 0, 0);
    for (at, f) in film.frames.iter().enumerate() {
        let sealed = live(f)
            .change_row("kv/m.0")
            .is_some_and(|c| c.step == Step::Sealed);
        let report = live(f).report(Some(SHARDS - 1));
        let granted = report.keeper.and_then(|k| k.current);
        if !sealed || granted.is_none_or(|g| g.state != "granted") {
            continue;
        }
        for back in &film.frames[..at] {
            for (lands, slow) in (1..60).flat_map(|l| (0..4).map(move |s| (l, s))) {
                n += 1;
                if n % parts != part {
                    continue;
                }
                let w = live(f);
                let late = {
                    let q = "SELECT change FROM wasmkeep_shard_grants WHERE state = 'granted'";
                    let rows = w.ctx(KEEPER, true).query(q, &[]).unwrap();
                    let bytes = node::blob(rows[0].first()).unwrap();
                    crate::shard::keeper::decode_change(&bytes).unwrap()
                };
                w.put_back("kv/m.1", &back.buckets["kv/m.1"]);
                let before = w.rows();
                w.fence_fails.set(slow);
                w.dir_late.borrow_mut().push(late);
                w.lands_after.set(lands);
                let _ = repair_once(&w);
                let landed_now = w.map().entries.len() > 1;
                w.fence_fails.set(0);
                w.lands_after.set(1);
                let mut end = repair_and_lift(&w);
                // Made before the plan: it waits for the target's older rows, as `check`
                // says, and the source has all of the range behind its fence.
                if end.contains("blocked") {
                    waited += 1;
                    let lo = w.change_row("kv/m.0").unwrap().lo;
                    drops_aside(&w, 1, lo);
                    end = repair_and_lift(&w);
                }
                runs_all(&w, 200);
                landed += 1;
                made += u64::from(landed_now);
                let context = format!("lands after {lands}, slow {slow}: {end}");
                assert!(all_served(&w), "nobody serves {point:x}: {context}");
                let gone = super::repairs::gone(&w, &before);
                assert!(gone.is_empty(), "{gone:?}: {context}");
            }
        }
    }
    eprintln!("{landed} histories, in {made} the change was made, {waited} waited");
    assert!(landed > 20 && made > 0, "{landed} {made}");
}
/// A target put back to the middle of its copy, once its change is long over: the
/// map names it for the range, and it has a part of the rows. It serves none.
#[test]
fn an_unfinished_copy_is_never_served_after_a_restore() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    let whole = live(last).held_by("kv/m.1").len();
    let mut met = 0;
    for f in &film.frames {
        let w = live(f);
        let copies = w
            .change_row("kv/m.1")
            .is_some_and(|c| c.side == Side::Target && c.step == Step::Incoming && c.sealed == 0);
        // With every row there, and no seal, nothing would be missing.
        if !copies || !(1..whole).contains(&w.held_by("kv/m.1").len()) {
            continue;
        }
        met += 1;
        let w = restored_with(small(), 7, last, &[("kv/m.1", f)]);
        let part = w.held_by("kv/m.1");
        runs_all(&w, 100);
        assert_eq!(state_of(&w, "kv/m.1", HALF), Some(State::Aside));
        assert_eq!(w.held_by("kv/m.1"), part, "kept, for the operator");
    }
    assert!(met > 0);
}
/// A source put back to where it had deleted a part of what it gave away, beside a
/// map from before that change, which gives the range to it: it does not serve
/// what is left, and `check` says that nobody does.
#[test]
fn a_range_half_cleaned_is_never_served_after_a_restore() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    let above = |w: &World| {
        let held = w.held_by("kv/m.0");
        held.keys().filter(|k| directory::point(k) >= HALF).count()
    };
    let whole = above(&live(&film.frames[0]));
    let mut met = 0;
    for f in &film.frames {
        let w = live(f);
        let cleans = w
            .change_row("kv/m.0")
            .is_some_and(|c| c.side == Side::Source && c.step == Step::Cleaning);
        if !cleans || !(1..whole).contains(&above(&w)) {
            continue;
        }
        met += 1;
        let back = [("kv/m.0", f), ("directory", &film.frames[0])];
        let w = restored_with(small(), 7, last, &back);
        let left = above(&w);
        runs_all(&w, 100);
        let end = repair_and_lift(&w);
        runs_all(&w, 100);
        assert_eq!(state_of(&w, "kv/m.0", HALF), Some(State::Aside), "{end}");
        assert_eq!(above(&w), left, "{end}");
        assert!(!end.starts_with("ok"), "{end}");
    }
    assert!(met > 0);
}
/// The directory runs code of before, and says no incarnation. It is put back to
/// before a split, and so is the split's source. Only the version that the keeper
/// has seen tells: it answers nothing of that map, or the source would serve the
/// range beside its target.
#[test]
fn a_map_of_an_older_directory_goes_back_and_the_keeper_answers_nothing() {
    let film = film(700, Second::None);
    let (first, last) = (&film.frames[0], film.frames.last().unwrap());
    OLD_DIR.with(|o| o.set(true));
    let w = restored_with(small(), 7, last, &[]);
    w.dir_back(&first.dir);
    w.put_back("kv/m.0", &first.buckets["kv/m.0"].clone());
    runs_all(&w, 60);
    let (source, target) = (
        serves_point(&w, "kv/m.0", HALF),
        serves_point(&w, "kv/m.1", HALF),
    );
    OLD_DIR.with(|o| o.set(false));
    assert_eq!((source, target), (false, true));
}
/// The shard that serves the range runs an SDK before 0.19 and says neither time
/// who it is: a drop of rows aside beside it goes through.
#[test]
fn a_drop_beside_a_shard_of_an_older_sdk_goes_through() {
    let film = film(700, Second::None);
    let last = film.frames.last().unwrap();
    let w = restored_with(small(), 7, last, &[("kv/m.0", &film.frames[0])]);
    runs_all(&w, 50);
    w.set_hold(Some("m"));
    w.older.borrow_mut().insert("kv/m.1".into());
    let drop = crate::shard::auto::AsideHow::Drop {
        rows: 0,
        of: String::new(),
    };
    super::super::clear_aside(&w, (0, HALF), drop).unwrap();
    let above = |k: &&Vec<u8>| directory::point(k) >= HALF;
    assert_eq!(w.held_by("kv/m.0").keys().filter(above).count(), 0);
}
/// The last change of the map was another owner's, and its name is no number: a
/// keeper does not know whether it has ended, and only a repair may say so.
#[test]
fn a_change_whose_name_is_no_number_has_not_ended() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    let mut dir = w.dir.borrow().clone().unwrap();
    dir.last_op = Some("by-another-owner".into());
    *w.dir.borrow_mut() = Some(dir);
    let word = |w: &World| {
        let ask = crate::shard::keeper::Named::ask(0, None);
        let (s, b) = w.deliver("kv/m.1", KEEPER, "named", &ask).unwrap();
        assert_eq!(s, 200);
        crate::shard::keeper::Named::decode(&b).unwrap().pending
    };
    use crate::shard::keeper::Pending;
    assert_eq!(word(&w), Pending::Unknown, "said to have ended");
    // One that comes back meanwhile stays closed.
    let copy = w.bucket_of("kv/m.1");
    w.put_back("kv/m.1", &copy);
    runs_all(&w, 50);
    assert!(!serves_point(&w, "kv/m.1", HALF));
    assert!(repair_and_lift(&w).starts_with("ok"));
    runs_all(&w, 50);
    assert_eq!(word(&w), Pending::Ended);
    assert!(all_served(&w));
}
/// The directory deleted, and not set up again yet: `raise` says that, and not that
/// its code is old.
#[test]
fn a_raise_says_that_the_directory_has_no_map() {
    let film = film(700, Second::None);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    w.set_hold(Some("m"));
    let read = w.report(Some(SHARDS - 1));
    let raise = crate::shard::repair::Raise {
        op: 5,
        shard: 2,
        read: Some(crate::shard::repair::Read {
            map: 2,
            directory: read.keeper.as_ref().unwrap().directory.clone(),
            keeper: None,
            runs: None,
            takes: None,
        }),
    };
    *w.dir.borrow_mut() = None;
    let (s, why) = w.deliver(DRIVER, KEEPER, "raise", &raise.encode()).unwrap();
    let why = String::from_utf8(why).unwrap();
    assert!(s == 409 && why.contains("has no map"), "{s} {why}");
}

/// The first event after a restore is a listing: it shows no key of a range that
/// the shard gave away since, or that nobody has told it it has.
#[test]
fn a_listing_as_the_first_event_shows_nothing_given_away() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    let moved = w.held_by("kv/m.1").len();
    assert!(moved > 0);
    // Put back with no event at all yet.
    w.lives.set(false);
    w.put_back("kv/m.0", &film.frames[0].buckets["kv/m.0"]);
    w.lives.set(true);
    let (s, body) = mapped::list_request(&mut w.ctx("kv/m.0", false), b"", None, 1_000).unwrap();
    // Whether refused or answered, no key and no range of the upper half.
    let shown = if s == 200 {
        let (ranges, keys) = crate::kv::decode_listing(&body).unwrap();
        let upper = |r: &(u64, Option<u64>)| r.1.is_none_or(|h| h > HALF);
        assert!(
            !ranges.iter().any(upper),
            "it says that it serves {ranges:?}"
        );
        keys.iter().filter(|k| directory::point(k) >= HALF).count()
    } else {
        0
    };
    assert!(
        s != 200 || shown == 0,
        "{shown} keys of a range that it gave away"
    );
}
/// A keeper that was put back has its policy's alarm as its first event: it reads
/// no shard and starts nothing.
#[test]
fn an_alarm_as_the_keepers_first_event_starts_nothing() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let film = film(700, Second::None);
    let w = restored_with(small(), 7, film.frames.last().unwrap(), &[]);
    let policy = crate::shard::auto::Policy {
        interval_ms: 40,
        split_above: 60,
        merge_below: 1,
        merge_after: 1,
        gap_ms: 40,
        max_shards: 5,
        min_shards: 1,
        reopen_limit: 3,
        max_numbers: 5,
    };
    crate::shard::auto::set_policy(&mut w.ctx(KEEPER, true), policy).unwrap();
    w.ctx(KEEPER, true).flush().unwrap();
    let copy = w.bucket_of(KEEPER);
    w.lives.set(false);
    w.put_back(KEEPER, &copy);
    w.lives.set(true);
    w.now.set(w.now.get() + 100_000);
    w.fire(KEEPER);
    let asked = (0..3).any(|n| w.change_row(&shard(n)).is_some());
    assert!(!asked, "a keeper that was put back started a change");
}

also_gated!(
    a_slow_commit_lands_after_its_source_was_put_back,
    an_answer_given_again_lets_no_shard_serve,
    a_clock_lets_no_shard_serve,
    a_closed_range_waits_for_the_keeper,
    a_held_range_is_released_only_where_the_map_says,
    a_map_put_back_alone_goes_forward_again,
    a_map_put_back_alone_has_nothing_moved,
    an_open_that_names_no_copy_opens_none_that_was_put_back,
    a_repair_sets_every_other_server_aside_before_a_shard_opens,
    every_combination_of_steps_of_two_splits,
    every_combination_of_steps_of_a_split_merged_back,
    every_combination_of_steps_ends_repaired,
    a_late_call_to_an_actor_put_back_takes_nothing,
    one_restore_at_each_step_ends_without_an_operator,
    a_node_that_says_no_incarnation_serves_no_shard,
    a_first_shard_born_again_serves_nothing_of_others,
    a_repair_from_before_0_19_confirms_no_keeper,
    a_keeper_that_dies_before_its_own_note_finds_it_in_the_map,
    a_repair_takes_out_the_note_of_no_running_change,
    one_actor_put_back_twice_ends_repaired,
    the_directory_and_a_member_put_back_in_turn_end_repaired,
    the_directory_and_the_target_put_back_end_repaired,
    a_last_write_on_a_shard_that_was_put_back_is_told,
    the_whole_map_put_back_twice_ends_repaired,
    any_actors_put_back_or_deleted_twice_end_repaired,
    a_new_keeper_over_a_map_that_lived_gives_no_old_number,
    a_number_of_the_past_opens_no_old_copy,
    a_change_is_not_made_in_another_map_of_the_same_version,
    a_drop_is_for_the_rows_that_were_read,
    the_list_says_which_keys,
    a_map_whose_changes_were_all_cancelled_has_lived,
    a_keeper_over_a_map_that_looks_new_is_set_up_only_with_the_first_shards_word,
    a_setup_whose_caller_died_between_its_steps_ends_at_the_next,
    two_setups_at_once_make_one_confirmed_keeper,
    a_setup_of_a_map_that_lives_asks_nobody,
    a_keeper_without_its_map_is_told_and_made_again,
    a_list_is_accepted_once,
    rows_written_between_two_holds_are_not_accepted_yet,
    a_list_with_rows_that_expire_can_be_accepted,
    a_list_that_0_19_kept_is_asked_for_again,
    an_operator_who_stops_at_the_list_has_no_old_rows_served,
    an_operator_who_stops_at_the_list_has_no_key_read_as_absent,
    a_commit_without_the_list_deletes_nothing_that_was_on_it,
    a_target_that_only_lacks_rows_gets_them,
    a_repair_of_a_map_that_is_not_held_asks_for_nothing,
    a_shard_that_was_put_back_gives_no_version_again,
    a_shard_that_is_named_again_gives_no_version_that_another_gave,
    a_source_that_the_map_names_again_serves,
    a_source_that_the_map_names_again_serves_though_its_target_had_opened,
    a_source_that_the_map_names_again_serves_though_its_target_says_open,
    a_source_does_not_serve_beside_a_target_that_does_not_know_of_its_restore,
    a_source_that_only_lacks_rows_loses_none,
    a_change_waits_for_the_rows_that_its_target_kept,
    a_change_that_waits_ends_if_the_map_gives_the_range_back,
    a_range_that_a_repair_takes_back_leaves_the_rest_serving,
    a_step_for_a_change_that_ended_takes_no_range_that_serves,
    the_keeper_takes_the_change_that_waits_and_not_a_later_leftover,
    a_shard_that_serves_by_a_later_map_is_not_stopped_unasked,
    a_change_that_is_ended_before_the_keeper_is_confirmed_serves_nothing_yet,
    the_hold_lifted_after_any_step_serves_nothing_older,
    a_raise_is_for_the_keeper_that_was_read,
    the_directory_put_back_and_forward_again_ends_repaired,
    a_keeper_that_dies_while_it_is_set_up_is_not_trusted,
    a_shard_that_waits_asks_the_keeper_once_a_second_whatever_its_clients_do,
    a_move_whose_source_or_target_is_put_back_ends,
    a_commit_that_lands_after_its_grant_ended_changes_nothing,
    a_commit_that_lands_after_a_repair_cancelled_it_changes_nothing,
    a_source_that_forgets_its_change_serves_only_once_its_commit_is_shut_out,
    a_commit_made_again_is_shut_out_before_the_target_drops_its_copy,
    a_commit_that_lands_in_the_middle_of_a_repair_leaves_the_range_served,
    an_unfinished_copy_is_never_served_after_a_restore,
    a_range_half_cleaned_is_never_served_after_a_restore,
    a_map_of_an_older_directory_goes_back_and_the_keeper_answers_nothing,
    a_drop_beside_a_shard_of_an_older_sdk_goes_through,
    a_change_whose_name_is_no_number_has_not_ended,
    a_raise_says_that_the_directory_has_no_map,
    a_listing_as_the_first_event_shows_nothing_given_away,
    an_alarm_as_the_keepers_first_event_starts_nothing,
);
