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
        if set("DELETES") && rng.chance(often * 0.5) {
            let k = keys[rng.below(keys.len() as u64) as usize].clone();
            let to =
                r.w.map()
                    .lookup(directory::point(&k))
                    .unwrap()
                    .target
                    .clone();
            let op = KeyOp::Delete {
                expect: Expect::Any,
                durable: true,
            };
            let _ = r.w.client(&to, &k, op);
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
fn films(seeds: std::ops::Range<u64>) -> Vec<Film> {
    let kinds = [Second::None, Second::Back, Second::Third];
    seeds
        .flat_map(|seed| kinds.map(|k| film(700 + seed, k)))
        .collect()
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
/// A repair either answers a report, or refuses because the newest rows are on
/// no shard that serves them, which only a restore mends. Any other error is a
/// fault of the repair, and no end.
fn left_to_the_operator(r: &Result<Report, Error>) {
    if let Err(e) = r {
        let lost = |m: &String| m.starts_with("lost ") || m.starts_with("stale ");
        let lost = matches!(e, Error::Refused(m) if lost(m));
        assert!(lost, "a repair fails: {e}");
    }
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
            r => {
                left_to_the_operator(&r);
                Ended::Held
            }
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
                left_to_the_operator(&r);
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
/// over. Before 0.19 the repair then deleted the newest rows, moved the old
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

/// The same, once the source has begun to clean: what it deleted is on no
/// shard that serves, and `check` says so though a shard serves the range
/// with old rows (`lost`, seed 2003599 of the long histories). A repair
/// waits for the operator. Both ways out of the advice are walked: the
/// target put back to after it opened, which brings every row back; and, its
/// history gone, the directory put back to the shard that serves, the rows
/// left on the source then set aside and written again.
#[test]
fn a_range_lost_behind_an_old_copy_is_told_and_both_ways_out_end() {
    let from = HALF + HALF / 4;
    let film = film(700, Second::Third);
    let cleaning = |i: &usize| {
        let row = live(&film.frames[*i]).change_row("kv/m.1");
        row.is_some_and(|c| c.op == Some(2) && c.step == Step::Cleaning)
    };
    let lives: Vec<_> = (0..film.frames.len()).filter(cleaning).collect();
    let (first, last) = (lives[0], lives[lives.len() - 1]);
    for (now, keeper) in [(first, true), (first, false), (last, true), (last, false)] {
        let truth = live(&film.frames[now]);
        let mut ledger = Ledger::new(&film.frames[..=now]);
        for k in &film.keys {
            let named = truth
                .map()
                .lookup(directory::point(k))
                .unwrap()
                .target
                .clone();
            let value = value_at(&truth, &named, k).map(|v| v.1);
            ledger.last.insert(k.clone(), value);
        }
        let past = [0, 1, 2].map(|n| {
            let all = film.frames[..=now].iter();
            (
                shard(n),
                all.map(|f| f.buckets[&shard(n)].clone())
                    .collect::<Vec<_>>(),
            )
        });
        let past = BTreeMap::from(past);
        let maps: Vec<_> = film.frames[..=now].iter().map(|f| f.dir.clone()).collect();
        for forgot in [false, true] {
            let old = film.quiet[0];
            let mut back = vec![("kv/m.0", old), ("kv/m.2", old)];
            back.extend(keeper.then_some((KEEPER, old)));
            let context = format!("live {now} {back:?} forgot {forgot}");
            let (w, r, lost) = film.repaired(&film.frames[now], &back);
            assert!(!lost, "{context}");
            assert!(matches!(r, Err(Error::Refused(_))), "{context}: {r:?}");
            let left = w.held_by("kv/m.1");
            let report = w.report(Some(SHARDS - 1));
            let told =
                |l: &Line| matches!(l, Line::Lost { shard: 1, op: 2, lo, .. } if *lo == from);
            assert!(
                report.lines.iter().any(told),
                "{context}: {:?}",
                report.lines
            );
            let mut operator = Operator {
                w: &w,
                held: true,
                past: &past,
                maps: &maps,
                times: &[],
                forgot,
                exports: BTreeMap::new(),
            };
            let mut trace = Vec::new();
            let end = operator.follow(&mut trace);
            assert!(end.starts_with("clean"), "{context}: {end} {trace:#?}");
            operator.write_again(&ledger);
            let answers = ledger.answers(&w, &film.keys);
            assert_eq!(
                (answers.wrong, answers.unserved),
                (0, 0),
                "{context}: {trace:#?}"
            );
            if !forgot {
                assert_eq!(answers, Answers::default(), "{context}: {trace:#?}");
            }
            // What the source still had is served again, either way.
            for (k, v) in left.iter().filter(|(k, _)| directory::point(k) >= from) {
                let named = w.map().lookup(directory::point(k)).unwrap().target.clone();
                let now = value_at(&w, &named, k).map(|n| n.1);
                let last = ledger.last[k].as_ref();
                assert!(
                    last != Some(&v.1) || now.as_ref() == last,
                    "{context}: {k:?}"
                );
            }
        }
    }
}

/// The advice walked to its end from a held map: clean, and every key
/// answered by the shard the map names.
fn walked(film: &Film, now: usize, w: &World, context: &str) {
    let frames = &film.frames[..=now];
    let past = [0, 1, 2].map(|n| {
        let all = frames.iter().map(|f| f.buckets[&shard(n)].clone());
        (shard(n), all.collect::<Vec<_>>())
    });
    let maps: Vec<_> = frames.iter().map(|f| f.dir.clone()).collect();
    let mut operator = Operator {
        w,
        held: true,
        past: &BTreeMap::from(past),
        maps: &maps,
        times: &[],
        forgot: false,
        exports: BTreeMap::new(),
    };
    operator.hold(true);
    let mut trace = Vec::new();
    let end = operator.follow(&mut trace);
    assert!(end.starts_with("clean"), "{context}: {end} {trace:#?}");
    let map = w.map();
    for k in &film.keys {
        let p = directory::point(k);
        let served = serves_point(w, &map.lookup(p).unwrap().target, p);
        assert!(served, "{context}: {k:?} {trace:#?}");
    }
}

/// The schedule of #943 with the source at every step past its commit, the
/// last one too, when it has cleaned and holds no range any more; without the
/// keeper, or with the directory put back instead. A repair never fails but
/// to say that a range is lost, and the advice never says to repair where a
/// repair does nothing: it ends.
///
/// A source whose `open` found no answer ends its event at the commit, and
/// that is what its bucket has, in any class. The film has no such moment by
/// itself, but with a gate, where the call is flushed for: it is made here.
#[test]
fn a_change_past_its_commit_ends_whatever_is_put_back_beside_it() {
    let names = Names::new("kv", "m");
    let film = film(900, Second::Third);
    let mut met = BTreeSet::new();
    let unopened = |now: usize| {
        let w = live(&film.frames[now]);
        let sealed =
            |c: change::ChangeRow| c.step == Step::Sealed && c.peer.as_deref() == Some("kv/m.2");
        if !w.change_row("kv/m.1").is_some_and(sealed) {
            return None;
        }
        let lost = |op: &str| {
            if op == "open" {
                Fate::LostBefore
            } else {
                Fate::Deliver
            }
        };
        faults_off_but(&w, Box::new(move |_, _, op, _| lost(op)));
        w.fire("kv/m.1");
        w.faults(false);
        let committed = |c: change::ChangeRow| c.step == Step::Committed;
        w.change_row("kv/m.1")
            .is_some_and(committed)
            .then(|| now_of(&w))
    };
    let moments = (0..film.frames.len()).flat_map(|now| {
        let both = [Some(film.frames[now].clone()), unopened(now)];
        both.into_iter().flatten().map(move |f| (now, f))
    });
    for (now, frame) in moments {
        let w = live(&frame);
        let step = w.change_row("kv/m.1").map(|c| c.step);
        let past = [Step::Committed, Step::Cleaning, Step::Finishing];
        let Some(step) = step.filter(|s| past.contains(s)) else {
            continue;
        };
        if !w.map().entries.iter().any(|e| e.target == "kv/m.2") {
            continue;
        }
        met.insert(step.as_str());
        let (old, split) = (film.quiet[0], film.quiet[film.quiet.len() / 2].min(now - 1));
        for back in [
            vec![("kv/m.0", old), ("kv/m.2", old), (KEEPER, old)],
            vec![("kv/m.0", old), ("kv/m.2", split), ("directory", old)],
            vec![("kv/m.0", old), ("kv/m.2", split), ("directory", split)],
            vec![("kv/m.2", split), (KEEPER, old)],
            vec![("kv/m.0", old), ("kv/m.2", split)],
        ] {
            let context = format!("live {now} {step:?} {back:?}");
            let (w, r, lost) = film.repaired(&frame, &back);
            assert!(!lost, "{context}");
            left_to_the_operator(&r);
            let report = w.report(Some(SHARDS - 1));
            let advice = crate::shard::advice::advice(&names, &report);
            if let Some(next) = advice
                .last()
                .filter(|t| t.starts_with("Next: Admin::repair("))
            {
                let rows = report.lines.clone();
                let _ = repair_once(&w);
                let then = w.report(Some(SHARDS - 1)).lines;
                assert_ne!(then, rows, "{context}: a repair that does nothing: {next}");
            }
            // Its rows gone, the source still says where the rest can be.
            let map_too = back.contains(&("directory", old));
            if step == Step::Finishing && map_too {
                let report = w.report(Some(SHARDS - 1));
                let advice = crate::shard::advice::advice(&names, &report).join("\n");
                assert!(
                    advice.contains("the history of the shard")
                        || advice.contains("forward to a point where it gave the range to"),
                    "{context}: {advice}"
                );
            }
            walked(&film, now, &w, &context);
        }
    }
    assert!(
        ["committed", "cleaning", "finishing"]
            .iter()
            .all(|s| met.contains(s)),
        "{met:?}"
    );
}

/// Three changes of one range: it goes to another shard, a part of it to a
/// third, and the rest comes back. The map then names the first source for a
/// part of what it once gave away. Put back into that first change, it gives
/// up what is another's and serves the rest: it does not ask for ever, and
/// the advice does not go in a circle.
#[test]
fn a_source_named_for_a_part_of_its_old_range_serves_that_part() {
    for step in [Step::Copying, Step::Closed, Step::Cleaning] {
        for held in [false, true] {
            let mut r = Run::new(62, small());
            let keys = upper_keys(&r);
            for k in &keys {
                put_known(&mut r, k, b"v");
            }
            let s = split_half(&mut r);
            r.w.faults(false);
            let mut copy = None;
            if step == Step::Closed {
                // One alarm goes through it: seen in the bucket.
                FILM.with_borrow_mut(|f| *f = Some(Vec::new()));
                assert!(r.go(5_000, 0));
                let film = FILM.with_borrow_mut(Option::take).unwrap();
                let closed = film.iter().find(|f| {
                    let row = live(f).change_row(&s);
                    row.is_some_and(|c| c.step == Step::Closed && c.sealed != c.round)
                });
                copy = closed.map(|f| f.buckets[&s].clone());
            } else {
                until(&r.w, &s, step.as_str(), &|| {
                    r.w.change_row(&s).is_some_and(|c| c.step == step)
                });
                r.w.ctx(&s, true).flush().unwrap();
                copy = copy.or_else(|| Some(r.w.bucket_of(&s)));
                assert!(r.go(5_000, 0));
            }
            let copy = copy.expect("the step was in the bucket");
            let at = HALF + HALF / 4;
            r.start(HALF, Kind::Split { at }).unwrap();
            assert!(r.go(5_000, 0));
            let keep = directory::Keep::Left;
            r.start(HALF, Kind::Merge { keep }).unwrap();
            assert!(r.go(5_000, 0));
            let mut ledger = Ledger::default();
            for k in &keys {
                put_known(&mut r, k, b"newest");
                ledger.wrote(k, None, Some(b"newest"));
            }
            r.w.ctx(&s, true).flush().unwrap();
            let w = &r.w;
            let latest = w.bucket_of(&s);
            let context = format!("{step:?} held {held}");
            w.set_hold(held.then_some("m"));
            w.put_back(&s, &copy);
            runs(w, &s);
            let past = BTreeMap::from([(s.clone(), vec![latest])]);
            let mut operator = Operator {
                times: &[],
                w,
                held,
                past: &past,
                maps: &[],
                forgot: false,
                exports: BTreeMap::new(),
            };
            let mut trace = Vec::new();
            let end = operator.follow(&mut trace);
            assert!(end.starts_with("clean"), "{context}: {end} {trace:#?}");
            let (mine, third) = (state_of(w, &s, 0), serves_point(w, "kv/m.2", at));
            assert_eq!((mine, third), (Some(State::Serving), true), "{context}");
            assert!(serves_point(w, &s, HALF), "{context}: its part");
            assert!(!serves_point(w, &s, at), "{context}: not the other's");
            operator.write_again(&ledger);
            let answers = ledger.answers(w, &keys);
            assert_eq!(
                (answers.wrong, answers.unserved),
                (0, 0),
                "{context}: {trace:#?}"
            );
        }
    }
}

/// The keeper has committed a change in the map, and its source has not
/// heard: the directory alone is put back to before it. Nothing in the
/// report is wrong, and the change goes on once the hold is lifted. It is
/// then made in the map again, so that the target it opens is the one named.
/// Not before a repair: until then the keeper goes by no map that was put back.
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
        let back = ("directory", film.quiet[0]);
        let end = film.all_at_once(now, &[back]);
        assert!(
            matches!(end, Ended::Clean | Ended::Held),
            "live {now}: {end:?}"
        );

        // Only for the change in progress: another never touches the map.
        let old = [(back.0, &film.frames[back.1])];
        let w = restored_with(small(), 7, &film.frames[now], &old);
        let op = w.change_row("kv/m.0").unwrap().op.unwrap();
        let none = "UPDATE wasmkeep_shard_keeper SET current = NULL";
        w.ctx(KEEPER, true).exec(none, &[]).unwrap();
        let map = w.dir.borrow().clone();
        let mut b = Writer::default();
        b.u64(op);
        let r = w.deliver("kv/m.0", KEEPER, "commit", &b.finish()).unwrap();
        assert!(matches!(r.0, 409 | 503), "live {now}: {r:?}");
        assert!(*w.dir.borrow() == map, "live {now}: the map changed");
    }
    assert!(met > 0);
}

/// What an operator does with a map whose keeper is not confirmed.
fn repaired_and_lifted(w: &World) {
    let report = super::super::repairs::repair_once(w).unwrap();
    assert!(report.clean(), "{:?}", report.lines);
    w.set_hold(None);
}

/// The map and a third shard are put back to when that shard had the range,
/// with no hold, while a change of it is about to commit. The commit fails, and
/// the source does not serve again beside the shard the map names: not while the
/// keeper waits for a repair, nor after it.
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
        assert_eq!(state_of(&w, "kv/m.1", from), Some(State::Closed));
        assert_eq!(state_of(&w, "kv/m.0", 0), Some(State::Closed));
        repaired_and_lifted(&w);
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

/// A target opened the range, and its source is put back to before its seal.
/// So is the map, to when a third shard had the range: the keeper cannot make
/// the change there again, and says so each time. The source takes that for an
/// answer, not for a fault to wait out: once a repair has confirmed the keeper,
/// it sets its range aside, the change ends, and the advice too.
#[test]
fn a_change_that_the_map_cannot_make_again_ends() {
    let film = film(700, Second::Third);
    let (last, old) = (film.frames.len() - 1, film.quiet[0]);
    let source = film.frames.iter().rfind(|f| {
        let row = live(f).change_row("kv/m.1");
        row.is_some_and(|c| c.side == Side::Source && c.step == Step::Closed)
    });
    // The target open, the change not over.
    let now = film.frames.iter().rposition(|f| {
        let row = live(f).change_row("kv/m.2");
        row.is_some_and(|c| c.step == Step::Open)
    });
    let (source, now) = (source.unwrap(), now.unwrap());
    let map = &film.frames[old];
    let w = restored_with(
        small(),
        7,
        &film.frames[now],
        &[("kv/m.1", source), ("directory", map)],
    );
    let before = Ledger::facts(&w);
    settle(&w);
    let from = HALF + HALF / 4;
    assert_eq!(state_of(&w, "kv/m.1", from), Some(State::Closed));
    // The range the map now names a third shard for is the operator's.
    super::super::repairs::repair_once(&w).unwrap();
    w.set_hold(None);
    settle(&w);
    assert!(w.change_row("kv/m.1").is_none(), "the change is over");
    assert_eq!(state_of(&w, "kv/m.1", from), Some(State::Aside));
    assert!(film.ledger.gone(&before, &w).is_empty());
    walked(&film, last, &w, "the map put back");
}

/// A split, then another that gave a part of its range to a third shard.
/// Both shards of the first are put back into it, the copy sealed and not
/// open, with no hold. The source says `open`, and the target would serve
/// the whole range again, beside the third shard. It opens nothing that the
/// map gives another: no point is ever served twice, and the advice ends.
#[test]
fn a_copy_of_a_change_long_over_opens_only_where_the_map_names_its_shard() {
    let film = film(700, Second::Third);
    let last = film.frames.last().unwrap();
    let from = HALF + HALF / 4;
    let row = |f: &Frame, name: &str| live(f).change_row(name);
    // A sealed copy of the first change, not open.
    let copy = film.frames.iter().rfind(|f| {
        let row = row(f, "kv/m.1");
        row.is_some_and(|c| c.op == Some(1) && c.step == Step::Incoming && c.sealed > 0)
    });
    let copy = copy.unwrap();
    let mut met = BTreeSet::new();
    for source in &film.frames {
        let Some(c) = row(source, "kv/m.0").filter(|c| c.op == Some(1) && c.sealed == c.round)
        else {
            continue;
        };
        let back = [("kv/m.0", source), ("kv/m.1", copy)];
        let w = restored_with(small(), 7, last, &back);
        let context = format!("the source at {:?}", c.step);
        let before = Ledger::facts(&w);
        for _ in 0..80 {
            let Some((at, name)) = w.next_alarm() else {
                break;
            };
            w.now.set(w.now.get().max(at) + 7);
            w.fire(&name);
            let twice = [0, HALF, from, u64::MAX].into_iter().find(|p| {
                let serves = |n: &u64| serves_point(&w, &shard(*n), *p);
                (0..SHARDS).filter(serves).count() > 1
            });
            assert_eq!(twice, None, "{context}: after {name}");
        }
        assert!(serves_point(&w, "kv/m.2", from), "{context}");
        assert!(film.ledger.gone(&before, &w).is_empty(), "{context}");
        walked(&film, film.frames.len() - 1, &w, &context);
        met.insert(c.step.as_str());
    }
    for step in ["sealed", "cleaning", "finishing"] {
        assert!(met.contains(step), "{step}: {met:?}");
    }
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

/// A source deletes on the `200` to its `open`, so each thing that `open`
/// says of the copy counts: its round, its range, its last page. Told of
/// another, a target neither opens a sealed copy nor says that its open one
/// is that one; and it says `200` only once the bucket has it.
#[test]
fn an_open_is_answered_only_for_the_very_copy_it_names() {
    let (f, committed, _) = committed_not_open();
    let (s, t) = (shard(0), shard(1));
    let w = restored_with(small(), 61, &f[committed], &[]);
    let row = w.change_row(&s).unwrap();
    let last = row.last_id[16..32].to_vec();
    let body = |round: u64, lo: u64, hi: Option<u64>, id: &[u8]| {
        let mut b = Writer::default();
        b.u64(row.op.unwrap()).u64(round).u64(row.version.unwrap());
        b.u64(lo).u64(u64::from(hi.is_some())).u64(hi.unwrap_or(0));
        b.bytes(id);
        b.finish()
    };
    let right = body(row.round, row.lo, row.hi, &last);
    let wrong = [
        ("the round", body(row.round + 1, row.lo, row.hi, &last)),
        ("the start", body(row.round, row.lo + 1, row.hi, &last)),
        ("the end", body(row.round, row.lo, Some(u64::MAX), &last)),
        ("the last page", body(row.round, row.lo, row.hi, &[7; 16])),
    ];
    let ask = |w: &World, body: &[u8]| w.deliver(&s, &t, "open", body).unwrap();
    for (what, body) in &wrong {
        let r = ask(&w, body);
        assert!(
            r.0 == 409 && r.1.starts_with(b"not sealed"),
            "{what}: {r:?}"
        );
        assert_eq!(state_of(&w, &t, HALF), Some(State::Incoming), "{what}");
    }
    // Not yet in the bucket: no answer to delete on, whichever upload of the
    // call is the late one.
    let mut met = [0, 0];
    for seed in 0..40 {
        let w = restored_with(small(), seed, &f[committed], &[]);
        w.f.borrow_mut().p.uploading = 0.5;
        w.f.borrow_mut().on = true;
        let said = ask(&w, &right).0;
        let there = bucket_ranges(&w.bucket_of(&t));
        let there = there.iter().any(|r| r.state == State::Serving);
        assert!(there || said == 503, "seed {seed}: {said}");
        met[usize::from(there)] += 1;
    }
    assert!(met[0] > 0 && met[1] > 0, "{met:?}");
    assert_eq!(ask(&w, &right).0, 200);
    assert_eq!(state_of(&w, &t, HALF), Some(State::Serving));
    for (what, body) in &wrong {
        let r = ask(&w, body);
        assert!(r.0 == 409 && r.1.starts_with(b"other:"), "{what}: {r:?}");
    }
    assert_eq!(ask(&w, &right).0, 200, "and again for the right one");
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
        times: &[],
        w,
        held: false,
        past: &past,
        maps: &[],
        forgot: false,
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
    // Past the gap that it leaves after a change.
    w.now.set(w.now.get() + 1_000);
    w.actors[KEEPER].borrow_mut().alarm = Some(w.now.get());
    assert!(r.go(3_000, 0) || r.w.map().entries.len() > entries);
    assert!(r.w.map().entries.len() > entries, "the policy splits");
}

/// Any one to three actors, a change running now or not: no value is lost,
/// and once the hold is lifted over a clean map every key is served.
#[test]
fn several_actors_put_back_under_one_hold_lose_nothing() {
    let more = histories(1).div_ceil(500);
    let first = seeds(1).start;
    let films = films(first..first + more);
    let mut ends = BTreeMap::<_, u64>::new();
    // With a gate, history 71 is the one that found a copy made for nobody: kept
    // beside whatever part of them a run of its size takes.
    let found = gated::enabled()
        .then_some(71)
        .filter(|_| first == 0 && more == 1);
    for seed in seeds(120).chain(found) {
        let _seed = Seed(seed);
        let film = &films[(seed % films.len() as u64) as usize];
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

#[path = "model_serve.rs"]
mod serving;

also_gated!(
    a_repair_deletes_no_copy_that_its_target_does_not_hold,
    a_range_lost_behind_an_old_copy_is_told_and_both_ways_out_end,
    a_change_past_its_commit_ends_whatever_is_put_back_beside_it,
    a_source_named_for_a_part_of_its_old_range_serves_that_part,
    a_change_committed_in_a_map_put_back_since_is_made_there_again,
    a_source_whose_commit_fails_asks_the_map_before_it_serves_again,
    a_change_that_the_map_cannot_make_again_ends,
    a_copy_of_a_change_long_over_opens_only_where_the_map_names_its_shard,
    a_repair_cancels_a_change_towards_a_shard_that_waits_for_the_hold,
    an_open_is_answered_only_for_the_very_copy_it_names,
    three_restores_over_a_range_that_came_back_cost_no_row,
    several_actors_put_back_under_one_hold_lose_nothing,
);
