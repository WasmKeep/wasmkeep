//! Restores of a source in the middle of a change, held or not (ADR 0049,
//! amendment of 2026-12-22, "a copy belongs to one incarnation of its
//! source"): no call of another past of the source costs a row, and every
//! change ends, by itself or by a repair and the calls its report names.
use super::repairs::{
    Frame, frames_reopened, frames_with, put_known, repair_and_lift, restored_with, upper_keys,
};
use super::*;
use crate::shard::auto::AsideHow;

fn faults_off_but(w: &World, script: Script) {
    w.faults(true);
    let mut f = w.f.borrow_mut();
    f.p = Probs::default();
    f.script = Some(script);
}
fn later(w: &World) {
    w.now.set(w.now.get() + 100_000);
}
fn histories(n: u64) -> u64 {
    let seeds = std::env::var("WASMKEEP_SHARD_SEEDS").ok();
    seeds.and_then(|s| s.parse().ok()).unwrap_or(n)
}
/// The row, or its absence, as `(version, value)`.
fn value_at(w: &World, name: &str, key: &[u8]) -> Option<(u64, Vec<u8>)> {
    w.held_by(name).get(key).cloned()
}

// ---- directed schedules ----

/// A split of a map of one shard whose pages hold one row, stopped once the
/// target holds the first; `before` is the source at that moment.
struct Copying {
    r: Run,
    source: String,
    target: String,
    keys: Vec<Vec<u8>>,
    before: Snapshot,
}
fn copying() -> Copying {
    let config = Config {
        page_rows: 1,
        clean_rows: 100,
        give_up_after_ms: 0,
        close_budget_ms: 1_000_000_000,
        ..small()
    };
    let mut r = Run::new(100, config);
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"before");
    }
    let source = split_half(&mut r);
    let target = shard(1);
    let c = |w: &World| w.change_row(&target).and_then(|c| c.have);
    for _ in 0..30 {
        if c(&r.w) == Some(1) {
            break;
        }
        later(&r.w);
        r.w.fire(&source);
    }
    assert_eq!(c(&r.w), Some(1), "the first page arrived");
    assert_eq!(r.w.change_row(&source).unwrap().step, Step::Copying);
    let before = r.w.bucket_of(&source);
    Copying {
        r,
        source,
        target,
        keys,
        before,
    }
}
impl Copying {
    fn write_all(&mut self, value: &[u8]) {
        for k in &self.keys.clone() {
            put_known(&mut self.r, k, value);
        }
    }
    /// The keys whose row at the target says `value`.
    fn at_target(&self, value: &[u8]) -> Vec<Vec<u8>> {
        let held = self.r.w.held_by(&self.target);
        let of = |k: &&Vec<u8>| held.get(*k).is_some_and(|v| v.1 == value);
        self.keys.iter().filter(of).cloned().collect()
    }
    fn run_source(&self, times: usize) {
        for _ in 0..times {
            if self.r.w.change_row(&self.source).is_none() {
                return;
            }
            later(&self.r.w);
            self.r.w.fire(&self.source);
        }
    }
    fn every_row_is_held(&self) {
        let (s, t) = (
            self.r.w.held_by(&self.source),
            self.r.w.held_by(&self.target),
        );
        for k in &self.keys {
            assert!(s.contains_key(k) || t.contains_key(k), "{k:?} on no shard");
        }
    }
}

/// A page of writes the restore takes back arrives just before the restored
/// source's cleanup: its row is the only one with them, and stays.
#[test]
fn a_page_delayed_across_a_restore_is_not_dropped_by_the_restored_source() {
    let mut c = copying();
    c.write_all(b"newer");
    faults_off_but(
        &c.r.w,
        Box::new(|_, _, op, _| match op {
            "page" => Fate::Late,
            _ => Fate::Deliver,
        }),
    );
    for _ in 0..30 {
        if !c.r.w.late.borrow().is_empty() {
            break;
        }
        later(&c.r.w);
        c.r.w.fire(&c.source);
    }
    assert_eq!(c.r.w.late.borrow().len(), 1, "one page is on its way");
    c.r.w.put_back(&c.source, &c.before);
    assert_eq!(c.r.cancel(&c.source).0, 200);
    c.r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| match op {
        "drop" => Fate::LateFirst,
        _ => Fate::Deliver,
    }));
    later(&c.r.w);
    c.r.w.fire(&c.source);
    assert!(c.r.w.late.borrow().is_empty(), "the page arrived");
    assert_eq!(c.at_target(b"newer").len(), 1, "the newer row is kept");
    c.run_source(20);
    assert_eq!(c.at_target(b"newer").len(), 1, "and stays");
}

/// A cleanup sent before the restore and landing after it leaves the world
/// the same cleanup leaves when it lands just before: the restored source
/// has not spoken, so nothing tells the two apart, and the writes it takes
/// were gone from the source either way. The restored source's next call
/// finds the change ended, and deletes nothing.
#[test]
fn a_drop_sent_before_a_restore_is_the_drop_that_ran_before_it() {
    let world = |restore_first: bool| {
        let mut c = copying();
        c.write_all(b"newer");
        for _ in 0..30 {
            if c.r.w.change_row(&c.target).and_then(|t| t.have) == Some(2) {
                break;
            }
            later(&c.r.w);
            c.r.w.fire(&c.source);
        }
        assert_eq!(c.at_target(b"newer").len(), 1);
        assert_eq!(c.r.cancel(&c.source).0, 200);
        faults_off_but(
            &c.r.w,
            Box::new(|_, _, op, _| match op {
                "drop" => Fate::Late,
                _ => Fate::Deliver,
            }),
        );
        later(&c.r.w);
        c.r.w.fire(&c.source);
        let (from, to, op, body, by) = c.r.w.late.borrow_mut().remove(0);
        if restore_first {
            c.r.w.put_back(&c.source, &c.before);
        }
        let a = c.r.w.deliver_as(&by, &from, &to, &op, &body).unwrap();
        assert_eq!(a, (200, vec![0, 0, 0, 0, 0, 0, 0, 1]));
        if !restore_first {
            c.r.w.put_back(&c.source, &c.before);
        }
        c.r.w.faults(false);
        c
    };
    let (mut a, b) = (world(true), world(false));
    let seen = |c: &Copying| {
        let w = &c.r.w;
        let views = [&c.source, &c.target].map(|n| {
            let ranges = node::ranges_in(&mut w.ctx(n, true)).unwrap();
            (
                w.held_by(n),
                ranges,
                w.change_row(n).map(|r| (r.step, r.op)),
            )
        });
        format!("{views:?}")
    };
    assert_eq!(seen(&a), seen(&b));
    let rows = a.r.w.held_by(&a.source);
    // It asks a target that has ended the change, until it is cancelled.
    a.run_source(10);
    assert_eq!(a.r.w.change_row(&a.source).unwrap().step, Step::Copying);
    assert_eq!(a.r.cancel(&a.source).0, 200);
    a.run_source(10);
    assert!(a.r.w.change_row(&a.source).is_none(), "the change ended");
    assert_eq!(a.r.w.held_by(&a.source), rows, "and deleted nothing");
}

/// Under the hold the same cleanup is refused, and run once the hold is
/// lifted: the source, if it is still the one that sent it, asks again.
#[test]
fn a_drop_on_its_way_across_a_restore_deletes_nothing_under_the_hold() {
    let mut c = copying();
    assert_eq!(c.r.cancel(&c.source).0, 200);
    let rows = c.r.w.held_by(&c.target);
    let op = change_op(&c.r.w, &c.target);
    c.r.w.set_hold(Some("m"));
    let drop = |c: &Copying, body: &[u8]| c.r.w.deliver(&c.source, &c.target, "drop", body);
    let a = drop(&c, &op).unwrap();
    assert!(a.0 == 503 && a.1.starts_with(b"held:"), "{a:?}");
    assert_eq!(c.r.w.held_by(&c.target), rows);
    // One that says its source is held, as `repair` steps it, is obeyed.
    let change = Reader::new(&op).u64().unwrap();
    let a = drop(&c, &incarnation::encode_drop(change, true)).unwrap();
    assert_eq!(a, (200, vec![0, 0, 0, 0, 0, 0, 0, 1]));
    c.r.w.set_hold(None);
    c.run_source(10);
    assert!(c.r.w.change_row(&c.source).is_none(), "the change ended");
}

/// The same late cleanup, landing once the restored source has gone on: it
/// may not empty a copy the source is about to give up its own rows for.
#[test]
fn a_drop_sent_before_a_restore_never_empties_a_copy_about_to_open() {
    let c = copying();
    let mut c = c;
    assert_eq!(c.r.cancel(&c.source).0, 200);
    faults_off_but(
        &c.r.w,
        Box::new(|_, _, op, _| match op {
            "drop" => Fate::Late,
            _ => Fate::Deliver,
        }),
    );
    later(&c.r.w);
    c.r.w.fire(&c.source);
    assert_eq!(c.r.w.late.borrow().len(), 1);
    c.r.w.put_back(&c.source, &c.before);
    c.r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| match op {
        "open" | "drop" => Fate::LateFirst,
        _ => Fate::Deliver,
    }));
    c.run_source(200);
    assert!(c.r.w.change_row(&c.source).is_none(), "the change ended");
    c.every_row_is_held();
}

/// Half a cleanup ran, then its source was put back to before the cancel,
/// where it knew of a sealed copy: the copy is opened with no row missing.
/// So too where the host says no incarnation (a node before 0.18): the
/// source, refused as `emptying`, has the rest emptied and copies again.
#[test]
fn a_source_put_back_to_before_half_a_drop_opens_no_copy_with_rows_missing() {
    for said in [true, false] {
        half_a_drop(said);
    }
}
fn half_a_drop(said: bool) {
    let config = Config {
        page_rows: 3,
        clean_rows: 1,
        give_up_after_ms: 0,
        close_budget_ms: 1_000_000_000,
        ..small()
    };
    let mut r = Run::new(100, config);
    r.w.no_header.set(!said);
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"acknowledged");
    }
    let source = split_half(&mut r);
    let target = shard(1);
    faults_off_but(
        &r.w,
        Box::new(|_, _, op, body| match op {
            "page" if change::Page::decode(body).is_ok_and(|p| p.last > 0) => Fate::LostAfter,
            _ => Fate::Deliver,
        }),
    );
    for _ in 0..60 {
        if r.w.change_row(&target).is_some_and(|c| c.sealed > 0) {
            break;
        }
        later(&r.w);
        r.w.fire(&source);
    }
    assert_eq!(r.w.change_row(&source).unwrap().step, Step::Closed);
    r.w.ctx(&source, true).flush().unwrap();
    let before = r.w.bucket_of(&source);
    assert_eq!(r.cancel(&source).0, 200);
    let mut drops = 0;
    r.w.f.borrow_mut().script = Some(Box::new(move |_, _, op, _| {
        drops += u32::from(op == "drop");
        if op == "drop" && drops > 1 {
            Fate::LostBefore
        } else {
            Fate::Deliver
        }
    }));
    r.w.fire(&source);
    let held = r.w.held_by(&target).len();
    assert!(held > 0 && held < keys.len(), "half a drop: {held}");
    let row = r.w.change_row(&target).unwrap();
    assert!(row.sealed == 0 && row.copy.emptying, "{row:?}");
    r.w.put_back(&source, &before);
    r.w.faults(false);
    for _ in 0..200 {
        if r.w.change_row(&source).is_none() {
            break;
        }
        later(&r.w);
        r.w.fire(&source);
    }
    let (s, t) = (r.w.held_by(&source), r.w.held_by(&target));
    for k in &keys {
        assert!(s.contains_key(k) || t.contains_key(k), "{k:?} on no shard");
    }
    let end = repair_and_lift(&r.w, &BTreeSet::new());
    assert!(end.starts_with("ok"), "{end}");
    if !said {
        assert_eq!(end, "ok, 0 repairs");
        assert_eq!(r.w.map().entries.len(), 2, "copied again, and split");
    }
}

/// The restored source goes on from the page it knows, which its target
/// holds too: the next one is refused all the same, since what follows it in
/// the copy is of a past the source no longer has.
#[test]
fn a_kept_copy_takes_no_page_of_the_restored_source() {
    let mut c = copying();
    // With the answer to page 1 in its bucket, its next call is page 2.
    c.r.w.ctx(&c.source, true).flush().unwrap();
    c.before = c.r.w.bucket_of(&c.source);
    c.write_all(b"newer");
    c.r.w.put_back(&c.source, &c.before);
    let rows = c.r.w.held_by(&c.target);
    let pages = |c: &Copying| c.r.w.calls.borrow().get("page").copied();
    let sent = pages(&c);
    c.run_source(1);
    assert_ne!(pages(&c), sent, "a page was sent");
    c.run_source(20);
    let row = c.r.w.change_row(&c.target).unwrap();
    assert!(row.copy.kept && row.have == Some(1), "{row:?}");
    assert_eq!(c.r.w.held_by(&c.target), rows);
    assert!(c.r.w.change_row(&c.source).is_none(), "cancelled");
    let status = c.r.w.deliver(DRIVER, &c.source, "status", &[]).unwrap();
    let status = change::ShardStatus::decode(&status.1).unwrap();
    assert_eq!(status.outcomes[0].2, "cancelled: kept");
}

/// No header is not an incarnation: a call without one is taken as the
/// calls before it were, and records nothing.
#[test]
fn a_call_with_no_incarnation_sets_raises_and_refuses_nothing() {
    let c = copying();
    let mark = |c: &Copying| c.r.w.change_row(&c.target).unwrap().copy;
    let known = mark(&c);
    assert!(known.began.is_some() && known.heard == known.began && !known.kept);
    let op = change_op(&c.r.w, &c.target);
    let none = Incarnations::default();
    let ask = |c: &Copying, by: &Incarnations| {
        let w = &c.r.w;
        w.deliver_as(by, &c.source, &c.target, "progress", &op)
            .unwrap()
            .0
    };
    assert_eq!(ask(&c, &none), 200);
    assert_eq!(mark(&c), known);
    // Nor after a restore was heard: not refused as stale.
    c.r.w.put_back(&c.source, &c.before);
    let now = c.r.w.incarnation(&c.source);
    assert_eq!(ask(&c, &now), 200, "progress is answered as before");
    let kept = mark(&c);
    assert!(kept.kept && kept.token.len() == 16 && kept.heard == now.caller);
    assert_eq!(ask(&c, &none), 200);
    assert_eq!(mark(&c), kept);
    // The older one is.
    let w = &c.r.w;
    let old = Incarnations {
        caller: known.heard,
    };
    let a = w
        .deliver_as(&old, &c.source, &c.target, "progress", &op)
        .unwrap();
    assert!(a.0 == 409 && a.1.starts_with(b"stale:"), "{a:?}");
    assert_eq!(mark(&c), kept);

    // A host that says none at all: every change runs as before 0.18.
    let mut r = Run::new(3, small());
    r.w.no_header.set(true);
    split_half(&mut r);
    r.finish("no header");
    assert_eq!(r.w.refused.get(), 0);
}
fn change_op(w: &World, name: &str) -> Vec<u8> {
    let mut b = Writer::default();
    b.u64(w.change_row(name).unwrap().op.unwrap());
    b.finish()
}

/// A kept copy that is sealed still opens: its source, past its seal, gives
/// it nothing and takes nothing from it.
#[test]
fn a_kept_copy_sealed_in_the_sources_round_opens() {
    let (f, _) = frames_with(61, false, 3);
    let sealed = f
        .iter()
        .position(|f| {
            let w = restored_with(small(), 61, f, &[]);
            let (s, t) = (w.change_row(&shard(0)), w.change_row(&shard(1)));
            s.is_some_and(|s| s.sealed == s.round && s.side == change::Side::Source)
                && t.is_some_and(|t| t.step == Step::Incoming && t.sealed > 0)
        })
        .expect("a frame of a sealed copy");
    let w = restored_with(small(), 61, &f[sealed], &[(&shard(0), &f[sealed])]);
    let mut kept = false;
    for _ in 0..40 {
        if w.change_row(&shard(0)).is_none() {
            break;
        }
        later(&w);
        w.fire(&shard(0));
        kept |= w.change_row(&shard(1)).is_some_and(|c| c.copy.kept);
    }
    assert!(kept, "the target heard the restored source");
    assert!(w.change_row(&shard(0)).is_none());
    assert!(w.report(Some(SHARDS - 1)).clean());
}

// ---- random histories ----

#[derive(Debug, Default)]
struct End {
    lost: Vec<String>,
    kept: bool,
    /// What held repairs made of it, once lifted.
    repaired: String,
    trace: Vec<String>,
}
/// One history of a split: from some step on, clients write, the source and
/// the target are put back to anything they were, and calls are lost, late
/// or repeated; then all of it ends, and an operator repairs what is left.
fn explore(seed: u64, frames: &[Frame], keys: &[Vec<u8>], restores: (u64, u64)) -> End {
    let (source, target) = (shard(0), shard(1));
    let mut rng = Rng::new(seed);
    for _ in 0..4 {
        rng.next();
    }
    let config = Config {
        give_up_after_ms: 0,
        close_budget_ms: 1_000_000_000,
        ..small()
    };
    let base = rng.below(frames.len() as u64) as usize;
    let w = restored_with(config, seed, &frames[base], &[]);
    *w.audit.borrow_mut() = Some(Audit::default());
    let mut trace = vec![format!("from frame {base}")];
    // Everything each shard can be put back to: its past, then what follows.
    let mut past: BTreeMap<String, Vec<Snapshot>> = [&source, &target]
        .into_iter()
        .map(|n| {
            let all = frames[..=base].iter().map(|f| f.buckets[n].clone());
            (n.clone(), all.collect())
        })
        .collect();
    let mut left = |n: u64| if n == 0 { 0 } else { 1 + rng.below(n) };
    let (mut s_left, mut t_left) = (left(restores.0), left(restores.1));
    w.faults(true);
    w.f.borrow_mut().p = Probs {
        lost_before: 0.1,
        lost_after: 0.1,
        late: 0.15,
        duplicate: 0.1,
        ..Probs::default()
    };
    let show = |w: &World| {
        let one = |n: &String| {
            w.change_row(n).map_or("-".to_owned(), |r| {
                format!("{} r{} s{}", r.step.as_str(), r.round, r.sealed)
            })
        };
        format!("[{} | {}]", one(&source), one(&target))
    };
    let mut writes = 0;
    // What a restored source took of a range the map gives its target: a
    // second server's, which a repair cannot keep.
    let mut second = BTreeSet::new();
    for _ in 0..(20 + rng.below(40)) {
        // A source is put back more often while a `reset` that carries a
        // token is on its way.
        let token = |l: &LateCall| {
            l.2 == "reset" && incarnation::Reset::decode(&l.3).is_ok_and(|r| !r.token.is_empty())
        };
        let racing = s_left > 0 && w.late.borrow().iter().any(token) && rng.chance(0.4);
        let what = match if racing { 0 } else { rng.below(10) } {
            0 if s_left > 0 => {
                s_left -= 1;
                let to = rng.below(past[&source].len() as u64) as usize;
                w.put_back(&source, &past[&source][to].clone());
                let scope = rng.chance(0.3);
                w.actors[&source].borrow_mut().scope += u64::from(scope);
                format!("source put back to {to}, new scope {scope}")
            }
            1 if t_left > 0 => {
                t_left -= 1;
                let to = rng.below(past[&target].len() as u64) as usize;
                w.put_back(&target, &past[&target][to].clone());
                format!("target put back to {to}")
            }
            2 | 3 => {
                let key = &keys[rng.below(keys.len() as u64) as usize];
                writes += 1;
                let value = format!("n{writes}").into_bytes();
                let map = w.map();
                let named = map.lookup(directory::point(key)).map(|e| e.target.clone());
                if named.as_ref() != Some(&source) {
                    second.insert(value.clone());
                }
                let options = PutOptions {
                    durable: true,
                    ..PutOptions::default()
                };
                let r = w.client(&source, key, KeyOp::Put { value, options });
                if !matches!(r, Ok((200, _))) {
                    continue;
                }
                format!("source takes n{writes}")
            }
            4 | 5 if !w.late.borrow().is_empty() => {
                let i = rng.below(w.late.borrow().len() as u64) as usize;
                let (from, to, op, body, by) = w.late.borrow_mut().remove(i);
                let r = w.deliver_as(&by, &from, &to, &op, &body);
                format!("late {op}: {:?}", r.map(|r| r.0))
            }
            _ => {
                later(&w);
                w.fire(&source);
                "source runs".to_owned()
            }
        };
        trace.push(format!("{what} {}", show(&w)));
        for (n, all) in &mut past {
            let now = w.bucket_of(n);
            if all.last() != Some(&now) {
                all.push(now);
            }
        }
    }
    // No more faults: what is late lands, and every alarm runs.
    w.faults(false);
    let late: Vec<_> = w.late.borrow_mut().drain(..).collect();
    for (from, to, op, body, by) in late {
        let r = w.deliver_as(&by, &from, &to, &op, &body);
        trace.push(format!("late {op}: {:?} {}", r.map(|r| r.0), show(&w)));
    }
    for c in w.dir_late.borrow_mut().split_off(0) {
        w.late_dir(&c);
    }
    for _ in 0..300 {
        if w.change_row(&source).is_none() {
            break;
        }
        later(&w);
        w.fire(&source);
    }
    let audit = w.audit.borrow_mut().take().unwrap();
    let kept = w.change_row(&target).is_some_and(|r| r.copy.kept);
    let repaired = repair_and_lift(&w, &second);
    trace.push(format!("{repaired} {}", show(&w)));
    End {
        lost: audit.lost,
        kept,
        repaired,
        trace,
    }
}
/// The frames of a split while its source and target speak, with durable
/// writes to the moving range and no deletion.
fn mid_split(seed: u64) -> (Vec<Frame>, Vec<Vec<u8>>) {
    let mut r = Run::new(seed, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    let s = split_half(&mut r);
    let mut rng = Rng::new(seed);
    let mut out = Vec::new();
    for n in 0..5_000 {
        let row = r.w.change_row(&s);
        if row.as_ref().is_some_and(|c| c.step == Step::Copying) && rng.chance(0.5) {
            let k = keys[rng.below(keys.len() as u64) as usize].clone();
            put_known(&mut r, &k, format!("m{n}").as_bytes());
        }
        // Each step in the bucket, so that a frame holds it.
        for a in 0..2 {
            r.w.ctx(&shard(a), true).flush().unwrap();
        }
        out.push(r.w.frame());
        if row.is_none() || r.go(1, 0) && r.w.quiescent() {
            break;
        }
    }
    (out, keys)
}

/// Restores nobody held the map for, any number of each side's, a new scope
/// of the source among them (a whole-app restore, a delete and a restore):
/// no cleanup takes a row the source does not hold, and what does not end
/// by itself ends in a repair. A source put back alone is never the
/// operator's; both put back can be (a range `lost` with its target's rows,
/// or two copies of which neither is complete).
/// `WASMKEEP_SHARD_SEEDS` runs more of each kind.
#[test]
fn restores_with_no_hold_cost_no_row_and_end() {
    let n = histories(12);
    let splits: Vec<_> = (0..4).map(|h| mid_split(61 + h)).collect();
    let mut ends = BTreeMap::<String, u64>::new();
    let mut kept = 0;
    for restores in [(0, 0), (1, 0), (3, 0), (0, 1), (1, 1), (2, 2)] {
        for seed in 0..n {
            let (f, keys) = &splits[(seed % 4) as usize];
            let e = explore(seed, f, keys, restores);
            let context = || format!("restores {restores:?} seed {seed}: {:#?}", e.trace);
            assert!(e.lost.is_empty(), "{:?} {}", e.lost, context());
            kept += u64::from(e.kept);
            let ok = e.repaired.starts_with("ok");
            let operator = restores.1 > 0
                && (e.repaired.starts_with("operator {\"none\"}")
                    || e.repaired.starts_with("Refused(\"lost"));
            assert!(ok || operator, "{} {}", e.repaired, context());
            if restores == (0, 0) {
                assert!(!e.kept && e.repaired == "ok, 0 repairs", "{}", context());
            }
            *ends
                .entry(format!("{restores:?} {}", e.repaired))
                .or_default() += 1;
        }
    }
    assert!(kept > 0, "no copy was ever kept");
    eprintln!("restores with no hold ({n} of each): kept {kept}, {ends:#?}");
}

/// The window a token leaves: its source is put back after it sent the
/// matching `reset` and before that lands. Not held, the target empties the
/// copy, as it would have a moment before the restore: the rows lost are
/// those the source held then and the restore took from it, never others.
/// Once the restored source has spoken, of another scope even, the token is
/// another one and nothing is deleted.
/// Held, it deletes nothing. `WASMKEEP_SHARD_SEEDS` tries more points.
#[test]
fn a_reset_on_its_way_across_a_restore_deletes_nothing_under_the_hold() {
    let (mut sent, mut emptied) = (0, 0);
    for (seed, src, f) in [
        (61, 0, frames_with(61, false, 3).0),
        (80, 1, frames_with(80, true, 0).0),
        (81, 0, frames_reopened(81).0),
    ] {
        let (source, target) = (shard(src), shard(1 - src));
        let mut done = BTreeSet::new();
        let last = f.len() - 1;
        // The source past its seal and still holding every row.
        let past_seal = |a: &usize| {
            let w = restored_with(small(), seed, &f[*a], &[]);
            w.change_row(&source).is_some_and(|r| {
                r.side == change::Side::Source
                    && r.sealed == r.round
                    && matches!(r.step, Step::Closed | Step::Sealed | Step::Committed)
            })
        };
        let from: Vec<usize> = (0..=last).filter(past_seal).collect();
        let states = from
            .iter()
            .flat_map(|a| (*a..=last).flat_map(move |now| (0..=now).map(move |b| (*a, now, b))));
        for (a, now, b) in states {
            let back: [(&str, &Frame); 2] = [(&source, &f[a]), (&target, &f[b])];
            let w = restored_with(small(), seed, &f[now], &back);
            faults_off_but(
                &w,
                Box::new(|_, _, op, body| {
                    let token =
                        |b: &[u8]| incarnation::Reset::decode(b).is_ok_and(|r| !r.token.is_empty());
                    if op == "reset" && token(body) {
                        Fate::Late
                    } else {
                        Fate::Deliver
                    }
                }),
            );
            for _ in 0..6 {
                if !w.late.borrow().is_empty() {
                    break;
                }
                later(&w);
                w.fire(&source);
            }
            let Some(call) = w.late.borrow_mut().pop() else {
                continue;
            };
            let state = format!("{:?} {:?}", w.held_by(&source), w.held_by(&target));
            if !done.insert(state) {
                continue;
            }
            sent += 1;
            let then = w.frame();
            let points = [0, last / 2, last / 3, last];
            {
                let w = restored_with(small(), seed, &then, &[]);
                w.actors[&source].borrow_mut().restores = 1;
                w.put_back(&source, &f[0].buckets[&source].clone());
                w.actors[&source].borrow_mut().scope += 1;
                let before = w.held_by(&target);
                let op = change_op(&w, &target);
                let a = w.deliver(&source, &target, "progress", &op).unwrap();
                assert_eq!(a.0, 200);
                let (from, to, op, body, by) = call.clone();
                let r = w.deliver_as(&by, &from, &to, &op, &body).unwrap();
                assert!(r.0 == 409 && r.1.starts_with(b"kept "), "{r:?}");
                assert_eq!(w.held_by(&target), before);
            }
            for (c, held) in points
                .into_iter()
                .take(histories(2) as usize)
                .flat_map(|c| [(c, false), (c, true)])
            {
                let w = restored_with(small(), seed, &then, &[]);
                w.actors[&source].borrow_mut().restores = 1;
                *w.audit.borrow_mut() = Some(Audit::default());
                w.put_back(&source, &f[c].buckets[&source].clone());
                let before = w.held_by(&target);
                if held {
                    w.set_hold(Some("m"));
                }
                let (from, to, op, body, by) = call.clone();
                let r = w.deliver_as(&by, &from, &to, &op, &body).unwrap();
                let audit = w.audit.borrow_mut().take().unwrap();
                let context = format!("seed {seed} a={a} b={b} c={c} held {held}: {r:?}");
                assert!(audit.lost.is_empty(), "{context}: {:?}", audit.lost);
                if held {
                    assert!(r.0 == 503 && r.1.starts_with(b"held"), "{context}");
                    assert_eq!(w.held_by(&target), before, "{context}");
                } else {
                    emptied += audit.later;
                }
            }
        }
    }
    assert!(sent > 0 && emptied > 0, "{sent} sent, {emptied} rows");
    eprintln!("{sent} resets with a token on their way, {emptied} rows as a moment earlier");
}

/// A held source of an SDK before 0.18 cannot say that it is held: a target
/// of 0.18 deletes nothing for it, and the repair says why it does not end.
#[test]
fn a_repair_between_two_sdk_versions_says_why_it_does_not_end() {
    let (f, _) = frames_with(61, false, 3);
    let mut stopped = 0;
    'pairs: for a in 0..f.len() {
        for b in 0..f.len() {
            let back: [(&str, &Frame); 2] = [(&shard(0), &f[a]), (&shard(1), &f[b])];
            let w = restored_with(small(), 61, f.last().unwrap(), &back);
            w.older.borrow_mut().insert(shard(0));
            let end = super::repairs::repair_once(&w);
            if let Err(Error::NotBuilt(why)) = &end {
                stopped += 1;
                assert!(why.contains("An SDK before 0.18 runs kv/m.0,"), "{why}");
                let names = Names::new("kv", "m");
                let advice = restore::advice(&names, &w.report(Some(SHARDS - 1)));
                assert!(advice[0].contains("before 0.18"), "{advice:?}");
                // The deployment finished, the same repair ends.
                w.older.borrow_mut().clear();
                let end = super::repairs::repair_once(&w);
                assert!(end.is_ok(), "{end:?}");
                // One is enough: each waits its whole time out.
                break 'pairs;
            }
        }
    }
    assert!(stopped > 0, "no repair needed a held source's cleanup");
}

// ---- the operator's way out ----

/// The two copies of a range that `check` reports served by none, the
/// source's complete one and the target's never opened, as `(shard, lo)`.
fn two_aside(w: &World) -> Option<((u64, u64), (u64, u64))> {
    let r = w.report(Some(SHARDS - 1));
    if !r.lines.iter().any(|l| matches!(l, Line::Unserved { .. })) {
        return None;
    }
    let of = |opened: bool| {
        let shards = r.shards.iter().enumerate();
        shards
            .flat_map(|(n, v)| {
                v.iter()
                    .flat_map(move |v| v.ranges.iter().map(move |r| (n, r)))
            })
            .find(|(_, r)| r.state == State::Aside && (r.version > 0) == opened)
            .map(|(n, r)| (n as u64, r.lo))
    };
    Some((of(true)?, of(false)?))
}
/// `Admin::clear_aside`, on the model.
pub(super) fn clear_aside(w: &World, (n, lo): (u64, u64), how: AsideHow) -> Result<(), Error> {
    let report = w.report(Some(SHARDS - 1));
    let (hi, how) = crate::shard::aside_decision(&Names::new("kv", "m"), &report, n, lo, how)?;
    for _ in 0..200 {
        let body = crate::shard::auto::encode_aside(lo, hi, how);
        let (status, answer) = w.deliver(DRIVER, &shard(n), "aside", &body).unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
        if Reader::new(&answer).u64() == Some(1) {
            return Ok(());
        }
    }
    panic!("never cleared");
}
/// Every key of `rows` in the range is served, by the shard the map names;
/// a write there is taken, and is there after a kill.
fn serves_again(w: &World, rows: &Held, lo: u64, context: &str) {
    let map = w.map();
    let keys: Vec<_> = rows
        .iter()
        .filter(|(k, _)| directory::point(k) >= lo)
        .collect();
    assert!(!keys.is_empty(), "{context}: nothing to check");
    for (k, v) in &keys {
        let to = map.lookup(directory::point(k)).unwrap().target.clone();
        assert_eq!(value_at(w, &to, k).as_ref(), Some(*v), "{context}: {k:?}");
        let value = b"after".to_vec();
        let options = PutOptions {
            durable: true,
            ..PutOptions::default()
        };
        let r = w.client(&to, k, KeyOp::Put { value, options });
        assert!(matches!(r, Ok((200, _))), "{context}: {r:?}");
        w.kill(&to);
        assert_eq!(value_at(w, &to, k).unwrap().1, b"after", "{context}");
    }
}

/// Both shards of a change that ended are put back into it, with no hold:
/// the target keeps its copy, the source cancels, and a repair sets both
/// aside, since neither is complete. Each way out is walked to its end: the
/// target's copy cannot be served beside the source's; the source's range
/// reopened, the copy dropped and a repair serve the range again where the
/// map says; and so does the target put back to after it opened the range.
#[test]
fn two_copies_of_which_none_is_complete_are_served_again_by_the_calls_advised() {
    let names = Names::new("kv", "m");
    let (mut ways, mut later_copies) = (0, 0);
    for (seed, src, f) in [
        (61, 0, mid_split(61).0),
        (62, 0, mid_split(62).0),
        (80, 1, frames_with(80, true, 0).0),
        (81, 0, frames_reopened(81).0),
    ] {
        let (source, target) = (shard(src), shard(1 - src));
        let last = f.len() - 1;
        let mut here = 0;
        for (a, b) in (0..=last).flat_map(|a| (0..=last).map(move |b| (a, b))) {
            if here == histories(2) {
                break;
            }
            let begin = || {
                let back: [(&str, &Frame); 2] = [(&source, &f[a]), (&target, &f[b])];
                let w = restored_with(small(), seed, &f[last], &back);
                for _ in 0..40 {
                    later(&w);
                    w.fire(&source);
                }
                let end = repair_and_lift(&w, &BTreeSet::new());
                (w, end)
            };
            let (w, end) = begin();
            let context = format!("seed {seed} a={a} b={b}");
            if !end.starts_with("operator") {
                continue;
            }
            let Some((full, part)) = two_aside(&w) else {
                continue;
            };
            (ways, here) = (ways + 1, here + 1);
            assert_eq!((full.0, part.0), (src, 1 - src), "{context}");
            let report = w.report(Some(SHARDS - 1));
            let advice = restore::advice(&names, &report).join("\n");
            for (at, how) in [(full, "Reopen"), (part, "Drop {")] {
                let call = format!("clear_aside(5, {}, {}, AsideHow::{how}", at.0, at.1);
                assert!(advice.contains(&call), "{context}: {advice}");
            }
            later_copies += u64::from(advice.contains("holds later writes than"));
            let rows = w.held_by(&source);
            // Beside a copy that was opened, neither is known to be the
            // complete one.
            let mut opened = report.clone();
            for r in &mut opened.shards[part.0 as usize].as_mut().unwrap().ranges {
                r.version = r.version.max(1);
            }
            let reopen = AsideHow::Reopen;
            let r = crate::shard::aside_decision(&names, &opened, full.0, full.1, reopen);
            assert!(matches!(r, Err(Error::Refused(_))), "{context}: {r:?}");
            // Not the target's copy, nor the source's rows deleted, while
            // no shard serves the range.
            let r = clear_aside(&w, part, AsideHow::Reopen);
            assert!(
                matches!(&r, Err(Error::Refused(m)) if m.contains(&source)),
                "{context}: {r:?}"
            );
            for at in [full, part] {
                let r = clear_aside(&w, at, AsideHow::Drop { rows: 0 });
                assert!(matches!(r, Err(Error::Refused(_))), "{context}: {r:?}");
            }
            clear_aside(&w, full, AsideHow::Reopen).unwrap();
            clear_aside(&w, part, AsideHow::Drop { rows: 0 }).unwrap();
            let r = super::repairs::repair_once(&w).unwrap();
            assert!(r.clean(), "{context}: {:?}", r.lines);
            w.set_hold(None);
            let end = repair_and_lift(&w, &BTreeSet::new());
            assert_eq!(end, "ok, 0 repairs", "{context}");
            serves_again(&w, &rows, full.1, &context);

            // The other way: the target put back to after it opened.
            let (w, _) = begin();
            let Some(open) = f.iter().rev().find(|f| {
                let w = restored_with(small(), seed, f, &[]);
                node::ranges_in(&mut w.ctx(&target, true))
                    .unwrap()
                    .0
                    .iter()
                    .any(|r| r.state == State::Serving && r.lo == full.1)
            }) else {
                continue;
            };
            w.put_back(&target, &open.buckets[&target]);
            let rows = w.held_by(&target);
            let r = super::repairs::repair_once(&w).unwrap();
            assert!(r.clean(), "{context}: {:?}", r.lines);
            w.set_hold(None);
            let end = repair_and_lift(&w, &BTreeSet::new());
            assert_eq!(end, "ok, 0 repairs", "{context}");
            serves_again(&w, &rows, full.1, &context);
        }
    }
    assert!(ways > 0 && later_copies > 0, "{ways} ways, {later_copies}");
    eprintln!("{ways} pairs ended with the operator, {later_copies} with a later copy");
}

/// A backup restored whole: each actor at its own moment, in the order the
/// run lists them, and a new scope for all, so that every copy in progress
/// is kept. Held and repaired, as the backup guide says, it ends exactly as
/// it did before 0.18; so it does with no hold when the directory's class
/// is listed before the shards'. With no hold and the map read after its
/// shards, a change that ended between the two reads needs the operator
/// more often than before: the rows are all there, on two shards.
#[test]
fn a_backup_restored_whole_ends_as_before_under_the_hold() {
    let mut ends = BTreeMap::<String, u64>::new();
    let (mut cases, stride) = (0, (720 / histories(12)).max(1));
    for (seed, src, f) in [
        (61, 0, mid_split(61).0),
        (80, 1, frames_with(80, true, 0).0),
        (81, 0, frames_reopened(81).0),
    ] {
        let (source, target) = (shard(src), shard(1 - src));
        let len = f.len();
        // The two shards are listed one after the other.
        let pairs = (0..len).flat_map(|a| (0..len).map(move |b| (a, b)));
        for (a, b) in pairs.filter(|(a, b)| a.abs_diff(*b) <= 2) {
            let (lo, hi) = (a.min(b), a.max(b));
            for (map_first, d) in (0..=lo)
                .map(|d| (true, d))
                .chain((hi..len).map(|d| (false, d)))
            {
                // One in so many, the same ones each time.
                cases += 1;
                if cases % stride != 0 {
                    continue;
                }
                for held in [true, false] {
                    let run = |said: bool| {
                        let back: [(&str, &Frame); 4] = [
                            (&source, &f[a]),
                            (&target, &f[b]),
                            (KEEPER, &f[lo]),
                            ("directory", &f[d]),
                        ];
                        let w = restored_with(small(), seed, &f[hi], &back);
                        for a in w.actors.values() {
                            let mut a = a.borrow_mut();
                            (a.scope, a.restores) = (1, 0);
                        }
                        w.no_header.set(!said);
                        if held {
                            let _ = super::repairs::repair_once(&w);
                            w.set_hold(None);
                        }
                        for _ in 0..40 {
                            later(&w);
                            w.fire(&source);
                        }
                        repair_and_lift(&w, &BTreeSet::new())
                    };
                    let (now, before) = (run(true), run(false));
                    let context = format!("seed {seed} a={a} b={b} map={d} held {held}");
                    assert!(!now.starts_with("LOST"), "{context}: {now}");
                    if held || map_first {
                        let word = |s: &str| s.split([',', '(']).next().unwrap().to_owned();
                        assert_eq!(word(&now), word(&before), "{context}");
                    }
                    for (which, end) in [("now", now), ("before 0.18", before)] {
                        let word = end.split([',', '(']).next().unwrap();
                        let at = format!("map first {map_first}, held {held}, {which}: {word}");
                        *ends.entry(at).or_default() += 1;
                    }
                }
            }
        }
    }
    eprintln!("a backup restored whole: {ends:#?}");
}
