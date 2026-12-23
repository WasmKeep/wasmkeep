//! Restores of a source in the middle of a change, held or not (ADR 0049,
//! amendment of 2026-12-22, "a copy belongs to one incarnation of its
//! source"): no call of another past of the source costs a row, and every
//! change ends, by itself or by a repair and the calls its report names.
use super::repairs::{
    Frame, frames_reopened, frames_with, put_known, repair_and_lift, repair_checked, restored,
    restored_with, upper_keys,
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
/// The seeds of that many histories, from `WASMKEEP_SHARD_FROM` on: a long
/// run in several processes, or one that no run before it has made.
fn seeds(n: u64) -> std::ops::Range<u64> {
    let from = std::env::var("WASMKEEP_SHARD_FROM").ok();
    let from = from.and_then(|s| s.parse().ok()).unwrap_or(0);
    from..from + histories(n)
}
/// Names the history when any assertion in it fails: most do not know it.
struct Seed(u64);
impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("the history is seed {}", self.0);
        }
    }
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
        ..Settings::Default.config()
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
    // A cancel's first call: once the target has heard of the restore, it
    // refuses the page as old.
    c.r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| match op {
        "progress" | "drop" => Fate::LateFirst,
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
    let (a, b) = (world(true), world(false));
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
    // Its target has ended the change, and the map names this shard: it
    // cancels by itself.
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
    let a = drop(
        &c,
        &incarnation::Dropped {
            op: change,
            held: Some(true),
        }
        .encode(),
    )
    .unwrap();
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
        clean_rows: 1,
        ..Settings::Default.config()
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
    r.w.put_back(&source, &before);
    r.w.faults(false);
    for _ in 0..200 {
        if r.w.change_row(&source).is_none() {
            break;
        }
        r.w.now.set(r.w.now.get() + 1_000);
        r.w.fire(&source);
    }
    let (s, t) = (r.w.held_by(&source), r.w.held_by(&target));
    for k in &keys {
        assert!(s.contains_key(k) || t.contains_key(k), "{k:?} on no shard");
    }
    let end = repair_and_lift(&r.w);
    assert!(end.starts_with("ok"), "{end}");
    if !said {
        assert_eq!(end, "ok, 0 repairs");
        assert_eq!(r.w.map().entries.len(), 2, "copied again, and split");
    }
}

/// The first page names the incarnation the copy belongs to: were it only
/// taken from the next call, a source put back in between would pass for the
/// one that filled the copy, and have it emptied.
#[test]
fn a_copy_of_one_page_belongs_to_the_source_that_sent_it() {
    let config = Config {
        page_rows: 1,
        ..Settings::Default.config()
    };
    let mut r = Run::new(100, config);
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"before");
    }
    let (source, target) = (split_half(&mut r), shard(1));
    faults_off_but(
        &r.w,
        Box::new(|_, _, op, _| match op {
            "page" => Fate::LostBefore,
            _ => Fate::Deliver,
        }),
    );
    for _ in 0..5 {
        r.w.fire(&source);
        r.w.now.set(r.w.now.get() + 100);
    }
    assert_eq!(r.w.change_row(&source).unwrap().step, Step::Copying);
    let before = r.w.bucket_of(&source);
    r.w.faults(false);
    for k in &keys {
        put_known(&mut r, k, b"newer");
    }
    let c = Copying {
        r,
        source,
        target,
        keys,
        before,
    };
    for _ in 0..30 {
        if !c.at_target(b"newer").is_empty() {
            break;
        }
        c.r.w.now.set(c.r.w.now.get() + 1_000);
        c.r.w.fire(&c.source);
    }
    let kept = c.at_target(b"newer");
    assert!(!kept.is_empty(), "page 1 arrived");
    assert_eq!(c.r.w.change_row(&c.target).unwrap().have, Some(1));
    c.r.w.put_back(&c.source, &c.before);
    c.run_source(20);
    assert_eq!(c.at_target(b"newer"), kept, "the only copy of those writes");
    let end = repair_and_lift(&c.r.w);
    assert!(end.starts_with("ok"), "{end}");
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

/// A split whose source has committed and whose target, its first `open`
/// calls lost, still holds the sealed copy: the world, its frame, one of
/// before the seal and the change's keys.
fn committed_not_open() -> (Vec<Frame>, usize, usize) {
    let f = mid_change_with(61, false, 3).frames;
    let at = |f: &Frame| {
        let w = restored_with(small(), 61, f, &[]);
        (w.change_row(&shard(0)), w.change_row(&shard(1)))
    };
    let committed = f
        .iter()
        .position(|f| {
            let (s, t) = at(f);
            s.is_some_and(|s| s.step == Step::Committed)
                && t.is_some_and(|t| t.step == Step::Incoming && t.sealed > 0)
        })
        .unwrap();
    let copying = f
        .iter()
        .position(|f| {
            let (s, t) = at(f);
            s.is_some_and(|s| s.step == Step::Copying)
                && t.is_some_and(|t| t.have.is_some_and(|h| h > 0))
        })
        .unwrap();
    (f, committed, copying)
}

/// The rule that refuses an older incarnation, held by a loss: a `drop` of a
/// source put back twice since lands on the copy that the last one filled,
/// just before its `open`. Obeyed, the copy would be gone and its change
/// ended there, which the source reads as opened: it would delete its rows,
/// the last ones.
#[test]
fn a_drop_of_an_older_incarnation_never_takes_the_copy_of_the_next() {
    let (f, committed, copying) = committed_not_open();
    let (s, t) = (shard(0), shard(1));
    // One call drops it all: half of it would only take the seal.
    let config = Config {
        clean_rows: 1_000,
        ..small()
    };
    let w = restored_with(config, 61, &f[committed], &[]);
    let rows = w.held_by(&s);
    // Put back to before its seal, it cancels; its `drop` is late.
    w.put_back(&s, &f[copying].buckets[&s].clone());
    faults_off_but(
        &w,
        Box::new(|_, _, op, _| match op {
            "drop" => Fate::Late,
            _ => Fate::Deliver,
        }),
    );
    for _ in 0..20 {
        if !w.late.borrow().is_empty() {
            break;
        }
        later(&w);
        w.fire(&s);
    }
    assert_eq!(w.late.borrow()[0].2, "drop");
    // Put back past its seal, beside a target put back to before its own:
    // the copy is emptied by its token, sent again and sealed.
    w.put_back(&s, &f[committed].buckets[&s].clone());
    w.put_back(&t, &f[copying].buckets[&t].clone());
    // The first `open` finds the copy not sealed; the second, sealed again,
    // comes just after the late `drop`.
    w.f.borrow_mut().script = Some(Box::new({
        let mut opens = 0;
        move |_, _, op, _| {
            opens += u32::from(op == "open");
            if op == "open" && opens == 2 {
                Fate::LateFirst
            } else {
                Fate::Deliver
            }
        }
    }));
    for _ in 0..200 {
        if w.change_row(&s).is_none() {
            break;
        }
        w.now.set(w.now.get() + 1_000);
        w.fire(&s);
    }
    assert!(w.late.borrow().is_empty(), "the late drop landed");
    assert!(w.change_row(&s).is_none(), "the split ended");
    let held = [w.held_by(&s), w.held_by(&t)];
    for (k, v) in &rows {
        assert!(
            held.iter().any(|h| h.get(k) == Some(v)),
            "{k:?} on no shard"
        );
    }
}

/// A source past its seal, sending its copy again to a target put back, is
/// put back itself, to its latest point: the target keeps what it took of
/// the page before, and the source has it emptied by its token. It does not
/// wait for an operator, and `check` names the copy meanwhile.
#[test]
fn a_source_past_its_seal_never_stalls_beside_a_kept_copy() {
    let (f, committed, copying) = committed_not_open();
    let (s, t) = (shard(0), shard(1));
    let config = Settings::Default.config();
    let w = restored_with(config, 61, &f[committed], &[(&t, &f[copying])]);
    let past_seal = |w: &World| {
        w.change_row(&s)
            .is_some_and(|r| r.step == Step::Closed && r.sealed == r.round && r.have > Some(0))
    };
    for _ in 0..50 {
        if past_seal(&w) {
            break;
        }
        w.now.set(w.now.get() + 50);
        w.fire(&s);
    }
    assert!(past_seal(&w), "{:?}", w.change_row(&s));
    w.ctx(&s, true).flush().unwrap();
    w.put_back(&s, &w.bucket_of(&s));
    // Its next call only is delivered: the copy is kept.
    let op = change_op(&w, &s);
    assert_eq!(w.deliver(&s, &t, "progress", &op).unwrap().0, 200);
    let report = w.report(Some(SHARDS - 1));
    let kept = |l: &Line| {
        matches!(
            l,
            Line::Kept {
                shard: 1,
                ends: true,
                ..
            }
        )
    };
    assert!(report.lines.iter().any(kept), "{:?}", report.lines);
    let mut events = 0;
    while w.change_row(&s).is_some() && events < 60 {
        w.now.set(w.now.get() + 1_000);
        w.fire(&s);
        events += 1;
    }
    assert!(
        w.change_row(&s).is_none(),
        "stalled: {:?}",
        w.change_row(&s)
    );
    assert!(w.report(Some(SHARDS - 1)).clean());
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
        callee: None,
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

// ---- a source that gives way (#919) ----

fn put_at(w: &World, name: &str, key: &[u8], value: &[u8]) -> u16 {
    let options = PutOptions {
        durable: true,
        ..PutOptions::default()
    };
    let value = value.to_vec();
    w.client(name, key, KeyOp::Put { value, options })
        .unwrap()
        .0
}
/// Whether the shard serves this point, whatever row holds it.
fn serves_point(w: &World, name: &str, p: u64) -> bool {
    let ranges = node::ranges_in(&mut w.ctx(name, true)).unwrap().0;
    let mut ranges = ranges.iter().filter(|r| r.state == State::Serving);
    ranges.any(|r| r.lo <= p && r.hi.is_none_or(|h| p < h))
}
fn state_of(w: &World, name: &str, lo: u64) -> Option<State> {
    let ranges = node::ranges_in(&mut w.ctx(name, true)).unwrap().0;
    ranges.iter().find(|r| r.lo == lo).map(|r| r.state)
}
/// A split put back alone at its source, from before its seal, its target
/// having opened the range; the hour after which it gives up long past.
fn put_back_beside_an_open_target(config: Config) -> (World, Vec<Vec<u8>>, u64) {
    let (f, keys) = mid_split(61);
    let (s, t) = (shard(0), shard(1));
    let step = |f: &Frame, n: &str| restored(61, f, &[]).change_row(n).map(|r| r.step);
    let base = f
        .iter()
        .position(|f| step(f, &t) == Some(Step::Open))
        .unwrap();
    let back = f
        .iter()
        .position(|f| step(f, &s) == Some(Step::Copying))
        .unwrap();
    let w = restored_with(config, 61, &f[base], &[(&s, &f[back])]);
    (w, keys, HALF)
}

/// The source's next step: it sets its range aside, with the writes it took
/// since its restore, and the target serves alone. No operator, whatever
/// the settings; `check` lists the rows and the advice says what to do.
#[test]
fn a_source_put_back_beside_an_open_target_gives_way() {
    for config in [
        Settings::Default.config(),
        Settings::Whole.config(),
        Settings::Short.config(),
        Settings::Patient.config(),
    ] {
        let (w, keys, lo) = put_back_beside_an_open_target(config);
        let (s, t) = (shard(0), shard(1));
        assert_eq!(put_at(&w, &s, &keys[0], b"since"), 200);
        let (own, theirs) = (w.held_by(&s), w.held_by(&t));
        assert_eq!(state_of(&w, &s, lo), Some(State::Serving), "two servers");
        // One event: its first call learns that the target opened.
        w.fire(&s);
        assert_eq!(state_of(&w, &s, lo), Some(State::Aside));
        assert_eq!(state_of(&w, &t, lo), Some(State::Serving));
        assert_eq!(w.held_by(&s), own, "nothing of the source deleted");
        assert_eq!(w.held_by(&t), theirs, "nor of the target");
        assert_ne!(put_at(&w, &s, &keys[1], b"late"), 200);
        assert!(w.quiescent(), "the change ended at all three");
        let status = w.deliver(DRIVER, &s, "status", &[]).unwrap();
        let status = change::ShardStatus::decode(&status.1).unwrap();
        assert!(status.outcomes[0].2.starts_with("done: gave way"));
        // Told: a line, and what to do about it.
        let report = w.report(Some(SHARDS - 1));
        assert!(report.clean(), "{:?}", report.lines);
        let aside = |l: &Line| matches!(l, Line::Aside { shard: 0, lo: l, .. } if *l == lo);
        assert!(report.lines.iter().any(aside));
        let advice = crate::shard::advice::advice(&Names::new("kv", "m"), &report);
        assert!(advice[0].starts_with("kv/m.0 keeps "), "{advice:?}");
        // As advised: exported, compared, then dropped.
        w.set_hold(Some("m"));
        clear_aside(&w, (0, lo), AsideHow::Drop { rows: 0 }).unwrap();
        w.set_hold(None);
        assert_eq!(state_of(&w, &s, lo), None);
        assert_eq!(repair_and_lift(&w), "ok, 0 repairs");
    }
}

/// A source already `cancelling` beside its open target, as one of 0.17
/// was left: it gives way at its next step too. Under the hold it cannot,
/// and the advice says to lift it.
#[test]
fn a_source_left_cancelling_beside_an_open_target_gives_way() {
    let (w, _, lo) = put_back_beside_an_open_target(small());
    let s = shard(0);
    let mut row = w.change_row(&s).unwrap();
    change::cancel_now(&mut w.ctx(&s, true), &mut row, w.now.get(), "cancelled").unwrap();
    w.set_hold(Some("m"));
    let report = super::repairs::repair_once(&w).unwrap();
    assert!(!report.clean());
    let advice = crate::shard::advice::advice(&Names::new("kv", "m"), &report);
    assert!(advice[0].contains("lift the hold"), "{advice:?}");
    w.set_hold(None);
    later(&w);
    w.fire(&s);
    assert_eq!(state_of(&w, &s, lo), Some(State::Aside));
    assert_eq!(repair_and_lift(&w), "ok, 0 repairs");
}

/// The change ended long ago, at its target and its keeper: a source put
/// back into it gives way as well, whether it asks its target first or, its
/// hour long past, cancels first. But not if the map, put back too, names
/// it: it serves, and the target is the one beside the map.
#[test]
fn a_source_put_back_into_an_ended_change_gives_way_if_the_map_says_so() {
    let (f, _) = mid_split(61);
    let (s, t) = (shard(0), shard(1));
    let step = |f: &Frame, n: &str| restored(61, f, &[]).change_row(n).map(|r| r.step);
    let w = restored(61, f.last().unwrap(), &[]);
    while !w.quiescent() {
        later(&w);
        w.fire(&s);
    }
    for n in [&s, &t] {
        w.ctx(n, true).flush().unwrap();
    }
    w.ctx(KEEPER, true).flush().unwrap();
    let last = &w.frame();
    let copying = f
        .iter()
        .find(|f| step(f, &s) == Some(Step::Copying))
        .unwrap();
    for config in [Settings::Default.config(), small()] {
        for map_back in [false, true] {
            let mut back: Vec<(&str, &Frame)> = vec![(&s, copying)];
            if map_back {
                back.push(("directory", copying));
            }
            let w = restored_with(config, 61, last, &back);
            let named = w.map().lookup(HALF).unwrap().target.clone();
            assert_eq!(named == s, map_back);
            for _ in 0..20 {
                w.now.set(w.now.get() + 5_000);
                w.fire(&s);
            }
            let context = format!("map back {map_back}");
            assert_eq!(serves_point(&w, &s, HALF), map_back, "{context}");
            let aside = state_of(&w, &s, HALF) == Some(State::Aside);
            assert_eq!(aside, !map_back, "{context}");
            assert!(w.change_row(&s).is_none(), "{context}: over");
            assert_eq!(state_of(&w, &t, HALF), Some(State::Serving));
        }
    }
}

/// A source put back to when it waited for the answer to its last page,
/// with nothing newer than its target: its copy reads as its own, and only
/// a next page refused tells it that the range is open there. It does not
/// serve beside it until it gives up.
#[test]
fn a_source_whose_copy_reads_as_its_own_still_gives_way() {
    let mut r = Run::new(100, Settings::Default.config());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    let (s, t) = (split_half(&mut r), shard(1));
    let w = &r.w;
    faults_off_but(
        w,
        Box::new(|_, _, op, body| match op {
            "page" if Page::decode(body).is_ok_and(|p| p.last > 0) => Fate::LostAfter,
            _ => Fate::Deliver,
        }),
    );
    let run = |done: &dyn Fn() -> bool| {
        for _ in 0..200 {
            if done() {
                return;
            }
            w.now.set(w.now.get() + 500);
            w.fire(&s);
        }
        panic!("never");
    };
    run(&|| w.change_row(&t).is_some_and(|t| t.sealed > 0));
    assert_eq!(w.change_row(&s).unwrap().step, Step::Closed);
    w.ctx(&s, true).flush().unwrap();
    let before = w.bucket_of(&s);
    w.faults(false);
    run(&|| w.change_row(&t).is_some_and(|t| t.step == Step::Open));
    w.put_back(&s, &before);
    // Past the closed window: it reopens, and serves.
    w.now.set(w.now.get() + 10_000);
    let mut served = false;
    for _ in 0..60 {
        w.fire(&s);
        w.now.set(w.now.get() + 5_000);
        let own = state_of(w, &s, HALF);
        if own == Some(State::Serving) && !served {
            served = true;
            assert_eq!(put_at(w, &s, &keys[0], b"since"), 200);
        }
    }
    assert!(served, "it reopened");
    assert_eq!(state_of(w, &s, HALF), Some(State::Aside));
    assert_eq!(value_at(w, &s, &keys[0]).unwrap().1, b"since");
    assert_eq!(state_of(w, &t, HALF), Some(State::Serving));
}

/// Put back to before its grant and cancelled at once: it has not cut the
/// range out of its own yet, and gives way all the same.
#[test]
fn a_source_cancelled_as_it_is_granted_again_gives_way() {
    let (f, _) = mid_split(61);
    let (s, t) = (shard(0), shard(1));
    let row = |f: &Frame, n: &str| restored(61, f, &[]).change_row(n);
    let asked = f
        .iter()
        .find(|f| row(f, &s).is_some_and(|r| r.step == Step::Asked))
        .unwrap();
    let open = f
        .iter()
        .find(|f| row(f, &t).is_some_and(|r| r.step == Step::Open))
        .unwrap();
    let w = restored_with(small(), 61, open, &[(&s, asked)]);
    let mut b = Writer::default();
    b.u64(0).bytes(&w.change_row(&s).unwrap().request);
    let a = w.deliver(DRIVER, &s, "cancel", &b.finish()).unwrap();
    assert_eq!(a.0, 200);
    for _ in 0..10 {
        w.now.set(w.now.get() + 5_000);
        w.fire(&s);
    }
    assert_eq!(state_of(&w, &s, 0), Some(State::Serving), "what it keeps");
    assert_eq!(state_of(&w, &s, HALF), Some(State::Aside));
    assert!(w.change_row(&s).is_none());
}

/// A source put back beside its open target takes a write and closes its
/// range, and is then held: the repair takes it on from its commit, which
/// used to delete that write with the rest of the range. It is set aside.
#[test]
fn a_write_a_restored_source_took_is_set_aside_by_a_repair_too() {
    let (w, keys, lo) = put_back_beside_an_open_target(small());
    let s = shard(0);
    assert_eq!(put_at(&w, &s, &keys[0], b"since"), 200);
    let mut row = w.change_row(&s).unwrap();
    row.step = Step::Closed;
    row.closed_at = Some(w.now.get());
    change::save(&mut w.ctx(&s, true), &row).unwrap();
    w.ctx(&s, true)
        .exec(
            "UPDATE wasmkeep_shard_ranges SET state = 'closed' WHERE lo = ?1",
            &[node::pt(lo)],
        )
        .unwrap();
    let report = super::repairs::repair_once(&w).unwrap();
    assert!(report.clean(), "{:?}", report.lines);
    assert_eq!(value_at(&w, &s, &keys[0]).unwrap().1, b"since");
    assert_eq!(state_of(&w, &s, lo), Some(State::Aside));
}

/// The target is put back, to each of its past states, after the source gave
/// way to it. The map still names it, so the source does not serve again:
/// that would be for it to judge which history of the range counts. Its rows
/// stay, aside, and the change ends: `check` says that no shard serves the
/// range, and the advice what to do.
#[test]
fn a_source_that_gave_way_keeps_its_rows_whatever_becomes_of_the_target() {
    let (s, t) = (shard(0), shard(1));
    let (f, _) = mid_split(61);
    let (mut unserved, mut served) = (0, 0);
    for (n, frame) in f.iter().enumerate() {
        let (w, _, lo) = put_back_beside_an_open_target(small());
        faults_off_but(
            &w,
            Box::new(|_, _, op, _| match op {
                "done" => Fate::LostBefore,
                _ => Fate::Deliver,
            }),
        );
        w.fire(&s);
        assert_eq!(state_of(&w, &s, lo), Some(State::Aside), "gave way");
        let own = w.held_by(&s);
        w.put_back(&t, &frame.buckets[&t].clone());
        w.faults(false);
        runs(&w, &s);
        assert_eq!(w.held_by(&s), own, "target back to {n}");
        assert!(w.change_row(&s).is_none(), "target back to {n}");
        let report = w.report(Some(SHARDS - 1));
        let none = |l: &Line| matches!(l, Line::Unserved { .. });
        let told = report.lines.iter().any(none);
        if serves_point(&w, &t, lo) {
            served += 1;
        } else {
            unserved += 1;
            assert!(told, "target back to {n}: {:?}", report.lines);
        }
    }
    assert!(unserved > 0 && served > 0, "{unserved} {served}");
}

/// A map put back too, with its keeper: the keeper commits the change
/// again, so that the map names the target, before the source gives way.
#[test]
fn a_source_gives_way_only_to_the_shard_the_map_names() {
    let (f, _) = mid_split(61);
    let (s, t) = (shard(0), shard(1));
    let step = |f: &Frame, n: &str| restored(61, f, &[]).change_row(n).map(|r| r.step);
    let base = f
        .iter()
        .position(|f| step(f, &t) == Some(Step::Open))
        .unwrap();
    let back = f
        .iter()
        .position(|f| step(f, &s) == Some(Step::Copying))
        .unwrap();
    let mut gave = 0;
    for d in 0..base {
        for k in 0..base {
            let who: [(&str, &Frame); 3] = [(&s, &f[back]), (KEEPER, &f[k]), ("directory", &f[d])];
            let w = restored_with(small(), 61, &f[base], &who);
            for _ in 0..40 {
                later(&w);
                w.fire(&s);
                if state_of(&w, &s, HALF) == Some(State::Aside) {
                    gave += 1;
                    let named = w.map().lookup(HALF).unwrap().target.clone();
                    let ended = w.change_row(&s).is_none();
                    assert!(named == t || !ended, "map {d} keeper {k}: names {named}");
                    break;
                }
            }
        }
    }
    assert!(gave > 0);
}

/// A split, then the merge back, and both shards put back to every pair of
/// moments of it: each is the source of one change and the target of the
/// other, and never does each give way to the other. No row leaves the last
/// shard that holds it. A range that no shard serves in the end is told by
/// `check`, never silent.
#[test]
fn two_shards_never_give_way_to_each_other() {
    let mut r = Run::new(83, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    let mut frames = Vec::new();
    let mut run = |r: &mut Run, source: String| {
        for _ in 0..5_000 {
            for a in 0..2 {
                r.w.ctx(&shard(a), true).flush().unwrap();
            }
            frames.push(r.w.frame());
            if r.w.change_row(&source).is_none() || r.go(1, 0) && r.w.quiescent() {
                return;
            }
        }
        panic!("the change did not end");
    };
    let source = split_half(&mut r);
    run(&mut r, source);
    let keep = directory::Keep::Left;
    let source = r.start(HALF, Kind::Merge { keep }).unwrap();
    assert_eq!(source, shard(1));
    run(&mut r, source);
    let last = frames.len() - 1;
    let ledger = Ledger::new(&frames);
    let (mut gave_way, mut pairs, mut unserved) = (0, 0, 0);
    let stride = (last / histories(4) as usize).max(1);
    for now in (0..=last).step_by(stride).chain([last]) {
        for (a, b) in (0..=now).flat_map(|a| (0..=now).map(move |b| (a, b))) {
            if (a + b) % stride != 0 {
                continue;
            }
            pairs += 1;
            let back: [(&str, &Frame); 2] = [(&shard(0), &frames[a]), (&shard(1), &frames[b])];
            let w = restored_with(small(), 83, &frames[now], &back);
            let context = format!("at {now}, shard 0 from {a}, shard 1 from {b}");
            let before = Ledger::facts(&w);
            let gave = |n: &str| {
                let status = w.deliver(DRIVER, n, "status", &[]).unwrap();
                let status = change::ShardStatus::decode(&status.1).unwrap();
                status.outcomes.iter().any(|o| o.2.contains("gave way"))
            };
            assert!(!gave(&shard(0)) && !gave(&shard(1)), "{context}");
            for i in 0..60 {
                later(&w);
                w.fire(&shard(i % 2));
            }
            assert_eq!(ledger.gone(&before, &w), [], "{context}");
            let both = [gave(&shard(0)), gave(&shard(1))];
            assert_ne!(both, [true, true], "{context}");
            gave_way += u32::from(both != [false, false]);
            let served = [0, HALF].map(|p| (0..2).any(|n| serves_point(&w, &shard(n), p)));
            if served != [true, true] {
                unserved += 1;
                let report = w.report(Some(SHARDS - 1));
                assert!(!report.clean(), "{context}: {:?}", report.lines);
            }
        }
    }
    assert!(gave_way > 0, "{pairs} pairs, no source gave way");
    eprintln!("{pairs} pairs: {gave_way} gave way, {unserved} end with a range not served");
}

// ---- a source deletes only what is served elsewhere ----

/// The source's alarms, for a while.
fn runs(w: &World, name: &str) {
    for _ in 0..20 {
        w.now.set(w.now.get() + 5_000);
        w.fire(name);
    }
}

/// The change ended long ago and the range moved on, or came back: "ended"
/// says nothing of who has the rows, so a source put back into its cleaning
/// deletes none. They are set aside, the change ends, and `check` says so.
#[test]
fn a_source_put_back_into_its_cleaning_deletes_nothing_on_an_end() {
    const REST: u64 = HALF + HALF / 2;
    for then in [
        None,
        Some(Kind::Split { at: REST }),
        Some(Kind::Merge {
            keep: directory::Keep::Left,
        }),
    ] {
        let mut r = Run::new(62, small());
        let keys = upper_keys(&r);
        for k in &keys {
            put_known(&mut r, k, b"v");
        }
        let s = split_half(&mut r);
        r.w.faults(false);
        until(&r.w, &s, "cleaning", &|| {
            r.w.change_row(&s).is_some_and(|c| c.step == Step::Cleaning)
        });
        r.w.ctx(&s, true).flush().unwrap();
        let copy = r.w.bucket_of(&s);
        assert!(r.go(5_000, 0));
        if let Some(kind) = then {
            r.start(HALF, kind).unwrap();
            assert!(r.go(5_000, 0));
        }
        let w = &r.w;
        w.put_back(&s, &copy);
        let own = w.held_by(&s);
        runs(w, &s);
        assert_eq!(w.held_by(&s), own, "{then:?}");
        assert!(w.change_row(&s).is_none(), "{then:?}: over");
        assert_eq!(state_of(w, &s, HALF), Some(State::Aside), "{then:?}");
        let status = w.deliver(DRIVER, &s, "status", &[]).unwrap();
        let status = change::ShardStatus::decode(&status.1).unwrap();
        assert!(status.outcomes[0].2.contains("not cleaned"), "{then:?}");
        let report = w.report(Some(SHARDS - 1));
        assert!(
            report
                .lines
                .iter()
                .any(|l| matches!(l, Line::Aside { shard: 0, .. })),
            "{:?}",
            report.lines
        );
    }
}

// ---- a target that was itself put back ----

/// Pages past `limit` do not arrive.
fn pages_up_to(w: &World) -> std::rc::Rc<Cell<u64>> {
    let limit = std::rc::Rc::new(Cell::new(0));
    let l = limit.clone();
    faults_off_but(
        w,
        Box::new(move |_, _, op, body| match op {
            "page" if Page::decode(body).is_ok_and(|p| p.seq > l.get()) => Fate::LostBefore,
            _ => Fate::Deliver,
        }),
    );
    limit
}
fn until(w: &World, name: &str, what: &str, done: &dyn Fn() -> bool) {
    for _ in 0..4_000 {
        if done() {
            return;
        }
        w.now.set(w.now.get() + 2_000);
        w.fire(name);
    }
    panic!("never: {what}");
}

/// Two copies of one change that end with a page of the same number are not
/// the same copy (#932): the target, put back to the first while the source
/// sends the second, takes no page of it, and the copy starts again. The
/// second began because the target was put back once before, or because the
/// source's node died just after a page was answered: one restore is then
/// enough. Each guard alone does it: the target's own incarnation (with a
/// source that names no page before), and the page before (with a host that
/// says no incarnation). With neither, as beside a target before 0.18, only
/// the source's own record of the page before is left, which it compares
/// when it asks how far the copy got: not when its last page was answered.
#[test]
fn a_page_is_never_put_on_another_copy_of_the_same_length() {
    for n in 0..16 {
        let [died, host, older, last] = [1, 2, 4, 8].map(|bit| n & bit != 0);
        let context = format!("died {died}, host {host}, source older {older}, last {last}");
        if died && last {
            // The source has then flushed what its last page was answered.
            continue;
        }
        let patient = Config {
            give_up_after_ms: 0,
            ..small()
        };
        let mut r = Run::new(63, patient);
        let keys = upper_keys(&r);
        for k in &keys {
            put_known(&mut r, k, b"old");
        }
        r.w.no_header.set(!host);
        let (s, t) = (split_half(&mut r), shard(1));
        if older {
            r.w.older.borrow_mut().insert(s.clone());
        }
        let w = &r.w;
        let limit = pages_up_to(w);
        let copy = || {
            let row = w.change_row(&t);
            row.map_or((0, 0), |c| (c.round, c.have.unwrap_or(0)))
        };
        let empty = w.bucket_of(&t);
        limit.set(1);
        until(w, &s, "the first page", &|| copy().1 == 1);
        // The page put on the wrong copy is one of many, or the last one,
        // which seals it.
        let writes = if last { &keys[..4] } else { &keys[..] };
        let put = |k: &Vec<u8>, v: &[u8]| {
            for _ in 0..100 {
                if put_at(w, &s, k, v) == 200 {
                    return;
                }
                w.now.set(w.now.get() + 2_000);
                w.fire(&s);
            }
            panic!("{context}: never taken");
        };
        writes.iter().for_each(|k| put(k, b"new"));
        while w.change_row(&t).unwrap().cursor != change::WALKED {
            limit.set(limit.get() + 1);
            until(w, &s, "the walk", &|| copy().1 == limit.get());
        }
        let walk = limit.get();
        limit.set(walk + 1);
        until(w, &s, "a page of the writes", &|| copy().1 == walk + 1);
        w.ctx(&t, true).flush().unwrap();
        let first = w.bucket_of(&t);
        limit.set(walk);
        if died {
            w.kill(&s);
        } else {
            w.put_back(&t, &empty);
        }
        until(w, &s, "the walk again", &|| {
            copy().0 > 1 && copy().1 == walk
        });
        writes.iter().for_each(|k| put(k, b"last"));
        limit.set(walk + 1);
        until(w, &s, "a page of the last writes", &|| copy().1 == walk + 1);
        assert!(w.held_by(&t).values().any(|v| v.1 == b"last"));
        if !host && older {
            // Its next page fails: it will ask how far the copy got.
            until(w, &s, "a page lost", &|| {
                w.change_row(&s).unwrap().have.is_none()
            });
        }
        w.put_back(&t, &first);
        limit.set(u64::MAX);
        until(w, &s, "the end", &|| w.change_row(&s).is_none());
        for k in writes {
            let v = value_at(w, &t, k).unwrap();
            assert_eq!(v.1, b"last", "{context}: {}", String::from_utf8_lossy(k));
        }
    }
}

/// A `reset` and every page of its round arrive again, late, at a target put
/// back since, whose source has deleted its rows and is gone (#922): what
/// the target was put back to is all there is of the range, and none of it
/// goes. Whatever state of the first copy it is put back to.
#[test]
fn a_late_reset_and_its_pages_take_nothing_from_a_target_put_back() {
    let mut r = Run::new(64, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"v");
    }
    let (s, t) = (split_half(&mut r), shard(1));
    let w = &r.w;
    let limit = pages_up_to(w);
    let copy = || {
        let row = w.change_row(&t);
        row.map_or((0, 0), |c| (c.round, c.have.unwrap_or(0)))
    };
    let mut states = vec![w.bucket_of(&t)];
    for n in 1..=3 {
        limit.set(n);
        until(w, &s, "a page", &|| copy().1 == n);
        w.ctx(&t, true).flush().unwrap();
        states.push(w.bucket_of(&t));
    }
    // The copy starts again; every call of the new round is kept.
    let sent = std::rc::Rc::new(RefCell::new(Vec::new()));
    let calls = sent.clone();
    w.put_back(&t, &states[1]);
    w.f.borrow_mut().script = Some(Box::new(move |_, _, op, body| {
        if matches!(op, "reset" | "page") {
            calls.borrow_mut().push((op.to_owned(), body.to_vec()));
        }
        Fate::Deliver
    }));
    until(w, &s, "the end", &|| w.change_row(&s).is_none());
    let by = w.incarnation(&s);
    let sent = sent.take();
    let resets = sent.iter().filter(|c| c.0 == "reset").count();
    assert!(resets >= 2 && sent.len() > resets + 3, "{resets} resets");
    for (n, state) in states.iter().enumerate() {
        w.put_back(&t, state);
        let before = w.held_by(&t);
        for (op, body) in &sent {
            let a = w.deliver_as(&by, &s, &t, op, body).unwrap();
            let now = w.held_by(&t);
            let kept = before.iter().all(|(k, v)| now.get(k) == Some(v));
            assert!(kept, "state {n}, {op}: {a:?}");
        }
    }
}

/// A `reset` names the copy it empties: a second delivery of one that was
/// obeyed, with its token, empties nothing of the copy that came after.
#[test]
fn a_token_names_one_copy_only() {
    let mut r = Run::new(65, small());
    let (s, t) = (split_half(&mut r), shard(1));
    let w = &r.w;
    let limit = pages_up_to(w);
    let have = || w.change_row(&t).and_then(|c| c.have).unwrap_or(0);
    limit.set(2);
    until(w, &s, "two pages", &|| have() == 2);
    let reset = |round, token: Vec<u8>| {
        let (op, held, token) = (1, false, Some(token));
        let r = incarnation::Reset {
            op,
            round,
            token,
            held,
        };
        w.deliver(&s, &t, "reset", &r.encode()).unwrap()
    };
    let refused = reset(2, Vec::new());
    let token = incarnation::asked_token(&refused.1).unwrap();
    assert!(refused.0 == 409 && refused.1.starts_with(b"token "));
    assert!(have() == 2 && !token.is_empty());
    while reset(2, token.clone()).1 != 1u64.to_be_bytes() {}
    assert_eq!((have(), w.held_by(&t).len()), (0, 0));
    until(w, &s, "two pages again", &|| have() == 2);
    let before = w.held_by(&t);
    assert_eq!(reset(9, token).0, 409);
    assert_eq!(w.held_by(&t), before);
}

// ---- random histories ----

/// The shards' settings of a history. These tests once ran only a source
/// that never gives up, which hid #919: every random history takes one of
/// these in turn, the defaults among them.
#[derive(Debug, Clone, Copy)]
enum Settings {
    /// The defaults, but for pages of a few rows: a copy of one page has no
    /// middle to be put back to.
    Default,
    /// The defaults.
    Whole,
    /// Budgets a few steps long.
    Short,
    /// Neither reopens nor gives up.
    Patient,
}
impl Settings {
    fn of(seed: u64) -> Self {
        use Settings::{Default, Patient, Short, Whole};
        [Default, Short, Default, Patient, Whole][(seed / 7 % 5) as usize]
    }
    fn config(self) -> Config {
        let small = small();
        match self {
            Self::Default => Config {
                page_rows: small.page_rows,
                page_bytes: small.page_bytes,
                clean_rows: small.clean_rows,
                ..Config::default()
            },
            Self::Whole => Config::default(),
            Self::Short => small,
            Self::Patient => Config {
                give_up_after_ms: 0,
                close_budget_ms: 1_000_000_000,
                ..small
            },
        }
    }
}

/// A row as clients know it: its key and its value, never given twice.
type Fact = (Vec<u8>, Vec<u8>);
/// What clients were told, against what the shards hold. A value may leave
/// the last shard that holds it (serving or not, aside too) only when a
/// restore takes it, or when a write or a delete that a client made over it
/// is there in its place. Any other event that takes it loses it.
///
/// It does not see a deleted key that comes back, nor, once a shard was put
/// back, which of two values held is the one served: a restore brings back
/// both. [`Ledger::answers`] counts the two.
#[derive(Default)]
struct Ledger {
    /// Each value, and those it was written over, directly or not.
    over: BTreeMap<Fact, BTreeSet<Fact>>,
    /// Values a client deleted, and those they were written over.
    deleted: BTreeSet<Fact>,
    /// What each key was last given (`None`: deleted).
    last: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    lost: Vec<String>,
    /// Taken by a call from before a restore, as a moment before it.
    earlier: u64,
}
impl Ledger {
    /// Every row of the frames, in the order of its version: the one history
    /// they come from.
    fn new(frames: &[Frame]) -> Self {
        let mut by_key = BTreeMap::<Vec<u8>, BTreeMap<u64, Vec<u8>>>::new();
        for f in frames {
            for n in 0..3 {
                let rows = rows_in(&f.buckets[&shard(n)]);
                for (k, (version, value)) in rows {
                    by_key.entry(k).or_default().insert(version, value);
                }
            }
        }
        let mut l = Self::default();
        for (k, versions) in by_key {
            let mut under = BTreeSet::new();
            for value in versions.into_values() {
                let fact = (k.clone(), value);
                l.over.insert(fact.clone(), under.clone());
                under.insert(fact);
            }
        }
        l
    }
    fn facts(w: &World) -> BTreeSet<Fact> {
        let of = |n| w.held_by(&shard(n)).into_iter().map(|(k, v)| (k, v.1));
        (0..3).flat_map(of).collect()
    }
    fn under(&self, fact: &Fact) -> BTreeSet<Fact> {
        let mut all = self.over.get(fact).cloned().unwrap_or_default();
        all.insert(fact.clone());
        all
    }
    fn wrote(&mut self, key: &[u8], before: Option<Vec<u8>>, value: Option<&[u8]>) {
        self.last.insert(key.to_vec(), value.map(<[u8]>::to_vec));
        let under = before.map_or(BTreeSet::new(), |b| self.under(&(key.to_vec(), b)));
        match value {
            Some(v) => {
                self.over.insert((key.to_vec(), v.to_vec()), under);
            }
            None => self.deleted.extend(under),
        }
    }
    /// What the shard the map names answers for each key, against what the
    /// key was last given. A deleted key that is back is as wrong as an old
    /// value.
    fn answers(&self, w: &World, keys: &[Vec<u8>]) -> Answers {
        let (map, held) = (w.map(), Self::facts(w));
        let mut all = Answers::default();
        for key in keys {
            let point = directory::point(key);
            let named = &map.lookup(point).unwrap().target;
            let served = serves_point(w, named, point);
            let value = value_at(w, named, key).filter(|_| served).map(|v| v.1);
            let Some(last) = self.last.get(key) else {
                continue;
            };
            let kept = last
                .as_ref()
                .is_some_and(|v| held.contains(&(key.clone(), v.clone())));
            match (served, value == *last, kept) {
                (true, true, _) => {}
                (true, false, _) if last.is_none() => all.back += 1,
                (true, false, true) => all.wrong += 1,
                (true, false, false) => all.taken += 1,
                (false, _, _) => all.unserved += 1,
            }
        }
        all
    }
    /// The values `before` held and no shard holds now, nor one over them.
    fn gone(&self, before: &BTreeSet<Fact>, w: &World) -> Vec<Fact> {
        let after = Self::facts(w);
        let kept = |f: &Fact| {
            self.deleted.contains(f)
                || after
                    .iter()
                    .any(|a| a.0 == f.0 && self.over.get(a).is_some_and(|o| o.contains(f)))
        };
        before
            .difference(&after)
            .filter(|f| !kept(f))
            .cloned()
            .collect()
    }
}
fn rows_in(copy: &Snapshot) -> Held {
    let conn = restore(copy);
    let mut q = conn
        .prepare("SELECT key, version, value FROM wasmkeep_shard_kv")
        .unwrap();
    let rows = q.query_map([], |r| {
        let version: i64 = r.get(1)?;
        Ok((r.get(0)?, (version.cast_unsigned(), r.get(2)?)))
    });
    rows.unwrap().map(Result::unwrap).collect()
}

/// A change to put shards back into: its frames, the shard that gives the
/// range, and the range's keys.
struct Story {
    frames: Vec<Frame>,
    source: u64,
    target: u64,
    keys: Vec<Vec<u8>>,
    /// The first frame of the change: those before it are the shards' past
    /// only, in which they held the range in another change.
    first: usize,
    /// The frames in which the source copies and the target holds a page.
    copying: Vec<usize>,
}
impl Story {
    fn new(frames: Vec<Frame>, (source, target): (u64, u64), keys: Vec<Vec<u8>>) -> Self {
        Self::chained(frames, 0, (source, target), keys)
    }
    fn chained(
        frames: Vec<Frame>,
        first: usize,
        (source, target): (u64, u64),
        keys: Vec<Vec<u8>>,
    ) -> Self {
        let inside = |f: &Frame| {
            let w = restored_with(small(), 1, f, &[]);
            let step = w.change_row(&shard(source)).map(|r| r.step);
            let have = w.change_row(&shard(target)).and_then(|r| r.have);
            step == Some(Step::Copying) && have > Some(0)
        };
        let copying = (first..frames.len())
            .filter(|i| inside(&frames[*i]))
            .collect();
        Self {
            frames,
            source,
            target,
            keys,
            first,
            copying,
        }
    }
}
/// The keys of a history that are not answered with what they were last
/// given: see [`Ledger::answers`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Answers {
    /// Answered wrong, its last value being on a shard: aside, most often.
    wrong: u64,
    /// Answered, though it was deleted.
    back: u64,
    /// Answered wrong, and right nowhere: a restore took the last value.
    taken: u64,
    /// Not answered: nobody serves the range.
    unserved: u64,
}
#[derive(Debug, Default)]
struct End {
    lost: Vec<String>,
    earlier: u64,
    kept: bool,
    /// What is answered at the end, the repairs done.
    answers: Answers,
    /// What held repairs made of it, once lifted.
    repaired: String,
    trace: Vec<String>,
}
/// One history: from some step of a change on, clients write and delete at
/// the shard the map names and at the source, the source and the target are
/// put back to anything they were, calls are lost, late or repeated, actors
/// die, and time goes by from a page's gap to past the hour a source gives
/// up after. Then all of it ends, and an operator repairs what is left.
fn explore(seed: u64, story: &Story, restores: (u64, u64, u64)) -> End {
    wander(seed, story, restores, false)
}
/// [`explore`], or cut short: at some moment an operator comes, and does
/// what [`Operator`] does.
fn wander(seed: u64, story: &Story, restores: (u64, u64, u64), cut: bool) -> End {
    let (source, target) = (shard(story.source), shard(story.target));
    let (frames, keys) = (&story.frames, &story.keys);
    let mut rng = Rng::new(seed);
    for _ in 0..4 {
        rng.next();
    }
    let settings = Settings::of(seed);
    // Half of them from inside the copy, where most rules are.
    let inside: Vec<usize> = if rng.chance(0.5) {
        story.copying.clone()
    } else {
        (story.first..frames.len()).collect()
    };
    let base = inside[rng.below(inside.len() as u64) as usize];
    let w = restored_with(settings.config(), seed, &frames[base], &[]);
    let mut ledger = Ledger::new(&frames[..=base]);
    ledger.last = keys
        .iter()
        .map(|k| {
            // Who has the range: the shard that serves it, or the source
            // that has closed it.
            let point = directory::point(k);
            let state = |n: u64| {
                let ranges = node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0;
                let mut at = ranges.into_iter().filter(|r| r.lo <= point);
                at.find(|r| r.hi.is_none_or(|h| point < h)).map(|r| r.state)
            };
            let with = |s: State| (0..3).find(|n| state(*n) == Some(s));
            let n = with(State::Serving)
                .or_else(|| with(State::Closed))
                .unwrap();
            (k.clone(), value_at(&w, &shard(n), k).map(|v| v.1))
        })
        .collect();
    let mut trace = vec![format!("{settings:?}, from frame {base}")];
    // Everything each shard can be put back to: its past, then what follows.
    let third = shard(3 - story.source - story.target);
    let mut dirs: Vec<_> = frames[..=base].iter().map(|f| f.dir.clone()).collect();
    let mut past: BTreeMap<String, Vec<Snapshot>> = [&source, &target, &third, &KEEPER.to_owned()]
        .into_iter()
        .map(|n| {
            let all = frames[..=base].iter().map(|f| f.buckets[n].clone());
            (n.clone(), all.collect())
        })
        .collect();
    let mut left = |n: u64| if n == 0 { 0 } else { 1 + rng.below(n) };
    let (mut s_left, mut t_left) = (left(restores.0), left(restores.1));
    // The third shard, which holds a part of the range in some stories; the
    // keeper, or the map.
    let (mut o_left, mut m_left) = (left(restores.0.max(restores.1)), left(restores.2));
    let hard = rng.chance(0.3);
    w.faults(true);
    w.f.borrow_mut().p = Probs {
        lost_before: 0.1,
        lost_after: 0.1,
        late: 0.15,
        duplicate: 0.1,
        kill: if hard { 0.01 } else { 0.0 },
        upload: if hard { 0.3 } else { 0.0 },
        uploading: if hard { 0.1 } else { 0.0 },
        ..Probs::default()
    };
    // Some calls find every late one just ahead of them.
    w.f.borrow_mut().script = Some(Box::new({
        let mut rng = Rng::new(seed ^ 0x6c61_7465);
        move |_, _, _, _| {
            if rng.chance(0.04) {
                Fate::LateFirst
            } else {
                Fate::Random
            }
        }
    }));
    let show = |w: &World| {
        let one = |n: &String| {
            w.change_row(n).map_or("-".to_owned(), |r| {
                let kept = if r.copy.kept { " kept" } else { "" };
                format!("{} r{} s{}{kept}", r.step.as_str(), r.round, r.sealed)
            })
        };
        format!("[{} | {}]", one(&source), one(&target))
    };
    // Where an actor is put back to: half the time, a moment ago.
    let point = |rng: &mut Rng, n: usize| {
        let near = match rng.below(4) {
            0 => n.min(2),
            1 => n.min(4),
            _ => n,
        };
        n - 1 - rng.below(near as u64) as usize
    };
    let mut writes = 0;
    // What the source held just before each of its restores: a call from
    // before the first can land after the second.
    let mut held_then = Vec::<Held>::new();
    let steps = if cut {
        rng.below(40)
    } else {
        20 + rng.below(40)
    };
    let mut i = 0;
    loop {
        if cut && i == steps {
            break;
        }
        // After the last step: what is late lands, and every alarm runs.
        let ending = i >= steps;
        if i == steps {
            w.faults(false);
            w.f.borrow_mut().script = None;
            for c in w.dir_late.borrow_mut().split_off(0) {
                w.late_dir(&c);
            }
        }
        i += 1;
        let before = Ledger::facts(&w);
        let deaths = w.f.borrow().kills;
        let buckets = hard.then(|| [0, 1, 2].map(|n| w.bucket_of(&shard(n))));
        // A source is put back more often while a `reset` that carries a
        // token is on its way.
        let token = |l: &LateCall| {
            l.2 == "reset"
                && incarnation::Reset::decode(&l.3)
                    .is_ok_and(|r| r.token.is_some_and(|t| !t.is_empty()))
        };
        let racing = s_left > 0 && w.late.borrow().iter().any(token) && rng.chance(0.4);
        let action = match (ending, racing) {
            (true, _) if !w.late.borrow().is_empty() => 5,
            // One that never gives up waits for an operator's cancel.
            (true, _) if i == steps + 150 && matches!(settings, Settings::Patient) => 13,
            (true, _) => 9,
            (_, true) => 0,
            _ => rng.below(14),
        };
        let mut restored = false;
        // A call from before a restore of its source, still on its way. Only
        // the event that delivers one is excused.
        let old = |l: &LateCall| {
            matches!(l.2.as_str(), "drop" | "reset")
                && l.0 == source
                && l.4 != w.incarnation(&source)
        };
        let olds = |w: &World| w.late.borrow().iter().filter(|l| old(l)).count();
        let old_before = olds(&w);
        let heard = w.change_row(&target).and_then(|r| r.copy.heard);
        let unheard = heard != w.incarnation(&source).caller;
        let what = match action {
            0 if s_left > 0 => {
                s_left -= 1;
                restored = true;
                let to = point(&mut rng, past[&source].len());
                held_then.push(w.held_by(&source));
                w.put_back(&source, &past[&source][to].clone());
                let scope = rng.chance(0.3);
                w.actors[&source].borrow_mut().scope += u64::from(scope);
                format!("source put back to {to}, new scope {scope}")
            }
            1 if t_left > 0 => {
                t_left -= 1;
                restored = true;
                let to = point(&mut rng, past[&target].len());
                w.put_back(&target, &past[&target][to].clone());
                format!("target put back to {to}")
            }
            7 if o_left > 0 && past[&third].len() > 1 => {
                o_left -= 1;
                restored = true;
                let to = point(&mut rng, past[&third].len());
                w.put_back(&third, &past[&third][to].clone());
                format!("the third shard put back to {to}")
            }
            8 if m_left > 0 => {
                m_left -= 1;
                restored = true;
                if rng.chance(0.5) {
                    let to = point(&mut rng, dirs.len());
                    w.dir.borrow_mut().clone_from(&dirs[to]);
                    format!("the map put back to {to}")
                } else {
                    let to = point(&mut rng, past[KEEPER].len());
                    w.put_back(KEEPER, &past[KEEPER][to].clone());
                    format!("the keeper put back to {to}")
                }
            }
            2..=4 => {
                // One key, or more than a page of them: the next page then
                // leaves while the source still copies.
                let n = if rng.chance(0.3) { 6 } else { 1 };
                let mut what = String::new();
                for _ in 0..n {
                    let key = &keys[rng.below(keys.len() as u64) as usize];
                    let map = w.map();
                    let named = map.lookup(directory::point(key)).unwrap().target.clone();
                    let to = if rng.chance(0.5) { &named } else { &source };
                    let old = value_at(&w, to, key).map(|v| v.1);
                    writes += 1;
                    let value = rng.chance(0.8).then(|| format!("n{writes}").into_bytes());
                    let options = PutOptions {
                        durable: true,
                        ..PutOptions::default()
                    };
                    let op = match &value {
                        Some(v) => KeyOp::Put {
                            value: v.clone(),
                            options,
                        },
                        None => KeyOp::Delete {
                            expect: Expect::Any,
                            durable: true,
                        },
                    };
                    let r = w.client(to, key, op).map(|r| r.0);
                    // One not acknowledged may have been made all the same.
                    let now = value_at(&w, to, key).map(|v| v.1);
                    if now == value && now != old {
                        ledger.wrote(key, old, value.as_deref());
                    }
                    let (key, put) = (String::from_utf8_lossy(key), value.is_some());
                    what += &format!("{to} takes n{writes} ({put}) of {key}: {r:?}; ");
                }
                what
            }
            13 => {
                let mut b = Writer::default();
                let request = w.change_row(&source).map(|r| r.request);
                b.u64(0).bytes(&request.unwrap_or_default());
                let r = w.deliver(DRIVER, &source, "cancel", &b.finish());
                format!("an operator cancels: {:?}", r.map(|r| r.0))
            }
            5 | 6 if !w.late.borrow().is_empty() => {
                let i = rng.below(w.late.borrow().len() as u64) as usize;
                let (from, to, op, body, by) = w.late.borrow_mut().remove(i);
                let r = w.deliver_as(&by, &from, &to, &op, &body);
                format!("late {op}: {:?}", r.map(|r| r.0))
            }
            _ => {
                let wait = [50, 700, 6_000, 100_000, 4_000_000][rng.below(5) as usize];
                w.now.set(w.now.get() + wait);
                let who = match rng.below(9) {
                    0 | 8 => &target,
                    1 => KEEPER,
                    2 => &third,
                    _ => &source,
                };
                w.fire(who);
                format!("{who} runs {wait} ms later")
            }
        };
        trace.push(format!("{what} {}", show(&w)));
        if !restored {
            let excused = unheard && olds(&w) < old_before;
            for fact in ledger.gone(&before, &w) {
                let (key, value) = &fact;
                // A write that no bucket held goes with an actor that dies.
                if w.f.borrow().kills > deaths
                    && let Some(b) = &buckets
                    && !b
                        .iter()
                        .any(|b| rows_in(b).get(key).is_some_and(|v| v.1 == *value))
                {
                    continue;
                }
                // The source held it then, or a value a client wrote over it.
                let had = |all: &Vec<Held>| {
                    let rows = all.iter().filter_map(|h| h.get(key));
                    rows.map(|v| (key.clone(), v.1.clone()))
                        .any(|r| ledger.under(&r).contains(&fact))
                };
                if excused && had(&held_then) {
                    ledger.earlier += 1;
                } else {
                    let text = String::from_utf8_lossy;
                    ledger
                        .lost
                        .push(format!("{} = {}: {what}", text(key), text(value)));
                }
            }
        }
        let dir = w.dir.borrow().clone();
        if !ending && dirs.last() != Some(&dir) {
            dirs.push(dir);
        }
        for (n, all) in &mut past {
            let now = w.bucket_of(n);
            if !ending && all.last() != Some(&now) {
                all.push(now);
            }
        }
        if !ledger.lost.is_empty() || i > steps + 300 {
            break;
        }
        if ending && w.late.borrow().is_empty() && w.change_row(&source).is_none() {
            break;
        }
    }
    let kept = w.change_row(&target).is_some_and(|r| r.copy.kept);
    let mut repaired = String::from("lost");
    if cut {
        // What is still on its way arrives, or never does.
        w.faults(false);
        w.f.borrow_mut().script = None;
        let late: Vec<_> = w.late.borrow_mut().drain(..).collect();
        for (from, to, op, body, by) in late {
            if rng.chance(0.5) {
                let _ = w.deliver_as(&by, &from, &to, &op, &body);
            }
        }
        let mut operator = Operator {
            w: &w,
            held: false,
            past: &past,
            exports: BTreeMap::new(),
        };
        operator.hold(rng.chance(0.5));
        repaired = operator.follow(&mut trace);
        if repaired.starts_with("clean") {
            operator.write_again(&ledger);
        }
    } else if ledger.lost.is_empty() {
        let before = Ledger::facts(&w);
        repaired = repair_checked(&w, false);
        trace.push(format!("{repaired} {}", show(&w)));
        for (key, value) in ledger.gone(&before, &w) {
            let text = String::from_utf8_lossy;
            ledger
                .lost
                .push(format!("{} = {}: the repair", text(&key), text(&value)));
        }
    }
    // An actor that died took with it writes it had not made durable.
    let answers = if w.f.borrow().kills == 0 {
        ledger.answers(&w, keys)
    } else {
        Answers::default()
    };
    End {
        answers,
        lost: ledger.lost,
        earlier: ledger.earlier,
        kept,
        repaired,
        trace,
    }
}
/// The operator does what the advice says, to the letter, and nothing else:
/// a report that is not clean and says nothing to do is a bug. Told to put a
/// shard back, it does, to the last moment at which the shard served the
/// range, if it ever did. What it is told to export it exports, before it
/// drops it; once done, it writes each key's last value again if an export
/// has it and the map does not answer it.
///
/// Ends clean, with nothing more to do; at a choice that is the operator's
/// (no copy is complete and no moment is); or, the bug this looks for, after
/// too many steps.
struct Operator<'a> {
    w: &'a World,
    held: bool,
    past: &'a BTreeMap<String, Vec<Snapshot>>,
    exports: BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>,
}
impl Operator<'_> {
    fn hold(&mut self, held: bool) {
        self.held = held;
        self.w.set_hold(held.then_some("m"));
    }
    /// A repair that says to run it again is run again.
    fn repair(&self) -> Result<(), String> {
        for _ in 0..5 {
            match super::repairs::repair_once(self.w) {
                Err(Error::NotBuilt(m)) if m.ends_with("run repair again") => {}
                // Old rows that hid it are aside now: the next `check` says
                // what brings the range back.
                Err(Error::Refused(m)) if m.starts_with("lost") || m.starts_with("stale") => {
                    return Ok(());
                }
                r => return r.map(|_| ()).map_err(|e| format!("refused: {e:?}")),
            }
        }
        Err("repair never ends".into())
    }
    fn export(&mut self) {
        for (key, (_, value)) in (0..3).flat_map(|n| self.w.held_by(&shard(n))) {
            self.exports.entry(key).or_default().insert(value);
        }
    }
    /// The last moment of the shard's history at which it served the point.
    fn put_back(&self, name: &str, point: u64) -> bool {
        let good = |s: &&Snapshot| {
            bucket_ranges(s).iter().any(|r| {
                r.state == State::Serving && r.lo <= point && r.hi.is_none_or(|h| point < h)
            })
        };
        let found = self.past.get(name).and_then(|p| p.iter().rev().find(good));
        found.is_some_and(|s| {
            self.w.put_back(name, s);
            true
        })
    }
    fn alarms(&self, most: usize) {
        for _ in 0..most {
            let Some((at, name)) = self.w.next_alarm() else {
                break;
            };
            self.w.now.set(self.w.now.get().max(at) + 1);
            self.w.fire(&name);
        }
    }
    fn follow(&mut self, trace: &mut Vec<String>) -> String {
        let names = Names::new("kv", "m");
        let number = |text: &str, after: &str| -> Option<u64> {
            let rest = &text[text.find(after)? + after.len()..];
            rest.split([',', ')', ' ']).next()?.parse().ok()
        };
        let mut restored = BTreeSet::new();
        for step in 0..16 {
            let report = self.w.report(Some(SHARDS - 1));
            let lines = report.lines.iter();
            let lines = lines.filter(|l| !matches!(l, Line::NotHeld(_)));
            let lines: Vec<_> = lines.map(ToString::to_string).collect();
            let advice = crate::shard::advice::advice(&names, &report);
            let held = self.held;
            trace.push(format!("operator, held {held}: {lines:?} {advice:?}"));
            let Some(text) = advice.last().filter(|t| t.contains("Next")) else {
                if !report.clean() || held {
                    return format!("nothing to do: {lines:?}");
                }
                // A change that goes on by itself is let end.
                let runs = |l: &Line| matches!(l, Line::Change { .. });
                if !report.lines.iter().any(runs) {
                    return format!("clean after {step}");
                }
                self.alarms(400);
                continue;
            };
            let next = &text[text.find("Next").unwrap()..];
            if next.contains("hold the map") {
                self.hold(true);
            }
            self.export();
            // Put back, when that is offered and there is a moment for it.
            let mut done = false;
            if next.contains("What is left to you") {
                return format!("by the table: {lines:?}");
            }
            if let Some((_, rest)) = next.split_once("put kv/") {
                let name = rest.split([' ', ',']).next().unwrap();
                let name = &format!("kv/{name}");
                let at = report.lines.iter().find_map(|l| match l {
                    Line::Lost { lo, .. } | Line::Stale { lo, .. } | Line::Unserved { lo, .. } => {
                        Some(*lo)
                    }
                    _ => None,
                });
                let at = at.expect("a range");
                done = restored.insert((name.clone(), at)) && self.put_back(name, at);
                if !done && !next.contains("Admin::") {
                    return format!("operator: {}", lines.join("; "));
                }
            }
            if done {
                continue;
            }
            for call in next.split("Admin::clear_aside(").skip(1) {
                let f: Vec<_> = call.split(", ").collect();
                let how = if f[3].starts_with("AsideHow::Reopen") {
                    AsideHow::Reopen
                } else {
                    let rows = number(call, "rows: ").expect("a count");
                    AsideHow::Drop { rows }
                };
                let at = (f[1].parse().unwrap(), f[2].parse().unwrap());
                if let Err(e) = clear_aside(self.w, at, how) {
                    return format!("the advice was refused: {e:?}");
                }
            }
            if let Some(highest) = number(next, "Admin::repair(") {
                assert_eq!(highest, SHARDS - 1, "{text}");
                if let Err(e) = self.repair() {
                    return e;
                }
            }
            if next.contains("lift the hold") || next.contains("in a moment") {
                self.hold(false);
                self.alarms(12);
            }
        }
        "looped".into()
    }
    /// Each key's last value, if an export has it and the map does not
    /// answer it, written again.
    fn write_again(&self, ledger: &Ledger) {
        for (key, last) in &ledger.last {
            let Some(last) = last else { continue };
            let map = self.w.map();
            let named = &map.lookup(directory::point(key)).unwrap().target;
            let now = value_at(self.w, named, key).map(|v| v.1);
            let has = self.exports.get(key).is_some_and(|v| v.contains(last));
            if has && now.as_ref() != Some(last) {
                assert_eq!(put_at(self.w, named, key, last), 200);
            }
        }
    }
}

/// An instruction that loops is worse than none, and so is one that ends
/// clean over the wrong rows. From any moment of any history, held or not,
/// what [`Admin::advice`] says leads in a few steps to a clean map that
/// answers every key with its last value, if any shard or its history as
/// far as the advice names it still had that; or to a choice that is the
/// operator's.
#[test]
fn the_advice_followed_to_the_letter_ends() {
    let stories = stories();
    let mut ends = BTreeMap::<String, u64>::new();
    let mut most = 0;
    let kinds = [
        (1, 0, 0),
        (3, 0, 0),
        (0, 3, 0),
        (1, 1, 0),
        (2, 2, 0),
        (1, 1, 1),
        (0, 0, 2),
    ];
    for restores in kinds {
        for seed in seeds(60) {
            let _named = Seed(seed);
            let story = &stories[(seed % stories.len() as u64) as usize];
            let e = wander(seed, story, restores, true);
            let context = || format!("restores {restores:?} seed {seed}: {:#?}", e.trace);
            if let Some(n) = e.repaired.strip_prefix("clean after ") {
                most = most.max(n.parse().unwrap());
                let Answers {
                    wrong, unserved, ..
                } = e.answers;
                assert_eq!((wrong, unserved), (0, 0), "{}", context());
            } else {
                assert!(
                    e.repaired.starts_with("operator"),
                    "{} {}",
                    e.repaired,
                    context()
                );
            }
            let end = e.repaired.split([' ', ':']).next().unwrap().to_owned();
            *ends.entry(end).or_default() += 1;
        }
    }
    eprintln!("the advice followed: {ends:?}, at most {most} steps");
}

/// The frames of a split, or of the merge back, while its source and target
/// speak, with durable writes to the moving range and no deletion.
fn mid_change(seed: u64, merge: bool) -> Story {
    mid_change_with(seed, merge, 0)
}
/// [`mid_change`], its first `lost` `open` calls lost: frames in which the
/// source has committed beside a sealed copy.
fn mid_change_with(seed: u64, merge: bool, lost: u32) -> Story {
    let mut r = if merge {
        two(seed)
    } else {
        Run::new(seed, small())
    };
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, format!("old{seed}").as_bytes());
    }
    let s = if merge {
        let keep = directory::Keep::Left;
        r.start(HALF, Kind::Merge { keep }).unwrap()
    } else {
        split_half(&mut r)
    };
    let mut left = lost;
    faults_off_but(
        &r.w,
        Box::new(move |_, _, op, _| {
            if op == "open" && left > 0 {
                left -= 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }),
    );
    let mut rng = Rng::new(seed);
    let mut frames = Vec::new();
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
        frames.push(r.w.frame());
        if row.is_none() || r.go(1, 0) && r.w.quiescent() {
            break;
        }
    }
    let source = u64::from(merge);
    Story::new(frames, (source, 1 - source), keys)
}
fn mid_split(seed: u64) -> (Vec<Frame>, Vec<Vec<u8>>) {
    let story = mid_change(seed, false);
    (story.frames, story.keys)
}
fn stories() -> Vec<Story> {
    let mut all = vec![
        mid_change(61, false),
        mid_change(62, false),
        mid_change(63, true),
        mid_change_with(64, true, 3),
    ];
    for seed in [81, 83] {
        let keys = upper_keys(&Run::new(seed, small()));
        all.push(Story::new(frames_reopened(seed).0, (0, 1), keys));
    }
    all.push(chained(65, false));
    all.push(chained(66, true));
    all
}

/// Two changes of one range, the second the story's: a split, then the
/// merge back, so that its target held the range before; or (`third`) a
/// split, then another of the range it gave, to a third shard. Clients write
/// all along, and every frame of both is a moment to be put back to.
fn chained(seed: u64, third: bool) -> Story {
    let mut r = Run::new(seed, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, format!("old{seed}").as_bytes());
    }
    faults_off_but(&r.w, Box::new(|_, _, _, _| Fate::Deliver));
    let (mut rng, mut frames, mut first) = (Rng::new(seed), Vec::new(), 0);
    for change in 0..2 {
        let source = match (change, third) {
            (0, _) => split_half(&mut r),
            (_, false) => {
                let keep = directory::Keep::Left;
                r.start(HALF, Kind::Merge { keep }).unwrap()
            }
            (_, true) => {
                let at = HALF + HALF / 4;
                r.start(HALF, Kind::Split { at }).unwrap()
            }
        };
        first = frames.len();
        for n in 0..5_000 {
            if rng.chance(0.4) {
                let k = keys[rng.below(keys.len() as u64) as usize].clone();
                put_known(&mut r, &k, format!("c{change}m{n}").as_bytes());
            }
            for a in 0..3 {
                r.w.ctx(&shard(a), true).flush().unwrap();
            }
            r.w.ctx(KEEPER, true).flush().unwrap();
            frames.push(r.w.frame());
            if r.w.change_row(&source).is_none() || r.go(1, 0) && r.w.quiescent() {
                break;
            }
        }
        assert!(r.go(5_000, 0), "change {change}");
    }
    let sides = if third { (1, 2) } else { (1, 0) };
    Story::chained(frames, first, sides, keys)
}

/// Restores nobody held the map for: any number of each side's, new scopes
/// of the source among them, in a split, a merge back or a split that
/// reopened. No event but a restore takes the last copy of a value that no
/// client wrote over ([`Ledger`]), and what does not end by itself ends in
/// a repair, but for what is known:
///
/// - with the target put back, a range can be `lost`, or both copies aside;
///   `stale` too if it served the range before the change, and `blocked` if it
///   keeps rows of it aside from there.
///
/// `WASMKEEP_SHARD_SEEDS` runs more of each kind.
///
/// Not here: a policy, or a restore while a repair runs. A map put back is in
/// the test of the advice, and several actors under one hold in `several`.
#[test]
fn restores_with_no_hold_cost_no_row_and_end() {
    let n = histories(24);
    let all = seeds(24);
    let stories = stories();
    let mut ends = BTreeMap::<String, u64>::new();
    let (mut kept, mut earlier) = (0, 0);
    let (mut wrong, mut unserved) = (0, 0);
    for restores in [
        (0, 0, 0),
        (1, 0, 0),
        (3, 0, 0),
        (0, 3, 0),
        (1, 1, 0),
        (2, 2, 0),
    ] {
        for seed in all.clone() {
            let _named = Seed(seed);
            let story = &stories[(seed % stories.len() as u64) as usize];
            let e = explore(seed, story, restores);
            let context = || format!("restores {restores:?} seed {seed}: {:#?}", e.trace);
            assert!(e.lost.is_empty(), "{:?} {}", e.lost, context());
            kept += u64::from(e.kept);
            earlier += u64::from(e.earlier > 0);
            wrong += u64::from(e.answers.wrong > 0);
            for (what, n) in [("wrong", e.answers.wrong), ("back", e.answers.back)] {
                if n > 0 {
                    *ends
                        .entry(format!("{restores:?} answers {what}"))
                        .or_default() += 1;
                }
            }
            unserved += u64::from(e.answers.unserved > 0);
            // Put back to before the range came to it: a target, or in a
            // chain the source, which got the range in the first change.
            let got_it = restores.1 > 0 || (restores.0 > 0 && story.first > 0);
            let target = got_it
                && (e.repaired.starts_with("operator {\"none\"}")
                    || e.repaired.starts_with("operator {\"blocked\"}")
                    || e.repaired.starts_with("Refused(\"lost")
                    || story.first > 0 && e.repaired.starts_with("Refused(\"stale"));
            let ok = e.repaired.starts_with("ok");
            assert!(ok || target, "{} {}", e.repaired, context());
            if restores == (0, 0, 0) {
                assert!(!e.kept && e.repaired == "ok, 0 repairs", "{}", context());
                let none = Answers::default();
                assert_eq!(e.answers, none, "{}", context());
            }
            let end = e.repaired.split([',', '(']).next().unwrap().to_owned();
            *ends.entry(format!("{restores:?} {end}")).or_default() += 1;
        }
    }
    assert!(kept > 0 || n < 24, "no copy was ever kept");
    // What the ledger lets go of stays rare, or it would hide a loss.
    let few = 2 + n * 6 / 50;
    assert!(earlier <= few, "{earlier} histories excused by an old call");
    eprintln!(
        "restores with no hold ({n} of each): {kept} kept, {earlier} with rows as a moment \
         earlier; at the end {wrong} answer a key wrong, its last value being on a shard, and \
         {unserved} do not answer one; {ends:#?}"
    );
}

/// The guard's count of pages: one whose answer was lost, and that
/// `progress` confirmed, counts. The keys of the page after it left the
/// delta with its answer, so a target put back by that one page has to
/// start again: nothing sends those writes a second time.
#[test]
fn a_page_confirmed_by_progress_counts_for_the_guard() {
    let mut r = Run::new(100, Settings::Default.config());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, b"old");
    }
    let (s, t) = (split_half(&mut r), shard(1));
    let w = &r.w;
    let row = |n: &str| w.change_row(n).unwrap();
    let until = |what: &str, done: &dyn Fn() -> bool| {
        for _ in 0..300 {
            if done() {
                return;
            }
            w.now.set(w.now.get() + 100);
            w.fire(&s);
        }
        panic!("never: {what}");
    };
    // The answer to one page of the walk is lost: `progress` confirms it.
    faults_off_but(
        w,
        Box::new({
            let mut lost = false;
            move |_, _, op, _| {
                if op == "page" && !lost {
                    lost = true;
                    return Fate::LostAfter;
                }
                Fate::Deliver
            }
        }),
    );
    until("the walk's last page but one", &|| {
        w.change_row(&t)
            .is_some_and(|c| c.have == Some(keys.len() as u64 / 3 - 1))
    });
    // More writes than a page holds: the next page of them leaves while
    // the source still copies.
    for k in &keys {
        assert_eq!(put_at(w, &s, k, b"acknowledged"), 200);
    }
    let sent = || {
        let held = w.held_by(&t);
        keys.iter()
            .filter(|k| held[*k].1 == b"acknowledged")
            .count()
    };
    until("the walk's end", &|| row(&s).cursor == change::WALKED);
    w.ctx(&t, true).flush().unwrap();
    let (back, before) = (w.bucket_of(&t), sent());
    until("a page of the writes", &|| sent() > before);
    assert_eq!(row(&s).step, Step::Copying);
    w.put_back(&t, &back);
    until("the split's end", &|| w.change_row(&s).is_none());
    assert_eq!(sent(), keys.len(), "an acknowledged write is on no shard");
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
                    let token = |b: &[u8]| {
                        incarnation::Reset::decode(b)
                            .is_ok_and(|r| r.token.is_some_and(|t| !t.is_empty()))
                    };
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
                let advice = crate::shard::advice::advice(&names, &w.report(Some(SHARDS - 1)));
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
    let mut ways = 0;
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
                let end = repair_and_lift(&w);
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
            ways += 1;
            here += 1;
            assert_eq!((full.0, part.0), (src, 1 - src), "{context}");
            let report = w.report(Some(SHARDS - 1));
            let advice = crate::shard::advice::advice(&names, &report).join("\n");
            let says = |advice: &str, at: (u64, u64), how: &str| {
                let call = format!("clear_aside(5, {}, {}, AsideHow::{how}", at.0, at.1);
                assert!(advice.contains(&call), "{context}: {advice}");
            };
            says(&advice, full, "Reopen");
            // Not a call that would be refused now.
            assert!(!advice.contains("Drop {"), "{context}: {advice}");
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
            // Alone, it is the only copy there is.
            let mut alone = report.clone();
            let ranges = &mut alone.shards[part.0 as usize].as_mut().unwrap().ranges;
            ranges.retain(|r| r.lo != part.1);
            let r = crate::shard::aside_decision(&names, &alone, full.0, full.1, reopen);
            assert!(r.is_ok(), "{context}: {r:?}");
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
            let report = w.report(Some(SHARDS - 1));
            let advice = crate::shard::advice::advice(&names, &report).join("\n");
            says(&advice, part, "Drop {");
            clear_aside(&w, part, AsideHow::Drop { rows: 0 }).unwrap();
            let r = super::repairs::repair_once(&w).unwrap();
            assert!(r.clean(), "{context}: {:?}", r.lines);
            w.set_hold(None);
            let end = repair_and_lift(&w);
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
            let end = repair_and_lift(&w);
            assert_eq!(end, "ok, 0 repairs", "{context}");
            serves_again(&w, &rows, full.1, &context);
        }
    }
    assert!(ways > 0);
    eprintln!("{ways} pairs ended with the operator");
}

/// A backup restored whole: each actor at its own moment, and a new scope
/// for all, so that every copy in progress is kept. A run reads many actors
/// at once, in the order of their names, which are the app's: the four of a
/// change are taken here in any order, at any distance. Held and repaired,
/// as the backup guide says, it ends exactly as it did before 0.18. With no
/// hold a change that was running can need the operator more often than
/// before: the rows are all there, on two shards.
#[test]
fn a_backup_restored_whole_ends_as_before_under_the_hold() {
    let mut ends = BTreeMap::<String, u64>::new();
    let stories = stories();
    for seed in 0..histories(36) {
        let story = &stories[(seed % stories.len() as u64) as usize];
        let f = &story.frames;
        let (source, target) = (shard(story.source), shard(1 - story.source));
        let mut rng = Rng::new(seed ^ 0x6261_636b);
        for _ in 0..4 {
            rng.next();
        }
        let mut at = || rng.below(f.len() as u64) as usize;
        let (a, b, k, d) = (at(), at(), at(), at());
        let settings = Settings::of(seed);
        for held in [true, false] {
            let run = |said: bool| {
                let back: [(&str, &Frame); 4] = [
                    (&source, &f[a]),
                    (&target, &f[b]),
                    (KEEPER, &f[k]),
                    ("directory", &f[d]),
                ];
                let last = &f[a.max(b).max(k).max(d)];
                let w = restored_with(settings.config(), seed, last, &back);
                for a in w.actors.values() {
                    let mut a = a.borrow_mut();
                    (a.scope, a.restores) = (1, 0);
                }
                w.no_header.set(!said);
                let mut first = String::new();
                if held {
                    let r = super::repairs::repair_once(&w);
                    first = format!("{:?}", r.map(|r| r.lines));
                    w.set_hold(None);
                }
                for _ in 0..40 {
                    later(&w);
                    w.fire(&source);
                }
                let end = repair_and_lift(&w);
                (first, end)
            };
            let (now, before) = (run(true), run(false));
            let context = format!("seed {seed} a={a} b={b} k={k} d={d} held {held}");
            assert!(!now.1.starts_with("LOST"), "{context}: {now:?}");
            let word = |s: &str| s.split([',', '(']).next().unwrap().to_owned();
            if held {
                assert_eq!(word(&now.1), word(&before.1), "{context}");
            }
            for (which, end) in [("now", now), ("before 0.18", before)] {
                let at = format!("held {held}, {which}: {}", word(&end.1));
                *ends.entry(at).or_default() += 1;
            }
        }
    }
    eprintln!("a backup restored whole: {ends:#?}");
}

#[path = "model_several.rs"]
mod several;
