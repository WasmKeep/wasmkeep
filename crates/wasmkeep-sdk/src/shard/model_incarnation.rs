//! Restores of a source in the middle of a change, held or not (ADR 0049,
//! amendment of 2026-12-22, "a copy belongs to one incarnation of its
//! source"): no call of another past of the source costs a row, and every
//! change ends, by itself or by a repair and the calls its report names.
use super::repairs::{
    Frame, frames_reopened, frames_with, put_known, repair_and_lift, repair_checked, restored_with,
    upper_keys,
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
    num("SEEDS", sized(n as usize)) as u64
}
/// The seeds of that many histories, from `WASMKEEP_SHARD_FROM` on: a long
/// run in several processes, or one that no run before it has made.
fn seeds(n: u64) -> std::ops::Range<u64> {
    seeds_from(0, n)
}
fn seeds_from(from: u64, n: u64) -> std::ops::Range<u64> {
    let from = num("FROM", from as usize) as u64;
    let n = histories(n * num("TIMES", 1) as u64);
    eprintln!("WASMKEEP_SHARD_FROM={from} WASMKEEP_SHARD_SEEDS={n}");
    from..from + n
}
/// Histories of the longer runs that failed once, each now always run.
///
/// - 7600030: a repair cut off, every shard put back to before the range moved.
/// - 7600377: a repair cut off once it had ended a copy at its target, and before it
///   told the source, which went on sending to a target that takes nothing.
/// - 7900014: the keeper put back below a change that a repair had taken on, whose
///   target kept rows aside: `advice` named a repair for ever, and none ended it.
///   8600230: the same, and the keeper granted an older change that nobody was in.
/// - 7600012, 7800023, 8600127, 7800139, 7800318: right, and more than these walks
///   had met. The first shard put back to before it served; a call lost in such a
///   shard's first alarm; a policy's change towards the third shard, put back; and a
///   policy that filled the time in which the operator waited.
/// - 8100034, 8100586: a part put back after the last `check` of a repair and before
///   its last step, the counters: it ended with that `check`, clean and with no list.
/// - 8300065: a repair cancelled a change whose commit was on its way to the directory,
///   which made it once the source served again.
/// - 8500310: a restored target has not learnt the map's word when repair ends;
///   once it does, its old rows block the source with no line in the report.
/// - 9100236: right. A source put back after its commit, while the copy of its target
///   was being emptied to be made again: no copy of the range is known to be whole.
/// - 9300187: a restored shard lost its first question to the keeper and set its alarm again.
/// - 9400220: right. A target put back into its first copy, which an earlier change
///   had ended long ago: old rows block the merge, and its own range is nobody's.
const FAILED: [u64; 16] = [
    7_600_030, 7_600_377, 7_900_014, 7_600_012, 7_800_023, 7_800_139, 8_600_230, 8_600_127,
    7_800_318, 8_100_034, 8_100_586, 8_300_065, 8_500_310, 9_100_236, 9_300_187, 9_400_220,
];
/// Those, but in a run that names its own seeds.
fn failed() -> impl Iterator<Item = u64> {
    // With a gate a seed makes another history: these name none there.
    FAILED
        .into_iter()
        .filter(|_| !set("FROM") && !gated::enabled())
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

/// A page of writes that the restore takes back arrives just after it: its source
/// is in no change any more, and deletes nothing. The row is aside with the copy.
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
    c.r.w.f.borrow_mut().script = None;
    let (from, to, op, body, by) = c.r.w.late.borrow_mut().pop().unwrap();
    // The target has not heard of the restore when it lands.
    let copy = c.before.clone();
    c.r.w.actors[&c.source].borrow_mut().alarm = None;
    c.r.w.deliver_as(&by, &from, &to, &op, &body).unwrap();
    c.r.w.put_back(&c.source, &copy);
    assert_eq!(c.at_target(b"newer").len(), 1, "the newer row is there");
    for _ in 0..60 {
        later(&c.r.w);
        c.r.w.fire(&c.source);
        c.r.w.fire(&c.target);
    }
    assert!(c.r.w.change_row(&c.source).is_none() && c.r.w.change_row(&c.target).is_none());
    assert_eq!(c.at_target(b"newer").len(), 1, "and stays");
    assert_eq!(state_of(&c.r.w, &c.target, HALF), Some(State::Aside));
    assert!(serves_point(&c.r.w, &c.source, HALF));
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
#[test]
fn a_source_put_back_to_before_half_a_drop_opens_no_copy_with_rows_missing() {
    half_a_drop(true, false);
}
/// The same, the target's class having been the TypeScript one until then, which
/// marks such a copy in another column.
#[test]
fn half_a_drop_of_the_typescript_class_is_still_one() {
    half_a_drop(true, true);
}
fn half_a_drop(said: bool, typescript: bool) {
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
    if typescript {
        let as_it_leaves_it = "UPDATE wasmkeep_shard_change SET request = x'', cancel = 1, sealed = 0 WHERE role = 'target'";
        let mut ctx = r.w.ctx(&target, true);
        assert_eq!(ctx.exec(as_it_leaves_it, &[]), Ok(1));
        ctx.flush().unwrap();
        drop(ctx);
        let row = r.w.change_row(&target).unwrap();
        assert!(row.copy.emptying && !row.cancel);
    }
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

/// A `drop` of a source put back twice since lands on the copy that the last one
/// filled, just before its `open`. It is refused as of an older incarnation, and
/// every row stays. Obeyed, it would cost a copy but no row: a source does not
/// take "ended" for opened. What that refusal alone holds is
/// `a_reset_on_its_way_across_a_restore_deletes_nothing_under_the_hold`. The
/// source here is one that does not leave when it is put back.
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
    w.left_as_now(&s, &f[copying].buckets[&s].clone(), true);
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
    // Put back past its seal, beside a target put back to before the first
    // page: the copy is sent again and sealed, all by this life of it.
    let before = |f: &&Frame| {
        let w = restored_with(small(), 61, f, &[]);
        w.change_row(&t).is_none()
    };
    let before = f.iter().find(before).unwrap();
    w.left_as_now(&s, &f[committed].buckets[&s].clone(), true);
    w.left_as(&t, &before.buckets[&t].clone());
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

fn change_op(w: &World, name: &str) -> Vec<u8> {
    let mut b = Writer::default();
    b.u64(w.change_row(name).unwrap().op.unwrap());
    b.finish()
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
        w.left_as(&s, &copy);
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

/// Two copies of one change that end with a page of the same number are not the
/// same copy (#932). A target put back to the first while its source sends the
/// second is in no copy any more: it takes no page. The first is aside and in the
/// way, `check` says `blocked`, and once it is cleared the copy starts again from
/// its first page. A source of an SDK before 0.19, which names no page before, too.
#[test]
fn a_page_is_never_put_on_another_copy_of_the_same_length() {
    for n in 0..8 {
        let [died, older, last] = [1, 2, 4].map(|bit| n & bit != 0);
        let context = format!("died {died}, source older {older}, last {last}");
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
        if died {
            w.kill(&s);
        }
        writes.iter().for_each(|k| put(k, b"last"));
        limit.set(walk + 2);
        until(w, &s, "a page of the last writes", &|| {
            copy().1 >= walk + 2 || copy().0 > 1
        });
        w.put_back(&t, &first);
        limit.set(u64::MAX);
        let mut cleared = 0;
        for _ in 0..3_000 {
            if w.change_row(&s).is_none() {
                break;
            }
            for n in [&s, &t] {
                w.now.set(w.now.get() + 1_000);
                w.fire(n);
            }
            let aside = state_of(w, &t, HALF) == Some(State::Aside);
            if aside {
                // Nothing of the second copy was put on it.
                let has = |v: &[u8]| w.held_by(&t).values().any(|x| x.1 == v);
                assert!(!has(b"last"), "{context}: a page of another copy");
                w.set_hold(Some("m"));
                let how = AsideHow::Drop {
                    rows: 0,
                    of: String::new(),
                };
                clear_aside(w, (1, HALF), how).unwrap();
                w.set_hold(None);
                cleared += 1;
            }
        }
        assert_eq!(cleared, 1, "{context}");
        assert!(w.change_row(&s).is_none(), "{context}: it never ends");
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
///
/// The copy's token does not protect it here: it was put back with the copy, and
/// the late `reset` names it. What does is that a target that was put back is in
/// no change any more (ADR 0058, section 3).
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
    // The copy starts again, for a target put back under a version that told it
    // nothing; every call of the new round is kept.
    let sent = std::rc::Rc::new(RefCell::new(Vec::new()));
    let calls = sent.clone();
    w.left_as(&t, &states[1]);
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
        assert_eq!(before.is_empty(), n == 0, "state {n}");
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
        let gone = frames.last().map(|f| &f.deletes);
        for (k, versions) in by_key {
            let mut under = BTreeSet::new();
            let gone = gone.and_then(|d| d.get(&k)).copied();
            for (version, value) in versions {
                let fact = (k.clone(), value);
                if gone.is_some_and(|v| version <= v) {
                    l.deleted.insert(fact.clone());
                }
                l.over.insert(fact.clone(), under.clone());
                under.insert(fact);
            }
        }
        l
    }
    fn facts(w: &World) -> BTreeSet<Fact> {
        let of = |n| w.held_by(&shard(n)).into_iter().map(|(k, v)| (k, v.1));
        (0..SHARDS).flat_map(of).collect()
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
    /// What is answered at the end, the repairs done.
    answers: Answers,
    /// What held repairs made of it, once lifted.
    repaired: String,
    /// Where the advice led, if they left something to the operator.
    advised: Option<String>,
    /// How many repairs had an actor put back between two of their steps.
    between: u64,
    /// A repair stopped before its end. What it leaves stands still until the
    /// next one.
    half: bool,
    /// A source was put back to before it ever served.
    unborn: bool,
    /// A source was put back after its commit, beside a copy that was not whole,
    /// and that range alone is served by nobody.
    torn: bool,
    target_stopped: bool,
    /// The third shard was put back on a map with a policy.
    third: bool,
    trace: Vec<String>,
    /// The shard the map names serves the range, before any operator.
    served: bool,
}
/// The change row in a copy of a shard's database, but for what tells two
/// events of one step apart: the side, the step, and whether it is sealed.
fn change_in(copy: &Snapshot) -> Option<&Vec<Sv>> {
    let mut tables = copy.iter().filter_map(|(_, data)| data.as_ref());
    let table = tables.find(|(name, _)| name == "wasmkeep_shard_change");
    table.and_then(|(_, rows)| rows.first())
}
fn op_in(copy: &Snapshot) -> Option<u64> {
    match change_in(copy)?[2] {
        Sv::Integer(op) => u64::try_from(op).ok(),
        _ => None,
    }
}
fn step_in(copy: &Snapshot) -> String {
    if let Some(r) = change_in(copy) {
        // The side, the op, the step; whether it is sealed; whether the copy
        // has begun.
        let sealed = r[16] == r[12];
        let begun = !matches!(r[13], Sv::Null | Sv::Integer(0));
        return format!("{:?} {:?} {:?} {sealed} {begun}", r[1], r[2], r[11]);
    }
    // None, or the keeper's: by the state its ranges are in.
    let ranges = bucket_ranges(copy).into_iter();
    let ranges: Vec<_> = ranges.map(|r| (r.lo, r.hi, r.state.as_str())).collect();
    format!("{ranges:?}")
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
    // Half of them are aimed: a moment, to begin at or to be put back to, is
    // drawn by the step an actor was at, so that a step of one event is
    // drawn as often as one of many; time goes by in small steps, so that a
    // life after a restore is not over before it has sent anything; and
    // clients write just after a restore.
    let aimed = rng.chance(0.5);
    // Two lives of one change, the family that chance hardly ever meets: the
    // source is put back into the change, and its target to before it or
    // into it; that life runs for a few events, with writes that it alone
    // knows; then the source is put back again, to any step of the same
    // change, past its seal most often. How long that life runs.
    let lives = (aimed && restores.0 >= 2 && rng.chance(0.6)).then(|| 1 + rng.below(12));
    // Of the others, half from inside the copy, where most rules are.
    let sealed = |i: &usize| {
        let row = change_in(&frames[*i].buckets[&source]);
        row.is_some_and(|r| r[1] == Sv::Text("source".into()) && r[16] == r[12])
    };
    let late: Vec<usize> = (story.first..frames.len()).filter(sealed).collect();
    let lives = lives.filter(|_| !late.is_empty());
    let inside: Vec<usize> = if lives.is_some() {
        late
    } else if aimed {
        let mut steps = BTreeMap::<_, Vec<usize>>::new();
        for (i, frame) in frames.iter().enumerate().skip(story.first) {
            let at = |n: &String| step_in(&frame.buckets[n]);
            steps.entry((at(&source), at(&target))).or_default().push(i);
        }
        let mut all: Vec<_> = steps.into_values().collect();
        all.swap_remove(rng.below(all.len() as u64) as usize)
    } else if rng.chance(0.5) {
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
    let mut fresh = 0u64;
    let mut left = |n: u64| if n == 0 { 0 } else { 1 + rng.below(n) };
    let (mut s_left, mut t_left) = (left(restores.0), left(restores.1));
    if lives.is_some() {
        s_left = 2;
    }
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
                format!("{} r{} s{}", r.step.as_str(), r.round, r.sealed)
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
    // Aimed, half the time at another moment of the very change that the
    // other side is in: two lives of one change meet only there.
    let drawn = |rng: &mut Rng, past: &[Snapshot], other: Option<ChangeRow>| {
        if !aimed || rng.chance(0.2) {
            return point(rng, past.len());
        }
        let op = other.and_then(|c| c.op).filter(|_| rng.chance(0.6));
        let of_it = |copy: &Snapshot| op.is_none() || op_in(copy) == op;
        let mut steps = BTreeMap::<String, Vec<usize>>::new();
        for (i, copy) in past.iter().enumerate().filter(|(_, c)| of_it(c)) {
            steps.entry(step_in(copy)).or_default().push(i);
        }
        let all: Vec<_> = steps.into_values().collect();
        if all.is_empty() {
            return point(rng, past.len());
        }
        let of = &all[rng.below(all.len() as u64) as usize];
        of[rng.below(of.len() as u64) as usize]
    };
    let mut writes = 0;
    // In the longer runs, each in turn.
    let usual = if num("TIMES", 1) > 1 || FAILED.contains(&seed) {
        seed as usize % 4
    } else {
        0
    };
    // 1: an operator who does the wrong things. 2: and a policy. 3: a policy.
    let chaos: u64 = num("CHAOS", usual) as u64;
    if chaos >= 2 {
        let policy = crate::shard::auto::Policy {
            interval_ms: 40,
            split_above: 60 + rng.below(400),
            merge_below: 40 + rng.below(300),
            merge_after: 1,
            gap_ms: 40,
            max_shards: 3,
            min_shards: 1,
            reopen_limit: 3,
            max_numbers: 3,
        };
        let policy = crate::shard::auto::Policy {
            merge_below: policy.merge_below.min(policy.split_above / 2),
            ..policy
        };
        let _ = crate::shard::auto::set_policy(&mut w.ctx(KEEPER, true), policy);
        w.actors[KEEPER].borrow_mut().alarm = Some(w.now.get());
    }
    // What the source held just before each of its restores: a call from
    // before the first can land after the second.
    let mut held_then = Vec::<Held>::new();
    let (mut between, mut half) = (0, false);
    let (mut unborn, mut third_back) = (false, false);
    let mut third_unborn = false;
    let mut torn = None;
    // The target's last restore put it into the copy of an earlier change.
    let mut first_copy = false;
    let steps = if cut {
        rng.below(40)
    } else {
        20 + rng.below(40)
    };
    let mut landing = Rng::new(seed ^ 0x1a7e);
    let mut i = 0;
    COMMITS.with_borrow_mut(|c| *c = Some(Vec::new()));
    loop {
        if cut && i == steps {
            break;
        }
        // After the last step: what is late lands, and every alarm runs.
        let ending = i >= steps;
        if i == steps {
            w.faults(false);
            if chaos > 0 {
                w.set_hold(None);
            }
            if chaos >= 2 {
                // It starts nothing more: what is under way is to end.
                let quiet = crate::shard::auto::Policy {
                    interval_ms: 1_000_000,
                    split_above: 1_000_000,
                    merge_below: 0,
                    merge_after: 1,
                    gap_ms: 40,
                    max_shards: 3,
                    min_shards: 1,
                    reopen_limit: 3,
                    max_numbers: 3,
                };
                let _ = crate::shard::auto::set_policy(&mut w.ctx(KEEPER, true), quiet);
            }
            w.f.borrow_mut().script = None;
            for c in w.dir_late.borrow_mut().split_off(0) {
                w.late_dir(&c);
            }
        }
        // A change of the map that the keeper gave up waiting for lands at any moment.
        if !w.dir_late.borrow().is_empty() && landing.chance(0.1) {
            let c = w.dir_late.borrow_mut().remove(0);
            w.late_dir(&c);
        }
        i += 1;
        let before = Ledger::facts(&w);
        let each = [0, 1, 2].map(|n| w.held_by(&shard(n)));
        let deaths = w.f.borrow().kills;
        let buckets = hard.then(|| [0, 1, 2].map(|n| w.bucket_of(&shard(n))));
        // A source is put back more often while a `reset` that carries a
        // token is on its way, or the commit of its change is.
        let token = |l: &LateCall| {
            l.2 == "reset"
                && incarnation::Reset::decode(&l.3)
                    .is_ok_and(|r| r.token.is_some_and(|t| !t.is_empty()))
        };
        let on_its_way = w.late.borrow().iter().any(token) || !w.dir_late.borrow().is_empty();
        let racing = lives.is_none() && s_left > 0 && on_its_way && rng.chance(0.4);
        let action = match (ending, racing) {
            (true, _) if !w.late.borrow().is_empty() => 5,
            // One that never gives up waits for an operator's cancel.
            (true, _) if i == steps + 150 && matches!(settings, Settings::Patient) => 13,
            (true, _) => 9,
            (_, true) => 0,
            (false, _) if lives.is_some_and(|n| i == 1 || i == n + 2) => 0,
            (false, _) if lives.is_some_and(|n| i < n + 2) => [2, 14, 14][rng.below(3) as usize],
            // The life after a restore: it runs, and clients write.
            _ if fresh > 0 => [2, 9, 9][rng.below(3) as usize],
            _ if chaos > 0 && rng.chance(0.3) => 20 + rng.below(6),
            _ => rng.below(14),
        };
        fresh = fresh.saturating_sub(1);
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
                let mut to = drawn(&mut rng, &past[&source], w.change_row(&target));
                let first = lives.is_some_and(|_| i == 1);
                if lives.is_some_and(|n| i == 1 || i == n + 2) {
                    let op = op_in(frames[base].buckets.get(&source).unwrap());
                    let mut steps = BTreeMap::<String, Vec<usize>>::new();
                    for (i, copy) in past[&source].iter().enumerate() {
                        let row = change_in(copy).filter(|_| op_in(copy) == op || first);
                        let Some(r) = row.filter(|r| r[1] == Sv::Text("source".into())) else {
                            continue;
                        };
                        // The first time to before its seal.
                        let asks = r[2] == Sv::Null;
                        if first && (r[16] == r[12] || (op_in(copy) != op && !asks)) {
                            continue;
                        }
                        steps.entry(step_in(copy)).or_default().push(i);
                    }
                    let all: Vec<_> = steps.into_values().collect();
                    if !all.is_empty() {
                        let of = &all[rng.below(all.len() as u64) as usize];
                        to = of[rng.below(of.len() as u64) as usize];
                    }
                }
                held_then.push(w.held_by(&source));
                // The map gives the range to a target that cannot open it, and the
                // source, in no change from here on, sends nothing more.
                let copy = w.change_row(&target).filter(|c| {
                    c.step == Step::Incoming
                        && c.sealed != c.round
                        && w.map().lookup(c.lo).unwrap().target == target
                });
                torn = torn.or(copy.map(|c| Line::Unserved { lo: c.lo, hi: c.hi }));
                w.put_back(&source, &past[&source][to].clone());
                unborn = story.source == 0 && before_first_service(&past[&source][to]);
                let scope = rng.chance(0.3);
                w.actors[&source].borrow_mut().scope += u64::from(scope);
                let mut what = format!("source put back to {to}, new scope {scope}");
                // Its target with it, to before the copy: the change begins
                // again, and this life of the source sends one of its own.
                if aimed
                    && t_left > 0
                    && rng.chance(if first { 0.8 } else { 0.4 })
                    && (first || lives.is_none())
                {
                    t_left -= 1;
                    let all = &past[&target];
                    let none = |c: &&Snapshot| op_in(c).is_none();
                    let to = all.iter().rposition(|c| none(&c)).unwrap_or(0);
                    w.put_back(&target, &all[to].clone());
                    first_copy = false;
                    what += &format!(", target to {to}");
                }
                what
            }
            1 if t_left > 0 => {
                t_left -= 1;
                restored = true;
                let to = drawn(&mut rng, &past[&target], w.change_row(&source));
                let copy = past[&target][to].clone();
                let now = w.change_row(&source).and_then(|c| c.op);
                first_copy = in_first_copy(&copy) && now.is_some() && op_in(&copy) != now;
                w.put_back(&target, &copy);
                format!("target put back to {to}")
            }
            7 if o_left > 0 && past[&third].len() > 1 => {
                o_left -= 1;
                restored = true;
                let to = drawn(&mut rng, &past[&third], None);
                w.put_back(&third, &past[&third][to].clone());
                third_unborn = third == shard(0) && before_first_service(&past[&third][to]);
                third_back |= chaos >= 2;
                format!("the third shard put back to {to}")
            }
            8 if m_left > 0 => {
                m_left -= 1;
                restored = true;
                if rng.chance(0.5) {
                    let to = point(&mut rng, dirs.len());
                    w.dir_back(&dirs[to]);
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
                    let sends = lives.is_some_and(|n| i < n + 2);
                    let to = if rng.chance(0.5) && !sends {
                        &named
                    } else {
                        &source
                    };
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
            // The policy's turn, with the next alarms of all.
            20 if chaos >= 2 => {
                w.now.set(w.now.get() + 50);
                w.fire(KEEPER);
                let mut n = 0;
                while let Some((at, who)) = w.next_alarm().filter(|_| n < 6) {
                    w.now.set(w.now.get().max(at) + 1);
                    w.fire(&who);
                    n += 1;
                }
                "the policy, and what is due".into()
            }
            // The hold, on or off, whatever is under way.
            20 | 21 if chaos < 3 => {
                let on = rng.chance(0.5);
                w.set_hold(on.then_some("m"));
                format!("the operator's hold: {on}")
            }
            // A repair; and after some of its steps another one, a hold lifted, a
            // shard put back, or it is cut off there.
            22..=25 if chaos < 3 => {
                if rng.chance(0.8) {
                    w.set_hold(Some("m"));
                }
                let mut inner = Rng::new(rng.next());
                let back: Vec<_> = [&source, &target, &third, &KEEPER.to_owned()]
                    .into_iter()
                    .map(|n| {
                        let all = &past[n];
                        (n.clone(), all[rng.below(all.len() as u64) as usize].clone())
                    })
                    .collect();
                let did = std::rc::Rc::new(RefCell::new(Vec::<String>::new()));
                let say = did.clone();
                let mut left = 5;
                let wild = action != 22;
                if wild {
                    MEANWHILE.with_borrow_mut(|m| {
                        *m = Some(Box::new(move |w: &World| {
                            if left == 0 || !inner.chance(0.8) {
                                return;
                            }
                            left -= 1;
                            let what = match inner.below(5) {
                                0 => {
                                    let r = super::repairs::repair_once(w);
                                    format!(
                                        "another repair: {}",
                                        r.map_or_else(
                                            |e| e.to_string(),
                                            |r| format!("clean {}", r.clean())
                                        )
                                    )
                                }
                                1 => {
                                    w.set_hold(None);
                                    "the hold lifted".into()
                                }
                                2 | 3 => {
                                    let (n, copy) = &back[inner.below(4) as usize];
                                    w.put_back(n, copy);
                                    w.wakes(n);
                                    format!("{n} put back")
                                }
                                _ => {
                                    if let Some((at, n)) = w.next_alarm() {
                                        w.now.set(w.now.get().max(at) + 1);
                                        w.fire(&n);
                                    }
                                    "an alarm".into()
                                }
                            };
                            say.borrow_mut().push(what);
                        }));
                    });
                }
                if rng.chance(0.3) {
                    CUT.with(|c| c.set(1 + rng.below(3) as usize));
                }
                let r = super::repairs::repair_once(&w);
                CUT.with(|c| c.set(0));
                MEANWHILE.with_borrow_mut(|m| *m = None);
                restored = did.borrow().iter().any(|d| d.ends_with("put back"));
                between += u64::from(restored);
                half |= r.is_err();
                let r = r.map_or_else(
                    |e| e.to_string().chars().take(60).collect(),
                    |r| format!("clean {}", r.clean()),
                );
                format!("repair: {r}; meanwhile {:?}", did.borrow())
            }
            26.. => "nothing".into(),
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
                let wait = if aimed && !ending && rng.chance(0.9) {
                    [50, 700, 6_000][rng.below(3) as usize]
                } else {
                    [50, 700, 6_000, 100_000, 4_000_000][rng.below(5) as usize]
                };
                w.now.set(w.now.get() + wait);
                let who = match if action == 14 { 5 } else { rng.below(9) } {
                    0 | 8 => &target,
                    1 => KEEPER,
                    2 => &third,
                    _ => &source,
                };
                w.fire(who);
                format!("{who} runs {wait} ms later")
            }
        };
        if restored {
            for n in [&source, &target, &third, &KEEPER.to_owned()] {
                w.wakes(n);
            }
        }
        trace.push(format!("{what} {}", show(&w)));
        w.never_two("an event");
        if restored && aimed && rng.chance(0.7) {
            fresh = 2 + rng.below(8);
        }
        if restored {
            // A restore takes what its own shard held, and nothing else.
            for fact in ledger.gone(&before, &w) {
                let now = [0, 1, 2].map(|n| w.held_by(&shard(n)));
                let had = |h: &Held| h.get(&fact.0).is_some_and(|v| v.1 == fact.1);
                let back = (0..3).any(|n| had(&each[n]) && each[n] != now[n]);
                assert!(back, "{fact:?}: {what}");
            }
        }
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
        // Each durable commit of the event is a moment, not only its end.
        for (n, then) in COMMITS.with_borrow_mut(|c| c.replace(Vec::new()).unwrap_or_default()) {
            let all = past.get_mut(&n).filter(|_| !ending);
            if let Some(all) = all.filter(|all| all.last() != Some(&then)) {
                all.push(then);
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
    COMMITS.with_borrow_mut(|c| *c = None);
    // At the end, no operator yet: does the shard that the map names serve?
    let served = {
        let map = w.map();
        let serves = |p: u64| serves_point(&w, &map.lookup(p).unwrap().target, p);
        [HALF, HALF + HALF / 4, u64::MAX].into_iter().all(serves)
    };
    let mut repaired = String::from("lost");
    let mut advised = None;
    let mut target_stopped = false;
    let mut torn_left = false;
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
            maps: &dirs,
            times: &[],
            forgot: rng.chance(0.3),
            exports: BTreeMap::new(),
        };
        operator.hold(rng.chance(0.5));
        repaired = operator.follow(&mut trace);
        if repaired.starts_with("clean") {
            operator.write_again(&ledger);
        }
    } else if ledger.lost.is_empty() {
        let before = Ledger::facts(&w);
        repaired = repair_checked(&w, false, |report| {
            let put_back =
                w.actors[&target].borrow().restores > frames[base].incarnations[&target].1;
            target_stopped =
                stopped_at_target(report, story.source, story.target, third_unborn && put_back)
                    || first_copy && stopped_in_first_copy(report, story.source, story.target);
            torn_left = report.lines.iter().filter(|l| l.blocks()).eq(&torn);
        });
        trace.push(format!("{repaired} {}", show(&w)));
        for (key, value) in ledger.gone(&before, &w) {
            let text = String::from_utf8_lossy;
            ledger
                .lost
                .push(format!("{} = {}: the repair", text(&key), text(&value)));
        }
        // What is left to the operator has a way out, which the advice names.
        if !repaired.starts_with("ok") && ledger.lost.is_empty() {
            let mut operator = Operator {
                w: &w,
                held: true,
                past: &past,
                maps: &dirs,
                times: &[],
                forgot: false,
                exports: BTreeMap::new(),
            };
            let end = operator.follow(&mut trace);
            if end.starts_with("clean") {
                operator.write_again(&ledger);
            }
            advised = Some(end);
        }
    }
    // An actor that died took with it writes it had not made durable.
    let answers = if w.f.borrow().kills == 0 {
        ledger.answers(&w, keys)
    } else {
        Answers::default()
    };
    End {
        served,
        answers,
        lost: ledger.lost,
        earlier: ledger.earlier,
        repaired,
        advised,
        between,
        half,
        unborn,
        torn: torn_left,
        target_stopped,
        third: third_back,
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
    /// Every map the directory held.
    maps: &'a [Option<directory::State>],
    /// The directory's history, with its times; none: it has been collected.
    times: &'a [super::repairs::Frame],
    /// The history of the shard to put back is gone, where the advice has
    /// another way.
    forgot: bool,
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
    /// The directory at the last moment at which it gave the point to that
    /// shard.
    fn map_back(&self, server: &str, point: u64) -> bool {
        let gave = |m: &&Option<directory::State>| {
            let map = m.as_ref().map(|s| &s.map);
            map.is_some_and(|m| m.lookup(point).is_some_and(|e| e.target == server))
        };
        let found = self.maps.iter().rev().find(gave);
        found.is_some_and(|m| {
            self.w.dir_back(m);
            true
        })
    }
    /// Types the command that puts the directory forward, as it is given: its
    /// history's last moment up to that time. `false`: there is none left.
    fn directory_forward(&self, command: &str) -> bool {
        let (name, rest) = command.split_once(' ').unwrap();
        assert_eq!(name, Names::new("kv", "m").directory());
        let at = rest.split("--at ").nth(1).unwrap();
        let at = at.split(". ").next().unwrap();
        let then = |f: &&super::repairs::Frame| *crate::shard::advice::rfc3339(f.now) <= *at;
        let found = self.times.iter().rfind(then);
        found.is_some_and(|f| {
            assert!(self.held, "a restore of a map that runs");
            self.w.dir_back(&f.dir);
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
    /// More than a minute, which is the longest that a shard waits: what a policy
    /// does every few milliseconds is not all that happens meanwhile.
    fn a_while(&self) {
        let until = self.w.now.get() + 70_000;
        while self.w.next_alarm().is_some_and(|(at, _)| at <= until) {
            self.alarms(1);
        }
        self.w.now.set(self.w.now.get().max(until));
    }
    fn follow(&mut self, trace: &mut Vec<String>) -> String {
        let mut before = String::new();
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
                // A repair has raised the shard numbers past the model's:
                // what is split now goes to an actor that it does not have.
                let beyond = report.shards.iter().flatten().any(|v| {
                    let to = v.change.as_ref().and_then(|c| names.shard_number(&c.peer));
                    to.is_some_and(|n| n >= SHARDS)
                });
                if beyond {
                    return "operator: a shard that the model does not have".into();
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
            if let Some((_, command)) = next.split_once("wasmkeep actor restore directory/")
                && self.directory_forward(&format!("directory/{command}"))
            {
                continue;
            }
            if let Some((_, rest)) =
                next.split_once("forward to a point where it gave the range to ")
            {
                let server = rest.split([' ', ',']).next().unwrap();
                let at = report.lines.iter().find_map(|l| match l {
                    Line::Lost { lo, .. } | Line::Stale { lo, .. } => Some(*lo),
                    _ => None,
                });
                if !self.map_back(server, at.expect("a range")) {
                    return format!("operator: {}", lines.join("; "));
                }
                continue;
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
                    // The one that the instruction names: a shard that waits for
                    // the map's word leaves others that nobody serves.
                    Line::Lost { lo, hi, .. }
                    | Line::Stale { lo, hi, .. }
                    | Line::Unserved { lo, hi } => text
                        .contains(&crate::shard::restore::span(*lo, *hi))
                        .then_some(*lo),
                    _ => None,
                });
                let at = at.expect("a range");
                let other = next.split_once("gave the range to ");
                let gone = self.forgot && other.is_some();
                done = !gone && restored.insert((name.clone(), at)) && self.put_back(name, at);
                if let (false, Some((_, rest))) = (done, other) {
                    let server = rest.split([' ', ',']).next().unwrap();
                    if !self.map_back(server, at) {
                        return format!("operator: {}", lines.join("; "));
                    }
                }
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
                    let of = call.split('"').nth(1).unwrap_or("").to_owned();
                    AsideHow::Drop { rows, of }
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
                if *text == before {
                    self.a_while();
                } else {
                    self.alarms(12);
                }
                before.clone_from(text);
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
        for seed in seeds(60).chain(failed()) {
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
    assert!(ends.keys().all(|k| k == "clean" || k == "operator"));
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
    // Each durable commit is a moment: one alarm goes from the seal through
    // the commit to the cleaning, and between two alarms those steps are not
    // to be seen, nor to be put back to.
    let filmed = |make: &dyn Fn() -> Story| {
        FILM.with_borrow_mut(|f| *f = Some(Vec::new()));
        let story = make();
        let mut frames = FILM.with_borrow_mut(Option::take).unwrap();
        // Those of the story alone: the map is there, and the writes before.
        let old = |f: &Frame| f.now < story.frames[0].now;
        frames.retain(|f| f.dir.is_some() && !old(f));
        let begun = story.frames[story.first].now;
        frames.push(story.frames.last().unwrap().clone());
        let mut seen = std::collections::HashSet::new();
        frames.retain(|f| seen.insert(format!("{:?}{:?}", f.buckets, f.dir)));
        let first = frames.iter().position(|f| f.now >= begun).unwrap();
        Story::chained(frames, first, (story.source, story.target), story.keys)
    };
    let mut all = vec![
        filmed(&|| mid_change(61, false)),
        filmed(&|| mid_change(62, false)),
        filmed(&|| mid_change(63, true)),
        filmed(&|| mid_change_with(64, true, 3)),
    ];
    for seed in [81, 83] {
        all.push(filmed(&|| {
            let keys = upper_keys(&Run::new(seed, small()));
            Story::new(frames_reopened(seed).0, (0, 1), keys)
        }));
    }
    all.push(filmed(&|| chained(65, false, false)));
    all.push(filmed(&|| chained(66, true, false)));
    all.push(filmed(&|| chained(67, true, true)));
    all
}

/// Two changes of one range, the second the story's: a split, then the
/// merge back, so that its target held the range before; or (`third`) a
/// split, then another of the range it gave, to a third shard. Clients write
/// all along, and every frame of both is a moment to be put back to.
/// Or that one comes back (`back`): its target held the range before, and has a
/// neighbour that can merge into it meanwhile.
fn chained(seed: u64, third: bool, back: bool) -> Story {
    let mut r = Run::new(seed, small());
    let keys = upper_keys(&r);
    for k in &keys {
        put_known(&mut r, k, format!("old{seed}").as_bytes());
    }
    faults_off_but(&r.w, Box::new(|_, _, _, _| Fate::Deliver));
    let (mut rng, mut frames, mut first) = (Rng::new(seed), Vec::new(), 0);
    let part = HALF + HALF / 4;
    for change in 0..2 + u64::from(back) {
        let source = match (change, third) {
            (0, _) => split_half(&mut r),
            (2, _) => {
                let keep = directory::Keep::Left;
                r.start(part, Kind::Merge { keep }).unwrap()
            }
            (_, false) => {
                let keep = directory::Keep::Left;
                r.start(HALF, Kind::Merge { keep }).unwrap()
            }
            (_, true) => r.start(HALF, Kind::Split { at: part }).unwrap(),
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
    let sides = match (third, back) {
        (_, true) => (2, 1),
        (true, _) => (1, 2),
        _ => (1, 0),
    };
    Story::chained(frames, first, sides, keys)
}

fn before_first_service(copy: &Snapshot) -> bool {
    matches!(
        bucket_ranges(copy).as_slice(),
        [Range {
            lo: 0,
            hi: None,
            state: State::Closed,
            version: 0,
            ..
        }]
    )
}

/// In a chain the third shard can be 0, put back to birth, while the
/// restored target blocks a different range. Account for both lines.
fn stopped_at_target(report: &Report, source: u64, target: u64, both_back: bool) -> bool {
    let blocks: Vec<_> = report.lines.iter().filter(|l| l.blocks()).collect();
    if blocks.is_empty() {
        return false;
    }
    if blocks.iter().all(|l| matches!(l, Line::Unserved { .. }))
        || blocks.iter().all(|l| matches!(l, Line::Blocked { .. }))
    {
        return true;
    }
    if !both_back || blocks.len() != 2 {
        return false;
    }
    let Some(first) = report.map.as_ref().and_then(|m| m.entries.first()) else {
        return false;
    };
    let change = report.shards[source as usize]
        .as_ref()
        .and_then(|v| v.change.as_ref());
    let Some(c) = change else { return false };
    first.target == shard(0)
        && first.hi.is_some_and(|hi| hi <= c.lo)
        && c.source
        && c.peer == shard(target)
        && blocks.contains(&&Line::Unserved {
            lo: 0,
            hi: first.hi,
        })
        && blocks.iter().any(|l| {
            matches!(l, Line::Blocked { shard, op }
            if *shard == target && Some(*op) == c.op)
        })
}

/// A shard that was still receiving the first range it ever got.
fn in_first_copy(copy: &Snapshot) -> bool {
    let ranges = bucket_ranges(copy);
    op_in(copy).is_some() && ranges.iter().all(|r| r.state == State::Incoming)
}

/// A target put back into that copy: its rows from then are aside and block the
/// change, and the range that the copy was for, beside the change's, is nobody's.
fn stopped_in_first_copy(report: &Report, source: u64, target: u64) -> bool {
    let blocks: Vec<_> = report.lines.iter().filter(|l| l.blocks()).collect();
    let change = report.shards[source as usize]
        .as_ref()
        .and_then(|v| v.change.as_ref());
    let (Some(c), Some(map)) = (change, report.map.as_ref()) else {
        return false;
    };
    let blocked = |l: &&Line| {
        matches!(l, Line::Blocked { shard, op }
        if *shard == target && Some(*op) == c.op)
    };
    let own = |l: &&Line| {
        matches!(l, Line::Unserved { lo, hi }
        if (*hi == Some(c.lo) || c.hi == Some(*lo))
            && map.lookup(*lo).is_some_and(|e| e.target == shard(target)))
    };
    c.source
        && c.peer == shard(target)
        && blocks.len() == 2
        && blocks.iter().any(blocked)
        && blocks.iter().any(own)
}

/// Split twice, then merge 2 back into 1. The directory has committed
/// the merge but the answer has not reached 2.
fn merge_without_answer() -> (World, Frame, Frame) {
    let w = World::new(small(), 1);
    assert_eq!(w.set_up(), Ok(1));
    let mut r = Run {
        w,
        c: Clients::new(1),
        trace: Vec::new(),
        deliver_late: true,
    };
    for k in [b"key16".as_slice(), b"key1"] {
        put_known(&mut r, k, b"old");
    }
    let before = r.w.frame();
    split_half(&mut r);
    assert!(r.go(5000, 0));
    let middle = r.w.frame();
    let at = HALF + HALF / 4;
    r.start(HALF, Kind::Split { at }).unwrap();
    assert!(r.go(5000, 0));
    let keep = directory::Keep::Left;
    let source = r.start(at, Kind::Merge { keep }).unwrap();
    faults_off_but(
        &r.w,
        Box::new(|_, _, op, _| {
            if op == "commit" {
                Fate::LostAfter
            } else {
                Fate::Deliver
            }
        }),
    );
    until(&r.w, &source, "commit", &|| r.w.map().version == 4);
    r.w.faults(false);
    r.w.f.borrow_mut().script = None;
    assert_eq!(r.w.change_row(&source).unwrap().step, Step::Sealed);
    (r.w, before, middle)
}

/// 9400220: the target of a merge goes back into the copy of its first range.
#[test]
fn a_target_put_back_into_its_first_copy_blocks_and_leaves_its_range_unserved() {
    let Copying { mut r, target, .. } = copying();
    let first_copy = r.w.bucket_of(&target);
    assert!(r.go(5000, 0));
    let at = HALF + HALF / 4;
    r.start(HALF, Kind::Split { at }).unwrap();
    assert!(r.go(5000, 0));
    assert!(in_first_copy(&first_copy));
    assert!(!in_first_copy(&r.w.bucket_of(&target)));
    let keep = directory::Keep::Left;
    let source = r.start(at, Kind::Merge { keep }).unwrap();
    faults_off_but(
        &r.w,
        Box::new(|_, _, op, _| {
            if op == "open" {
                Fate::LostAfter
            } else {
                Fate::Deliver
            }
        }),
    );
    until(&r.w, &source, "open", &|| {
        r.w.change_row(&target)
            .is_some_and(|c| c.step == Step::Open)
    });
    r.w.faults(false);
    r.w.f.borrow_mut().script = None;
    r.w.put_back(&target, &first_copy);
    runs(&r.w, &target);
    runs(&r.w, &source);
    let report = super::repairs::repair_once(&r.w).unwrap();
    let (lo, hi) = (HALF, Some(at));
    assert!(report.lines.contains(&Line::Blocked { shard: 1, op: 3 }));
    assert!(report.lines.contains(&Line::Unserved { lo, hi }));
    assert!(stopped_in_first_copy(&report, 2, 1), "{:?}", report.lines);
    let mut wrong = report;
    wrong.lines.retain(|l| !matches!(l, Line::Unserved { .. }));
    assert!(!stopped_in_first_copy(&wrong, 2, 1));
    let (lo, hi) = (0, Some(HALF));
    wrong.lines.push(Line::Unserved { lo, hi });
    assert!(!stopped_in_first_copy(&wrong, 2, 1), "another shard's");
}

#[test]
fn a_blocked_merge_can_leave_the_first_shards_range_unserved() {
    let (w, _, middle) = merge_without_answer();
    let birth = World::new(small(), 1).bucket_of(&shard(0));
    w.put_back(&shard(0), &birth);
    w.put_back(&shard(1), &middle.buckets[&shard(1)]);
    runs(&w, &shard(0));
    runs(&w, &shard(1));
    let report = super::repairs::repair_once(&w).unwrap();
    assert!(
        report.lines.contains(&Line::Blocked { shard: 1, op: 3 }),
        "{:?}",
        report.lines
    );
    assert!(report.lines.contains(&Line::Unserved {
        lo: 0,
        hi: Some(HALF)
    }));
    assert!(before_first_service(&birth));
    assert!(!before_first_service(&middle.buckets[&shard(0)]));
    assert!(stopped_at_target(&report, 2, 1, true));
    assert!(!stopped_at_target(&report, 2, 1, false));
    let mut wrong = report;
    wrong.lines.retain(|l| !matches!(l, Line::Unserved { .. }));
    wrong.lines.push(Line::Unserved { lo: HALF, hi: None });
    assert!(!stopped_at_target(&wrong, 2, 1, true));
}

#[test]
fn a_merge_can_shorten_the_list_accepted_before_confirmation() {
    let (w, before, _) = merge_without_answer();
    let dir = w.dir.borrow().clone();
    w.dir_back(&dir);
    for n in [0, 1] {
        w.put_back(&shard(n), &before.buckets[&shard(n)]);
    }
    super::repairs::repair_once(&w).unwrap();
    let accepted = w.accepted.borrow();
    let lists: Vec<_> = accepted
        .iter()
        .filter(|a| a.shard == 0 && a.named == 1)
        .collect();
    assert_eq!(lists.len(), 2);
    assert_eq!((lists[0].gone, lists[1].gone), (2, 1));
    assert_eq!(lists[1].keys[0].key, b"key16");
    assert!(w.held_by(&shard(1)).contains_key(b"key1".as_slice()));
    let (old, left) = (lists[0], lists[1]);
    let allowed = |n| super::repairs::remainder(&w, old, n);
    assert!(allowed(left));
    assert!(!allowed(old));
    assert!(!super::repairs::remainder(&w, left, left));
    let mut changed = left.clone();
    changed.keys[0].here += 1;
    assert!(!allowed(&changed));
    let mut unseen = left.clone();
    unseen.keys[0].key = b"key27".to_vec();
    assert!(!allowed(&unseen));
    let mut truncated = left.clone();
    truncated.keys.clear();
    assert!(!allowed(&truncated));
}

/// Restores nobody held the map for: any number of each side's, new scopes
/// of the source among them, in a split, a merge back or a split that
/// reopened. No event but a restore takes the last copy of a value that no
/// client wrote over ([`Ledger`]), and what does not end by itself ends in
/// a repair, but for what is known:
///
/// - with the first shard put back to before it ever served, on a map that has
///   changed since, nobody serves: none of its rows are there to be served;
/// - with the source put back after the map gave its range away, while the copy of
///   its target is not whole, nobody serves that range. The target emptied that
///   copy to get it again, as it does when the source died before it noted the
///   answer to its last page, and the source, which would send it, is in no change
///   any more. Its own rows are whole, but as of a moment that only the operator
///   knows. `docs/protocols/sharded-maps.md` has the case;
/// - with the target put back, a range can be `lost`, or both copies aside;
///   `stale` too if it served the range before the change, and `blocked` if it
///   keeps rows of it aside from there. Put back into the copy of its first range,
///   in an earlier change, it is `blocked` and that range is nobody's too.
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
    let mut earlier = 0;
    let (mut wrong, mut unserved) = (0, 0);
    for restores in [
        (0, 0, 0),
        (1, 0, 0),
        (3, 0, 0),
        (0, 3, 0),
        (1, 1, 0),
        (2, 1, 0),
        (2, 2, 0),
        // The keeper or the map too, which decide who serves.
        (0, 0, 2),
        (1, 1, 1),
        (2, 2, 2),
    ] {
        for seed in all.clone().chain(failed()) {
            let _named = Seed(seed);
            let story = &stories[(seed % stories.len() as u64) as usize];
            let e = explore(seed, story, restores);
            let context = || format!("restores {restores:?} seed {seed}: {:#?}", e.trace);
            assert!(e.lost.is_empty(), "{:?} {}", e.lost, context());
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
                && (e.target_stopped
                    || e.repaired.starts_with("Refused(\"lost")
                    || story.first > 0 && e.repaired.starts_with("Refused(\"stale"));
            // With the map or the keeper put back, more can be left to the
            // operator: never a loss, nor a map that does not end.
            let map_too = restores.2 > 0
                && (e.repaired.starts_with("operator") || e.repaired.starts_with("Refused(\""));
            // Or a shard or the keeper put back in the middle of a repair.
            let left = ["operator", "Refused(\"lost", "Refused(\"stale"];
            let between = e.between > 0 && left.iter().any(|l| e.repaired.starts_with(l));
            let unborn = (e.unborn || e.torn) && e.repaired == "operator {\"none\"}";
            // With a policy the third shard takes part in changes too: put back,
            // it is the target of one, or its source, as the two are above.
            let third = e.third && left.iter().any(|l| e.repaired.starts_with(l));
            let target = target || map_too || between || unborn || third;
            if let Some(end) = &e.advised {
                let ends = end.starts_with("clean") || end.starts_with("operator");
                assert!(ends, "{end} {}", context());
                if end.starts_with("clean") {
                    let Answers {
                        wrong, unserved, ..
                    } = e.answers;
                    assert_eq!((wrong, unserved), (0, 0), "{}", context());
                }
            }
            let ok = e.repaired.starts_with("ok");
            assert!(ok || target, "{} {}", e.repaired, context());
            if restores == (0, 0, 0) && e.between == 0 && !e.half {
                assert_eq!(e.repaired, "ok, 0 repairs", "{}", context());
                let none = Answers::default();
                assert_eq!(e.answers, none, "{}", context());
            }
            let end = e.repaired.split([',', '(']).next().unwrap().to_owned();
            *ends.entry(format!("{restores:?} {end}")).or_default() += 1;
        }
    }
    // What the ledger lets go of stays rare, or it would hide a loss.
    let few = 2 + n * 6 / 50;
    assert!(earlier <= few, "{earlier} histories excused by an old call");
    eprintln!(
        "restores with no hold ({n} of each): {earlier} with rows as a moment \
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
    w.left_as(&t, &back);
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
        (
            81,
            0,
            if gated::enabled() {
                // The gated barrier before open and the next one before
                // cleaning can both fall in the same alarm. Keep the sealed
                // frame too, while the source still has all its rows.
                FILM.with_borrow_mut(|film| *film = Some(Vec::new()));
                let mut frames = frames_reopened(81).0;
                let commits = FILM.with_borrow_mut(Option::take).unwrap();
                if let Some(frame) = commits.into_iter().find(|f| {
                    let w = restored_with(small(), 81, f, &[]);
                    w.change_row(&shard(0))
                        .is_some_and(|r| r.step == Step::Sealed && r.round > 1)
                }) {
                    let at = frames.partition_point(|f| f.now < frame.now);
                    frames.insert(at, frame);
                }
                frames
            } else {
                frames_reopened(81).0
            },
        ),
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
        // Its target alone was put back, by a node that did not count it: the copy
        // is of this very source, which has it emptied.
        let states = from.iter().flat_map(|a| (0..=*a).map(move |b| (*a, b)));
        for (a, b) in states {
            let w = restored_with(small(), seed, &f[a], &[]);
            w.left_as(&target, &f[b].buckets[&target]);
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
                // Its SDK does not look; its host says that it is another one.
                w.left_as_now(&source, &f[0].buckets[&source], true);
                let before = w.held_by(&target);
                let op = change_op(&w, &target);
                let a = w.deliver(&source, &target, "progress", &op).unwrap();
                assert_eq!(a.0, 200);
                let (from, to, op, body, by) = call.clone();
                let r = w.deliver_as(&by, &from, &to, &op, &body).unwrap();
                assert!(
                    r.0 == 409
                        && [&b"kept:"[..], b"stale: an older"]
                            .iter()
                            .any(|t| r.1.starts_with(t)),
                    "{r:?}"
                );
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

/// A held source of an SDK before 0.19 cannot say that it is held: a target
/// of 0.19 deletes nothing for it, and the repair says why it does not end.
#[test]
fn a_repair_between_two_sdk_versions_says_why_it_does_not_end() {
    let (f, _) = frames_with(61, false, 3);
    let mut stopped = 0;
    'pairs: for a in 0..f.len() {
        for b in 0..f.len() {
            let back: [(&str, &Frame); 2] = [(&shard(0), &f[a]), (&shard(1), &f[b])];
            // Put back while the app was on that SDK: neither knows it.
            let w = super::repairs::left(61, f.last().unwrap(), &back);
            w.older.borrow_mut().insert(shard(0));
            let end = super::repairs::repair_once(&w);
            if let Err(Error::NotBuilt(why)) = &end {
                stopped += 1;
                assert!(why.contains("An SDK before 0.19 runs kv/m.0,"), "{why}");
                let names = Names::new("kv", "m");
                let advice = crate::shard::advice::advice(&names, &w.report(Some(SHARDS - 1)));
                assert!(advice[0].contains("before 0.19"), "{advice:?}");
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

/// The shards run an SDK before 0.19 for good, as a class in TypeScript does: a
/// repair ends as it did with that SDK, whatever was put back, and never by a
/// call that they do not know. What it could not compare, the advice says.
#[test]
fn a_repair_over_shards_of_an_older_sdk_ends_as_it_did() {
    let (f, _) = frames_with(61, false, 3);
    let (parts, part) = whole_part_of(199);
    let (mut n, mut told) = (0, 0);
    let mut ends = BTreeMap::<String, u64>::new();
    for a in 0..f.len() {
        for b in 0..f.len() {
            n += 1;
            if n % parts != part {
                continue;
            }
            for old in [&[0u64, 1][..], &[0], &[1]] {
                let back: [(&str, &Frame); 2] = [(&shard(0), &f[a]), (&shard(1), &f[b])];
                let w = super::repairs::left(61, f.last().unwrap(), &back);
                w.older.borrow_mut().extend(old.iter().map(|n| shard(*n)));
                let context = format!("shard 0 to {a}, shard 1 to {b}, old {old:?}");
                let end = super::repairs::repair_once(&w);
                let how = match &end {
                    Ok(r) if r.clean() => "clean",
                    Ok(_) => "the operator's",
                    Err(Error::Refused(why)) if why.starts_with("lost") => "lost",
                    Err(Error::Refused(why)) if why.starts_with("stale") => "stale",
                    // Two versions while the map is held: said, and known.
                    Err(Error::NotBuilt(why)) if old.len() == 1 => {
                        assert!(why.contains("An SDK before 0.19 runs"), "{context}: {why}");
                        "waits for the deployment"
                    }
                    end => panic!("{context}: {end:?}"),
                };
                *ends.entry(how.into()).or_default() += 1;
                let report = w.report(Some(SHARDS - 1));
                // Beside a shard that the map gives the range: with none there is
                // nothing to compare the rows with.
                let map = report.map.as_ref().unwrap();
                let aside = report.shards.iter().zip(0u64..).any(|(v, n)| {
                    let v = v.as_ref().unwrap();
                    let others = |r: &RangeView| {
                        let mut of = map.entries.iter().filter(|e| e.target != shard(n));
                        of.any(|e| e.hi.is_none_or(|h| r.lo < h) && r.hi.is_none_or(|h| e.lo < h))
                    };
                    let rows =
                        |r: &RangeView| r.state == State::Aside && r.rows != Some(0) && others(r);
                    v.ranges.iter().any(rows) && n < 2
                });
                let advice = crate::shard::advice::advice(&Names::new("kv", "m"), &report);
                let said = advice.iter().any(|l| l.starts_with("Not compared: "));
                assert!(said || !aside, "{context}: {advice:?}");
                // The repair that ended says it too, once for each.
                if let Ok(r) = &end {
                    let not = |l: &&Line| matches!(l, Line::NotCompared { .. });
                    let not: Vec<_> = r.lines.iter().filter(not).collect();
                    let told = |l: &&String| l.starts_with("Not compared: ");
                    assert_eq!(not.len(), advice.iter().filter(told).count(), "{context}");
                    assert!(not.iter().all(|l| !l.blocks()), "{context}");
                }
                told += u64::from(said);
            }
        }
    }
    eprintln!("older shards: {ends:?}, {told} times not compared");
    assert!(told > 0 && ends.contains_key("clean"), "{ends:?}");
}

/// A repair whose calls have time for one step each, or two, ends as one that has all
/// the time: the same report, the same ranges, no row more or less. And it ends.
#[test]
fn a_repair_in_several_calls_ends_as_one_in_a_single_call() {
    let stories = stories();
    let (parts, part) = part_of(397);
    let (mut n, mut ends) = (0, BTreeMap::<bool, u64>::new());
    for (i, story) in stories.iter().enumerate() {
        let f: Vec<_> = story.frames.iter().step_by(3).collect();
        for l in 1..f.len() {
            for (a, b) in (0..=l).flat_map(|a| (0..=l).map(move |b| (a, b))) {
                n += 1;
                if n % parts != part {
                    continue;
                }
                let end = |call: usize| {
                    let back = [(&*shard(story.source), f[a]), (&*shard(story.target), f[b])];
                    let w = super::repairs::restored(5, f[l], &back);
                    CALL.with(|c| c.set(call));
                    let end = super::repairs::repair_once(&w);
                    CALL.with(|c| c.set(0));
                    let said = match end {
                        Ok(r) => (r.clean(), r.lines.iter().map(ToString::to_string).collect()),
                        Err(e) => (false, vec![e.to_string()]),
                    };
                    let ranges: Vec<_> = (0..SHARDS)
                        .map(|n| node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0)
                        .collect();
                    (said, ranges, w.rows())
                };
                let whole = end(0);
                *ends.entry(whole.0.0).or_default() += 1;
                for call in [1, 2] {
                    let context =
                        format!("story {i}, map at {l}, back to {a} and {b}, {call} a call");
                    assert_eq!(end(call), whole, "{context}");
                }
            }
        }
    }
    eprintln!("IN CALLS {ends:?}");
    assert_eq!(ends.len(), 2, "{ends:?}");
}

/// A repair is cut off after each of its steps, and the operator lifts the hold at
/// once: no row goes that would have stayed without that repair. The source and the
/// target are put back to any two moments of a change, on a map at any later one; the
/// shards are of this SDK, or do not know of restores, as a class in TypeScript.
/// Then the hold comes back, and a repair ends what is left.
///
/// Reversed, the source's change ending last, it loses rows of a sealed source of an
/// SDK before 0.19. That code is not here: `repair-vectors.txt` holds the order.
#[test]
fn a_repair_cut_off_after_any_step_loses_no_row_once_the_hold_is_lifted() {
    let stories = stories();
    let (parts, part) = part_of(97);
    let (mut n, mut cuts) = (0, 0);
    let run = |w: &World| {
        w.set_hold(None);
        for _ in 0..600 {
            if w.quiescent() {
                break;
            }
            let Some((at, name)) = w.next_alarm() else {
                break;
            };
            w.now.set(w.now.get().max(at) + 7);
            w.fire(&name);
        }
    };
    for (i, story) in stories.iter().enumerate() {
        // One moment of each pair of steps that the two shards were at.
        let mut seen = BTreeSet::new();
        let of_it = story.frames.iter().skip(story.first);
        let sides = [shard(story.source), shard(story.target)];
        let f: Vec<_> = std::iter::once(&story.frames[0])
            .chain(of_it)
            .filter(|f| seen.insert(sides.each_ref().map(|s| step_in(&f.buckets[s]))))
            .collect();
        for l in 1..f.len() {
            for a in 0..=l {
                for b in 0..=l {
                    n += 1;
                    if n % parts != part {
                        continue;
                    }
                    for old in [false, true] {
                        let back = [(&*shard(story.source), f[a]), (&*shard(story.target), f[b])];
                        let world = || {
                            if !old {
                                return super::repairs::restored(5, f[l], &back);
                            }
                            let w = super::repairs::left(5, f[l], &back);
                            w.older.borrow_mut().extend((0..3).map(shard));
                            w
                        };
                        // What goes if nobody repairs, or not before the hold is
                        // lifted, is the restore's.
                        let w = world();
                        let before = w.rows();
                        run(&w);
                        let without = super::repairs::gone(&w, &before);
                        let _ = super::repairs::repair_once(&w);
                        run(&w);
                        let late = super::repairs::gone(&w, &before);
                        for cut in 2.. {
                            let w = world();
                            CUT.with(|c| c.set(cut));
                            let end = super::repairs::repair_once(&w);
                            CUT.with(|c| c.set(0));
                            run(&w);
                            let context = format!(
                                "story {i}, map at {l}, source {a}, target {b}, old {old}, \
                                 cut after {cut}"
                            );
                            let lost = super::repairs::gone(&w, &before);
                            let lost: Vec<_> = lost.difference(&without).collect();
                            assert!(lost.is_empty(), "{context}: {lost:?}");
                            w.never_two(&context);
                            if !matches!(&end, Err(Error::Call(e)) if e.contains("cut off")) {
                                break;
                            }
                            cuts += 1;
                            let _ = super::repairs::repair_once(&w);
                            run(&w);
                            let lost = super::repairs::gone(&w, &before);
                            let lost: Vec<_> = lost.difference(&late).collect();
                            assert!(lost.is_empty(), "{context}, and repaired: {lost:?}");
                        }
                    }
                }
            }
        }
    }
    eprintln!("{} of {n} cases, {cuts} cuts", n / parts);
    assert!(cuts > 0);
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
    let view = report.shards[n as usize].as_ref().unwrap();
    let there = view.ranges.iter().find(|r| r.lo == lo);
    // One who has just looked.
    let how = match how {
        AsideHow::Drop { rows: 0, .. } => AsideHow::Drop {
            rows: there.and_then(|r| r.rows).unwrap_or(0),
            of: view.incarnation.clone().unwrap_or_default(),
        },
        how => how,
    };
    let (hi, how) = crate::shard::aside_decision(&Names::new("kv", "m"), &report, n, lo, how)?;
    for _ in 0..200 {
        let body = crate::shard::auto::encode_aside(
            lo,
            hi,
            &how,
            SHARDS - 1,
            &crate::shard::auto::servers(&report, n, lo, hi),
        );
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
            let r = crate::shard::aside_decision(&names, &opened, full.0, full.1, reopen.clone());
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
                let r = clear_aside(
                    &w,
                    at,
                    AsideHow::Drop {
                        rows: 0,
                        of: String::new(),
                    },
                );
                assert!(matches!(r, Err(Error::Refused(_))), "{context}: {r:?}");
            }
            clear_aside(&w, full, AsideHow::Reopen).unwrap();
            let report = w.report(Some(SHARDS - 1));
            let advice = crate::shard::advice::advice(&names, &report).join("\n");
            says(&advice, part, "Drop {");
            clear_aside(
                &w,
                part,
                AsideHow::Drop {
                    rows: 0,
                    of: String::new(),
                },
            )
            .unwrap();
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

/// That moment as an SDK before 0.19 would have left it: no actor has stored who it is.
fn unnamed(f: &Frame) -> Frame {
    let mut f = f.clone();
    for copy in f.buckets.values_mut() {
        let conn = restore(copy);
        let _ = conn.execute("DELETE FROM wasmkeep_shard_life", []);
        *copy = snapshot(&conn);
    }
    f
}

/// A backup restored whole: each actor at its own moment, and a new scope
/// for all, so that every member leaves its change and the map serves nothing
/// until it is repaired (ADR 0058, section 7). A run reads many actors at once,
/// in the order of their names, which are the app's: the five of a map are
/// taken here in any order, at any distance. Held and repaired, as the backup
/// guide says, or repaired only later, it loses no row.
#[test]
fn a_backup_restored_whole_loses_nothing_and_ends() {
    let mut ends = BTreeMap::<String, u64>::new();
    let stories = stories();
    for seed in 0..histories(36) {
        let story = &stories[(seed % stories.len() as u64) as usize];
        let f = &story.frames;
        let (source, target) = (shard(story.source), shard(story.target));
        let third = shard(3 - story.source - story.target);
        let mut rng = Rng::new(seed ^ 0x6261_636b);
        for _ in 0..4 {
            rng.next();
        }
        let mut at = || rng.below(f.len() as u64) as usize;
        let (a, b, k, d, c) = (at(), at(), at(), at(), at());
        let settings = Settings::of(seed);
        // The restore of 0.20 has every actor count from 1, one before it from 0. And a
        // backup from before 0.19 has nothing stored of whom its actors were.
        for (held, counted, stored) in [
            (true, 0, true),
            (false, 0, true),
            (true, 1, true),
            (false, 1, true),
            (true, 1, false),
            (false, 1, false),
        ] {
            let end = {
                let of = |at: usize| {
                    if stored {
                        f[at].clone()
                    } else {
                        unnamed(&f[at])
                    }
                };
                let copies = [of(a), of(b), of(c), of(k), of(d)];
                let back: [(&str, &Frame); 5] = [
                    (&source, &copies[0]),
                    (&target, &copies[1]),
                    (&third, &copies[2]),
                    (KEEPER, &copies[3]),
                    ("directory", &copies[4]),
                ];
                let last = &f[a.max(b).max(k).max(d).max(c)];
                let w = restored_with(settings.config(), seed, last, &back);
                for a in w.actors.values() {
                    let mut a = a.borrow_mut();
                    (a.scope, a.restores) = (1, counted);
                }
                if counted > 0 {
                    // Each knows that it was put back, though nothing else differs.
                    let map = w.report(Some(SHARDS - 1));
                    let doubts = map.keeper.is_none_or(|k| k.unconfirmed);
                    assert!(doubts, "seed {seed} stored {stored}");
                }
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
            let context = format!(
                "seed {seed} a={a} b={b} k={k} d={d} held {held} counted {counted} stored {stored}"
            );
            assert!(!end.1.starts_with("LOST"), "{context}: {end:?}");
            let word = |s: &str| s.split([',', '(']).next().unwrap().to_owned();
            let at = format!(
                "held {held} counted {counted} stored {stored}: {}",
                word(&end.1)
            );
            *ends.entry(at).or_default() += 1;
        }
    }
    eprintln!("a backup restored whole: {ends:#?}");
}

#[path = "model_several.rs"]
mod several;

/// Histories drawn at random with restores of source, target and map, each number
/// of them: judged by the writes that were acknowledged.
///
/// This history catches: a shard put back stays in its change.
#[test]
fn histories_with_any_restores_lose_no_row() {
    WHOLE.with_borrow_mut(|w| *w = Some(BTreeMap::new()));
    let stories = stories();
    let told = WHOLE.with_borrow(Clone::clone);
    let mut bad = BTreeMap::<String, (u64, u64)>::new();
    let mut some = Cases::new();
    for restores in [
        (0, 0, 0),
        (1, 0, 0),
        (0, 1, 0),
        (0, 0, 1),
        (1, 1, 0),
        (2, 1, 0),
        (0, 3, 0),
        (3, 0, 0),
        (2, 2, 0),
        (0, 0, 2),
        (1, 0, 1),
        (0, 1, 1),
        (1, 1, 1),
        (2, 2, 2),
    ]
    .into_iter()
    .filter(|_| some.take())
    {
        let (mut n, mut served, mut lost, mut earlier) = (0, 0, 0, 0);
        let mut ends = BTreeMap::<String, u64>::new();
        let mut why = BTreeMap::<String, (u64, u64)>::new();
        let mut unserved = Vec::new();
        for seed in seeds_from(3_000_001, 1) {
            // Of the last history only: the stories' own stay.
            WHOLE.with_borrow_mut(|w| w.clone_from(&told));
            MAPS.with(|m| m.set(0));
            let story = &stories[(seed % stories.len() as u64) as usize];
            let e = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                wander(seed, story, restores, false)
            }));
            n += 1;
            match e {
                Ok(e) => {
                    served += u64::from(e.served);
                    if !e.served {
                        unserved.push(seed);
                    }
                    earlier += e.earlier;
                    if let Some(l) = e.lost.first() {
                        lost += 1;
                        let k = l
                            .split(": ")
                            .last()
                            .unwrap_or("")
                            .chars()
                            .filter(|c| !c.is_ascii_digit())
                            .take(40)
                            .collect::<String>();
                        let x = why.entry(format!("LOST {k}")).or_insert((0, seed));
                        x.0 += 1;
                    }
                    let never = ["Call", "NotBuilt", "never clean", "LOST"];
                    if let Some(k) = never.iter().find(|k| e.repaired.starts_with(**k)) {
                        bad.entry((*k).to_owned()).or_insert((0, seed)).0 += 1;
                        eprintln!(
                            "CL {} seed {seed}",
                            e.repaired.chars().take(150).collect::<String>()
                        );
                    }
                    let word = e
                        .repaired
                        .split([',', '(', '{'])
                        .next()
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    *ends.entry(word).or_default() += 1;
                }
                Err(e) => {
                    let text = e
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                        .unwrap_or_default();
                    let k: String = text
                        .lines()
                        .next()
                        .unwrap_or("")
                        .chars()
                        .map(|c| if c.is_ascii_digit() { '#' } else { c })
                        .take(110)
                        .collect();
                    let x = why.entry(format!("PANIC {k}")).or_insert((0, seed));
                    x.0 += 1;
                }
            }
        }
        eprintln!(
            "DB {restores:?} n {n} served {served} lost {lost} earlier {earlier} ends {ends:?}"
        );
        for (k, (c, seed)) in &why {
            eprintln!("DB    {c} x {k} (seed {seed})");
            bad.entry(k.clone()).or_insert((0, *seed)).0 += c;
        }
        eprintln!("DB    unserved {:?}", &unserved[..unserved.len().min(8)]);
    }
    assert!(bad.is_empty(), "{bad:?}");
}

also_gated!(
    restores_with_no_hold_cost_no_row_and_end,
    a_page_delayed_across_a_restore_is_not_dropped_by_the_restored_source,
    a_drop_sent_before_a_restore_is_the_drop_that_ran_before_it,
    a_drop_on_its_way_across_a_restore_deletes_nothing_under_the_hold,
    a_drop_sent_before_a_restore_never_empties_a_copy_about_to_open,
    a_source_put_back_to_before_half_a_drop_opens_no_copy_with_rows_missing,
    half_a_drop_of_the_typescript_class_is_still_one,
    a_copy_of_one_page_belongs_to_the_source_that_sent_it,
    a_drop_of_an_older_incarnation_never_takes_the_copy_of_the_next,
    a_source_put_back_into_its_cleaning_deletes_nothing_on_an_end,
    a_page_is_never_put_on_another_copy_of_the_same_length,
    a_late_reset_and_its_pages_take_nothing_from_a_target_put_back,
    a_token_names_one_copy_only,
    the_advice_followed_to_the_letter_ends,
    a_blocked_merge_can_leave_the_first_shards_range_unserved,
    a_merge_can_shorten_the_list_accepted_before_confirmation,
    a_page_confirmed_by_progress_counts_for_the_guard,
    a_reset_on_its_way_across_a_restore_deletes_nothing_under_the_hold,
    a_repair_between_two_sdk_versions_says_why_it_does_not_end,
    a_repair_over_shards_of_an_older_sdk_ends_as_it_did,
    a_repair_in_several_calls_ends_as_one_in_a_single_call,
    a_repair_cut_off_after_any_step_loses_no_row_once_the_hold_is_lifted,
    two_copies_of_which_none_is_complete_are_served_again_by_the_calls_advised,
    a_backup_restored_whole_loses_nothing_and_ends,
    histories_with_any_restores_lose_no_row,
);
