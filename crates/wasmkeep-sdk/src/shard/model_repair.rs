//! The model test of ADR 0049, section 9's `repair`: a test per row of the
//! section, and restores of each actor of a map to each earlier step of a
//! split and of a merge. After every event of a repair, at most one shard
//! serves any point; after it, no write is lost (a row deleted is one a
//! serving range holds at a higher version); once it is clean and the hold
//! is lifted, the map and the shards agree.
use super::*;
use crate::shard::repair::{self, RepairIo, RepairStep};
use std::collections::BTreeSet;

/// Everything a restore can put back: each actor's bucket and the
/// directory's state.
#[derive(Clone)]
pub(super) struct Frame {
    buckets: BTreeMap<String, Snapshot>,
    dir: Option<directory::State>,
    now: u64,
}
impl World {
    pub(super) fn frame(&self) -> Frame {
        Frame {
            buckets: self
                .actors
                .keys()
                .map(|n| (n.clone(), self.bucket_of(n)))
                .collect(),
            dir: self.dir.borrow().clone(),
            now: self.now.get(),
        }
    }
    /// Every row any shard's database holds, whatever its ranges say: its
    /// key, value and version.
    fn rows(&self) -> BTreeSet<(Vec<u8>, Vec<u8>, u64)> {
        let mut out = BTreeSet::new();
        for n in 0..SHARDS {
            let rows = self
                .ctx(&shard(n), true)
                .query("SELECT key, value, version FROM wasmkeep_shard_kv", &[])
                .unwrap();
            for r in rows {
                out.insert((
                    node::blob(r.first()).unwrap(),
                    node::blob(r.get(1)).unwrap(),
                    node::int(r.get(2)).unwrap(),
                ));
            }
        }
        out
    }
    /// The highest version of each key that a shard holds in a range it
    /// serves.
    fn served(&self) -> BTreeMap<Vec<u8>, u64> {
        let mut out = BTreeMap::new();
        for n in 0..SHARDS {
            let mut ctx = self.ctx(&shard(n), true);
            let ranges = node::ranges_in(&mut ctx).unwrap().0;
            let rows = ctx
                .query("SELECT key, version FROM wasmkeep_shard_kv", &[])
                .unwrap();
            for r in rows {
                let key = node::blob(r.first()).unwrap();
                let version = node::int(r.get(1)).unwrap();
                let p = directory::point(&key);
                let serving = ranges
                    .iter()
                    .any(|g| g.state == State::Serving && g.lo <= p && g.hi.is_none_or(|h| p < h));
                if serving && out.get(&key).is_none_or(|v| *v < version) {
                    out.insert(key, version);
                }
            }
        }
        out
    }
    /// Fires alarms (no client) until nothing is due or `max` events; the
    /// invariant after each.
    fn settle(&self, c: &Clients, max: usize) {
        for _ in 0..max {
            let Some((t, name)) = self.next_alarm() else {
                return;
            };
            if self.quiescent() && self.hold.borrow().is_none() {
                return;
            }
            self.now.set(self.now.get().max(t) + 7);
            self.fire(&name);
            one_server(self, c, &format!("after {name}'s alarm"));
        }
    }
}
/// The points two shards serve, by their live rows or their buckets' (a
/// takeover brings the bucket back), at every boundary any shard holds.
fn doubled(w: &World) -> BTreeSet<u64> {
    let both: Vec<(Vec<Range>, Vec<Range>)> = (0..SHARDS)
        .map(|n| {
            let live = node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0;
            (live, bucket_ranges(&w.actors[&shard(n)].borrow().bucket))
        })
        .collect();
    let mut points = BTreeSet::new();
    for (live, bucket) in &both {
        for r in live.iter().chain(bucket) {
            points.extend([r.lo, r.lo.wrapping_sub(1)]);
            if let Some(hi) = r.hi {
                points.extend([hi, hi - 1]);
            }
        }
    }
    points
        .into_iter()
        .filter(|p| {
            both.iter()
                .filter(|(live, bucket)| {
                    check(live, 0, *p) == Answer::Serve || check(bucket, 0, *p) == Answer::Serve
                })
                .count()
                > 1
        })
        .collect()
}
/// A world at `last`, with the actors `back` names put back at their copies
/// of other frames: as a restore leaves a map.
pub(super) fn restored(seed: u64, last: &Frame, back: &[(&str, &Frame)]) -> World {
    restored_with(small(), seed, last, back)
}
/// [`restored`], with the shards' configuration given.
pub(super) fn restored_with(
    config: Config,
    seed: u64,
    last: &Frame,
    back: &[(&str, &Frame)],
) -> World {
    // A random stream of its own, derived from the history's seed: the
    // restored world does not replay the history's draws.
    let w = World::new(
        config,
        seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x7265_7374,
    );
    // A restore comes later than anything it puts back.
    w.now.set(last.now + 60_000);
    for (name, copy) in &last.buckets {
        let copy = back
            .iter()
            .find(|(n, _)| n == name)
            .map_or(copy, |(_, f)| &f.buckets[name]);
        w.put_back(name, copy);
    }
    let dir = back
        .iter()
        .find(|(n, _)| *n == "directory")
        .map_or(&last.dir, |(_, f)| &f.dir);
    *w.dir.borrow_mut() = dir.clone();
    w
}

/// The repair's loop over the model: `check` through the handlers, each
/// step a call, each wait one alarm with the invariant after it.
struct Io<'w> {
    w: &'w World,
    waits: usize,
    steps: Vec<String>,
    /// The points two shards served after the restore: a repair never adds
    /// one.
    baseline: BTreeSet<u64>,
    /// Alarms of a held move's source in `copying`, checked unpaced.
    moved_pages: usize,
    /// The repair is cut off after so many steps.
    cut: usize,
}
impl Io<'_> {
    fn never_more(&self, context: &str) {
        let now = doubled(self.w);
        let new: Vec<_> = now.difference(&self.baseline).collect();
        assert!(new.is_empty(), "{new:x?} served by two ({context})");
    }
}
impl RepairIo for Io<'_> {
    fn report(&mut self) -> Result<Report, Error> {
        Ok(self.w.report(Some(SHARDS - 1)))
    }
    fn apply(&mut self, step: &RepairStep) -> Result<(), Error> {
        if self.steps.len() == self.cut {
            return Err(Error::Call("cut off".into()));
        }
        self.steps.push(step.to_string());
        let (to, op, body) = match step {
            RepairStep::Raise { op, shard } => {
                let mut b = Writer::default();
                b.u64(*op).u64(*shard);
                (KEEPER.to_owned(), "raise", b.finish())
            }
            RepairStep::Abandon { op } => {
                let mut b = Writer::default();
                b.u64(*op);
                (KEEPER.to_owned(), "abandon", b.finish())
            }
            s => (
                shard(repair::step_shard(s).unwrap()),
                "repair",
                repair::encode_step(s).unwrap(),
            ),
        };
        let r = self
            .w
            .deliver(DRIVER, &to, op, &body)
            .map_err(Error::Call)?;
        self.never_more(&format!("after {step}"));
        match r.0 {
            200 => Ok(()),
            s => Err(Error::Call(format!(
                "{step}: {s} {}",
                String::from_utf8_lossy(&r.1)
            ))),
        }
    }
    fn wait(&mut self) -> bool {
        self.waits += 1;
        let Some((t, name)) = self.w.next_alarm() else {
            return self.waits < 2_000;
        };
        self.w.now.set(self.w.now.get().max(t) + 3);
        self.w.fire(&name);
        self.never_more(&format!("after {name}'s alarm, repairing"));
        // A held shard serves no key: a move's pages never wait for the
        // copy's pace (a retry after a failure, with its backoff, may).
        if let Some(c) = self.w.change_row(&name)
            && c.kind == Some(Kind::Move)
            && c.step == Step::Copying
            && c.backoff == 0
        {
            assert_eq!(c.retry_at, 0, "a held move was paced: {c:?}");
            self.moved_pages += 1;
        }
        self.waits < 20_000
    }
}
/// Holds the map, repairs it, and checks what the record promises: at most
/// one server at every event, and no write lost. A row the repair deletes
/// may go only if, after it, a `serving` range holds its key at a strictly
/// higher version: an older copy, which the protocol takes away (a
/// committed source cleans what its target serves). A deleted row newer
/// than what is served after is a write lost (#830). Returns the last
/// report and the steps taken.
fn repair_held(w: &World, c: &Clients) -> (Report, Vec<String>) {
    match try_repair_held(w, c) {
        Ok(r) => r,
        Err((e, steps)) => panic!("repair: {e:?} after {steps:?}"),
    }
}
/// [`repair_held`], a refusal returned with the steps taken before it.
fn try_repair_held(w: &World, _c: &Clients) -> Result<(Report, Vec<String>), (Error, Vec<String>)> {
    let before = w.rows();
    w.set_hold(Some("m"));
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: Vec::new(),
        cut: usize::MAX,
        baseline: doubled(w),
    };
    let report = match repair::run(&Names::new("kv", "m"), &mut io) {
        Ok(r) => r,
        Err(e @ Error::Refused(_)) => return Err((e, io.steps)),
        Err(e) => {
            let rows: Vec<String> = (0..3)
                .map(|n| {
                    format!(
                        "{n}: {:?} {:?}",
                        w.change_row(&shard(n)),
                        node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0
                    )
                })
                .collect();
            panic!(
                "repair: {e:?} after {:?}; {rows:#?}; keeper busy {}",
                io.steps,
                w.keeper_busy()
            );
        }
    };
    if report.clean() {
        assert!(doubled(w).is_empty(), "clean, yet served by two");
    }
    if io.moved_pages > 0 {
        io.steps
            .push(format!("held move alarms unpaced: {}", io.moved_pages));
    }
    no_write_lost(w, &before, &format!("by the repair after {:?}", io.steps));
    Ok((report, io.steps))
}
/// The row rule both sweeps share: a row held in `before` and gone now may
/// go only if a `serving` range holds its key at a strictly higher version
/// (no client here deletes a key). A deleted row newer than what is served
/// is a write lost (#830, #835).
fn no_write_lost(w: &World, before: &BTreeSet<(Vec<u8>, Vec<u8>, u64)>, context: &str) {
    let (after, served) = (w.rows(), w.served());
    let gone: Vec<_> = before
        .difference(&after)
        .filter(|(key, _, version)| served.get(key).is_none_or(|v| v <= version))
        .collect();
    assert!(
        gone.is_empty(),
        "rows deleted {context}, none served after at a higher version: a write lost: {gone:?}"
    );
}
/// The hold lifted: the map settles, and every key is served by the one
/// shard the map names; nothing is left moving.
fn lifted(w: &World, c: &Clients, context: &str) {
    let before = w.rows();
    w.set_hold(None);
    w.settle(c, 20_000);
    assert!(w.quiescent(), "not quiescent ({context})");
    // What the protocol does once the hold is lifted loses no write either
    // (#835: its guard once emptied a target ahead of its source).
    no_write_lost(w, &before, &format!("after the lift ({context})"));
    let map = w.map();
    let mut serving = Vec::new();
    for n in 0..SHARDS {
        for r in node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0 {
            if r.state == State::Serving {
                assert!(!r.held, "{context}");
                for e in &map.entries {
                    if e.lo < r.hi.unwrap_or(u64::MAX) && r.lo < e.hi.unwrap_or(u64::MAX) {
                        assert_eq!(e.target, shard(n), "{context}: {r:?} against {e:?}");
                    }
                }
                serving.push((r.lo, r.hi));
            }
        }
    }
    assert!(covers_once(&serving), "{serving:?} ({context})");
}

/// A run's frames: the world after every event of one change (and its
/// start), with clients writing.
fn frames(seed: u64, merge: bool) -> (Vec<Frame>, Clients) {
    frames_with(seed, merge, 0)
}
/// [`frames`], the first `lost` `open` calls lost before the target: the
/// frames then hold the target sealed and not yet opened.
fn frames_with(seed: u64, merge: bool, lost: u32) -> (Vec<Frame>, Clients) {
    let mut r = if merge {
        two(seed)
    } else {
        Run::new(seed, small())
    };
    if lost > 0 {
        r.w.faults(true);
        r.w.f.borrow_mut().script = Some(Box::new({
            let mut n = 0;
            move |_, _, op, _| {
                if op == "open" && n < lost {
                    n += 1;
                    return Fate::LostBefore;
                }
                Fate::Deliver
            }
        }));
    }
    let mut out = vec![r.w.frame()];
    if merge {
        r.start(
            HALF,
            Kind::Merge {
                keep: directory::Keep::Left,
            },
        )
        .unwrap();
    } else {
        split_half(&mut r);
    }
    out.push(r.w.frame());
    for _ in 0..5_000 {
        let done = r.go(1, 1);
        out.push(r.w.frame());
        if done && r.w.quiescent() {
            break;
        }
    }
    assert!(r.w.quiescent());
    r.w.faults(false);
    (out, r.c)
}
/// A durable put of `value` at `key` through the current map, recorded as
/// the clients' known value; retried after an event while the shard
/// refuses it (a range held until the bucket has it).
fn put_known(r: &mut Run, key: &[u8], value: &[u8]) {
    for _ in 0..50 {
        let target =
            r.w.map()
                .lookup(directory::point(key))
                .unwrap()
                .target
                .clone();
        let put = KeyOp::Put {
            value: value.to_vec(),
            options: PutOptions {
                durable: true,
                ..PutOptions::default()
            },
        };
        if let Ok((200, body)) = r.w.client(&target, key, put) {
            let v = Reader::new(&body).u64().unwrap();
            let known = r.c.known.get_mut(key).unwrap();
            known.prune(&r.w);
            known.durable(Some(value.to_vec()), Some(v));
            return;
        }
        let _ = r.go(1, 0);
    }
    panic!("{key:?}: a durable put was never acknowledged");
}
/// The keys of the upper half, which a split moves.
fn upper_keys(r: &Run) -> Vec<Vec<u8>> {
    r.c.keys
        .iter()
        .filter(|k| directory::point(k) >= HALF)
        .cloned()
        .collect()
}
/// A split's frames with one reopening (#835): its first last page lost and
/// the clock past the close budget, so the source reopens into a new round;
/// then durable writes to keys of the upper half, which only the new
/// round's pages carry to the target. A source put back to before the
/// reopening, with its target after those pages, is behind a target that
/// holds acknowledged writes it does not.
fn frames_reopened(seed: u64) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, body| {
            if op == "page" && n < 1 && Page::decode(body).is_ok_and(|p| p.last > 0) {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let mut out = vec![r.w.frame()];
    let s = split_half(&mut r);
    out.push(r.w.frame());
    let (mut past_budget, mut wrote) = (false, false);
    for _ in 0..5_000 {
        let row = r.w.change_row(&s);
        if !past_budget && row.as_ref().is_some_and(|c| c.step == Step::Closed) {
            let budget = r.w.config.close_budget_ms;
            r.w.now.set(r.w.now.get() + budget + 1_000);
            past_budget = true;
        }
        if past_budget
            && !wrote
            && row
                .as_ref()
                .is_some_and(|c| c.round >= 2 && c.step == Step::Copying)
        {
            for (j, k) in upper_keys(&r).iter().take(4).enumerate() {
                put_known(&mut r, k, format!("r{seed}w{j}").as_bytes());
            }
            wrote = true;
            out.push(r.w.frame());
        }
        let done = r.go(1, 1);
        out.push(r.w.frame());
        if done && r.w.quiescent() {
            break;
        }
    }
    assert!(
        wrote,
        "seed {seed}: the source never reopened into a new round"
    );
    assert!(r.w.quiescent());
    r.w.faults(false);
    (out, r.c)
}

/// Section 9: both shards `serving` (the source put back before its fence,
/// the target after its activation). `check` names the range; `repair`
/// leaves one serving, the one the map names, and the other `aside`, with
/// no row deleted.
#[test]
fn both_serving_leaves_one_serving_and_one_aside() {
    let (f, c) = frames(60, false);
    let last = f.last().unwrap();
    let w = restored(60, last, &[(&shard(0), &f[0])]);
    w.set_hold(Some("m"));
    assert!(w.report(Some(SHARDS - 1)).lines.contains(&Line::Two {
        lo: HALF,
        hi: None,
        shards: vec![0, 1]
    }));
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(
        report.lines.contains(&Line::Aside {
            shard: 0,
            lo: HALF,
            hi: None,
            rows: report.shards[0].as_ref().unwrap().ranges[1].rows,
        }),
        "{:?}",
        report.lines
    );
    let r0 = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
    assert_eq!(
        r0.iter().map(|r| (r.lo, r.hi, r.state)).collect::<Vec<_>>(),
        [(0, Some(HALF), State::Serving), (HALF, None, State::Aside)]
    );
    lifted(&w, &c, "both serving");
}

/// The operator's drop of an `aside` range holds to the count they looked
/// at: with more rows by now it is refused and nothing is deleted; with
/// fewer, as a drop that stopped after its first page leaves, the same call
/// finishes it.
#[test]
fn an_aside_range_is_dropped_only_up_to_the_count_the_operator_saw() {
    use crate::shard::auto::{self, AsideHow};
    let (f, c) = frames(60, false);
    let w = restored(60, f.last().unwrap(), &[(&shard(0), &f[0])]);
    let (report, _) = repair_held(&w, &c);
    let names = Names::new("kv", "m");
    let count = |report: &Report| {
        report.lines.iter().find_map(|l| match l {
            Line::Aside { shard: 0, rows, .. } => *rows,
            _ => None,
        })
    };
    // What `Admin::clear_aside` does: `check`, the decision, then its call.
    let send = |seen: u64| {
        let how = AsideHow::Drop { rows: seen };
        let report = w.report(Some(SHARDS - 1));
        let (hi, how) = crate::shard::aside_decision(&names, &report, 0, HALF, how)?;
        let body = auto::encode_aside(HALF, hi, how);
        let (status, answer) = w.deliver(DRIVER, &shard(0), "aside", &body).unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
        Ok::<_, Error>(Reader::new(&answer).u64() == Some(1))
    };
    let seen = count(&report).expect("counted");
    assert!(seen > 4, "more than a page: {seen}");
    // One more row between the look and the call.
    {
        let mut ctx = w.ctx(&shard(0), true);
        let n = ctx
            .exec(
                "INSERT INTO wasmkeep_shard_kv (key, point, value, version, expires_at) \
                 SELECT CAST(key || '+' AS BLOB), point, value, version, expires_at \
                 FROM wasmkeep_shard_kv WHERE point >= ?1 LIMIT 1",
                &[node::pt(HALF)],
            )
            .unwrap();
        assert_eq!(n, 1);
        ctx.flush().unwrap();
    }
    let held = w.rows();
    let refused = send(seen);
    assert!(
        matches!(&refused, Err(Error::Refused(m))
            if m.contains(&format!("holds {} rows", seen + 1))
                && m.contains(&format!("the {seen} given"))
                && m.contains("export them again")),
        "{refused:?}"
    );
    assert_eq!(w.rows(), held, "refused, yet rows are gone");
    // The new count: the first page goes, and its answer is lost.
    assert!(!send(seen + 1).unwrap(), "one page is not all of it");
    let left = count(&w.report(Some(SHARDS - 1))).unwrap();
    assert!(left > 0 && left < seen, "{left} of {seen}");
    // The same call again finds fewer and finishes.
    let mut calls = 0;
    while !send(seen + 1).unwrap() {
        calls += 1;
        assert!(calls < 1_000);
    }
    let after = w.report(Some(SHARDS - 1));
    assert!(
        after.clean() && count(&after).is_none(),
        "{:?}",
        after.lines
    );
    lifted(&w, &c, "after the drop");
}

/// Section 9: rows split between a target ahead of its source (put back
/// sealed, before its activation) and a source that no longer has them
/// (after its cleaning). The incoming range is not dropped: sealed and
/// named by the map, it is opened.
#[test]
fn a_sealed_incoming_range_the_map_names_is_opened() {
    let (f, c) = frames_with(61, false, 3);
    let last = f.last().unwrap();
    let sealed = f
        .iter()
        .rev()
        .find(|fr| {
            let w = restored(61, fr, &[]);
            w.change_row(&shard(1))
                .is_some_and(|r| r.step == Step::Incoming && r.sealed > 0)
        })
        .expect("a frame with the target sealed");
    let w = restored(61, last, &[(&shard(1), sealed)]);
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(steps.iter().any(|s| s.starts_with("open 1 ")), "{steps:?}");
    lifted(&w, &c, "sealed incoming");
}

/// #835: a fenced source put back behind a target that took a later round
/// (the source reopened, clients wrote to the range, and the target took
/// those rows in the new round), the keeper and the map at the end. Taken
/// on from its commit, the target refused its `open` as not sealed and the
/// guard emptied the copy, acknowledged writes with it. It is cancelled
/// instead, the copy set aside first: no write is lost, and the range is
/// served by none (neither copy is complete).
#[test]
fn a_source_behind_a_target_of_a_later_round_is_cancelled_not_committed() {
    let config = Config {
        page_rows: 1,
        ..small()
    };
    let mut r = Run::new(77, config);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, body| {
            if op == "page" && n < 1 && Page::decode(body).is_ok_and(|p| p.last > 0) {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let s = split_half(&mut r);
    let step = |r: &Run| r.w.change_row(&s).map(|c| (c.step, c.round));
    for _ in 0..200 {
        if step(&r).is_some_and(|(st, _)| st == Step::Closed) {
            break;
        }
        let _ = r.go(1, 0);
    }
    assert_eq!(step(&r).map(|x| x.0), Some(Step::Closed));
    let closed = r.w.frame();
    r.w.now.set(r.w.now.get() + config.close_budget_ms + 1_000);
    for _ in 0..50 {
        if step(&r).is_some_and(|(_, round)| round == 2) {
            break;
        }
        let _ = r.go(1, 0);
    }
    assert_eq!(step(&r), Some((Step::Copying, 2)), "reopened");
    for k in upper_keys(&r).iter().take(4) {
        put_known(&mut r, k, b"NEWER");
    }
    let newer = |w: &World, n: u64| {
        let rows = w
            .ctx(&shard(n), true)
            .query(
                "SELECT count(*) FROM wasmkeep_shard_kv WHERE value = ?1",
                &[Value::Blob(b"NEWER".to_vec())],
            )
            .unwrap();
        node::int(rows[0].first()).unwrap()
    };
    let mut ahead = None;
    for _ in 0..200 {
        let t = r.w.change_row(&shard(1));
        if t.is_some_and(|t| t.step == Step::Incoming && t.round == 2 && t.sealed == 0)
            && newer(&r.w, 1) >= 1
        {
            ahead = Some(r.w.frame());
            break;
        }
        let _ = r.go(1, 0);
    }
    let ahead = ahead.expect("a frame with the target holding newer rows, round 2, not sealed");
    r.finish("reopened");
    let end = r.w.frame();
    let w = restored_with(
        config,
        77,
        &end,
        &[(&shard(0), &closed), (&shard(1), &ahead)],
    );
    let held = newer(&w, 1);
    let (report, steps) = repair_held(&w, &r.c);
    let aside = steps.iter().position(|s| s.starts_with("aside 1 "));
    let cancel = steps
        .iter()
        .position(|s| s.starts_with("adopt 0 ") && s.contains(" forget"));
    assert!(
        cancel.is_some() && cancel < aside,
        "the change forgotten, then the target's copy set aside: {steps:?}"
    );
    assert!(
        !steps.iter().any(|s| s.contains(" committed ")),
        "{steps:?}"
    );
    assert_eq!(newer(&w, 1), held, "the target's newer rows are kept");
    assert!(
        report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unserved { .. })),
        "{:?}",
        report.lines
    );
}

/// A repair is cut off after any of its steps, and the operator lifts the hold, at
/// once or after a second repair: no row goes. The change had committed when its
/// target was put back to before the copy; the source sent a second round; then it
/// was put back itself, to its sealed first one. When the target's copy ended first,
/// the source took the target's "ended" for opened, and deleted the only rows.
#[test]
fn a_repair_cut_off_after_any_step_loses_no_row_once_the_hold_is_lifted() {
    let config = Config {
        page_rows: 1,
        ..small()
    };
    let mut r = Run::new(77, config);
    let hold_back = |r: &Run, what: &'static str| {
        r.w.faults(true);
        r.w.f.borrow_mut().script = Some(Box::new(move |_, _, op, body| {
            let last = op == "page" && Page::decode(body).is_ok_and(|p| p.last > 0);
            if op == what || last && what == "last page" {
                return Fate::LostBefore;
            }
            Fate::Deliver
        }));
    };
    let until = |r: &mut Run, done: &dyn Fn(&World) -> bool| {
        for _ in 0..300 {
            if done(&r.w) {
                return r.w.frame();
            }
            let _ = r.go(1, 0);
        }
        panic!("never there");
    };
    let first = r.w.frame();
    hold_back(&r, "commit");
    let s = split_half(&mut r);
    let at = |w: &World, n: &str| w.change_row(n).map(|c| (c.step, c.round, c.sealed));
    let sealed = until(&mut r, &|w| at(w, &s) == Some((Step::Sealed, 1, 1)));
    r.w.put_back(&shard(1), &first.buckets[&shard(1)]);
    hold_back(&r, "last page");
    let ahead = until(&mut r, &|w| {
        at(w, &shard(1)) == Some((Step::Incoming, 2, 0))
    });
    for again in [false, true] {
        for cut in 2.. {
            let w = restored_with(config, 77, &ahead, &[(&shard(0), &sealed)]);
            let before = w.rows();
            w.set_hold(Some("m"));
            let mut io = Io {
                w: &w,
                waits: 0,
                moved_pages: 0,
                steps: Vec::new(),
                cut,
                baseline: doubled(&w),
            };
            let end = repair::run(&Names::new("kv", "m"), &mut io);
            let off = matches!(&end, Err(Error::Call(e)) if e == "cut off");
            assert!(off || end.is_ok(), "{end:?} after {:?}", io.steps);
            let steps = io.steps;
            if again {
                repair_held(&w, &r.c);
            }
            w.set_hold(None);
            for _ in 0..2_000 {
                let Some((t, name)) = w.next_alarm().filter(|_| !w.quiescent()) else {
                    break;
                };
                w.now.set(w.now.get().max(t) + 7);
                w.fire(&name);
            }
            no_write_lost(
                &w,
                &before,
                &format!("cut after {cut}, again {again}: {steps:?}"),
            );
            if !off {
                assert!(steps.iter().any(|s| s.starts_with("aside 1 ")), "{steps:?}");
                break;
            }
        }
    }
}
/// The hold arrives as a reopened range waits for the bucket, and a repair ends that
/// change: it leaves no range held. Nothing would release one afterwards in a shard
/// with a store of its own, whose alarm is only what [`node::on_alarm_with`] asks for.
#[test]
fn a_repair_leaves_no_range_held_after_a_reopening() {
    let (f, c) = frames_reopened(81);
    let mut met = 0;
    for frame in &f {
        let w = restored(81, frame, &[]);
        let reopened = |c: &ChangeRow| c.step == Step::Copying && c.round >= 2;
        let copy = |c: &ChangeRow| c.step == Step::Incoming;
        if !w.change_row(&shard(0)).is_some_and(|c| reopened(&c))
            || !w.change_row(&shard(1)).is_some_and(|c| copy(&c))
        {
            continue;
        }
        met += 1;
        w.ctx(&shard(0), true)
            .exec(
                "UPDATE wasmkeep_shard_ranges SET held = 1 WHERE lo = ?1",
                &[node::pt(HALF)],
            )
            .unwrap();
        let (report, steps) = repair_held(&w, &c);
        assert!(report.clean(), "{:?} after {steps:?}", report.lines);
        let ranges = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
        assert!(!ranges.iter().any(|r| r.held), "{ranges:?} after {steps:?}");
        lifted(&w, &c, "reopened, and repaired");
    }
    assert!(met > 0);
}
/// #835: after #830's directed case both copies are aside, and the map
/// names the target. `clear_aside` refuses to reopen the target's copy,
/// which was never opened (version 0) and lacks what was never sent to it,
/// while the source still holds the range; once the source's range is
/// gone, the target's copy is the only one and reopening it is allowed.
#[test]
fn clear_aside_never_reopens_a_never_opened_copy_while_another_shard_holds_the_range() {
    use crate::shard::auto::AsideHow;
    let (f, c) = frames(83, false);
    let w = restored(83, &f[15], &[(&shard(0), &f[2]), (&shard(1), &f[4])]);
    let (report, _) = repair_held(&w, &c);
    let names = Names::new("kv", "m");
    let lo = report
        .lines
        .iter()
        .find_map(|l| match l {
            Line::Aside { shard: 1, lo, .. } => Some(*lo),
            _ => None,
        })
        .expect("the target's copy aside");
    let r = crate::shard::aside_decision(&names, &report, 1, lo, AsideHow::Reopen);
    assert!(
        matches!(&r, Err(Error::Refused(m)) if m.contains(&shard(0))),
        "{r:?}"
    );
    // The source's shard not answering must not read as "no other copy":
    // reopened then, the range would check clean once the source is back,
    // and the source's fuller copy could be dropped.
    let mut silent = report.clone();
    silent.shards[0] = None;
    silent
        .lines
        .retain(|l| !matches!(l, Line::Aside { shard: 0, .. }));
    silent.lines.push(Line::Silent(0));
    let r = crate::shard::aside_decision(&names, &silent, 1, lo, AsideHow::Reopen);
    assert!(
        matches!(&r, Err(Error::Refused(m)) if m.contains("not complete")),
        "{r:?}"
    );
    // The runbook's way out: the map put back to name the source, whose
    // range (opened, version 1 or more) reopens though the target's copy
    // is still aside.
    let src = report
        .lines
        .iter()
        .find_map(|l| match l {
            Line::Aside { shard: 0, lo, .. } => Some(*lo),
            _ => None,
        })
        .expect("the source's range aside");
    let mut back = report.clone();
    for e in &mut back.map.as_mut().unwrap().entries {
        e.target = shard(0);
    }
    let r = crate::shard::aside_decision(&names, &back, 0, src, AsideHow::Reopen);
    assert!(matches!(r, Ok((_, AsideHow::Reopen))), "{r:?}");
    // The source's range removed (its rows exported first): the target's
    // copy is the only one left.
    w.ctx(&shard(0), true)
        .exec(
            "DELETE FROM wasmkeep_shard_ranges WHERE state = 'aside'",
            &[],
        )
        .unwrap();
    let report = w.report(Some(SHARDS - 1));
    let r = crate::shard::aside_decision(&names, &report, 1, lo, AsideHow::Reopen);
    assert!(matches!(r, Ok((_, AsideHow::Reopen))), "{r:?}");
}

/// #830: the source put back to its copy's first page and the target to
/// later in the copy, past rows the source's restore took back, the keeper
/// at the end (the grant ended): the change is cancelled, and the target's
/// copy, never opened, is set aside first instead of dropped. The map,
/// past the commit, names the target: the source's range is then set
/// aside too, and the range is served by none (neither copy is complete).
#[test]
fn a_cancelled_changes_target_copy_is_set_aside_not_dropped() {
    let (f, c) = frames(83, false);
    let w = restored(83, &f[15], &[(&shard(0), &f[2]), (&shard(1), &f[4])]);
    let held = w.rows();
    let (report, steps) = repair_held(&w, &c);
    let aside = steps.iter().position(|s| s.starts_with("aside 1 "));
    let cancel = steps
        .iter()
        .position(|s| s.starts_with("adopt 0 ") && s.contains(" forget"));
    assert!(
        cancel.is_some() && cancel < aside,
        "the change forgotten, then the target's copy set aside: {steps:?}"
    );
    let r1 = node::ranges_in(&mut w.ctx(&shard(1), true)).unwrap().0;
    assert!(r1.iter().any(|r| r.state == State::Aside), "{r1:?}");
    let r0 = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
    assert!(r0.iter().any(|r| r.state == State::Aside), "{r0:?}");
    // No row of either shard is gone.
    assert!(held.is_subset(&w.rows()));
    assert!(
        report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unserved { .. })),
        "{:?}",
        report.lines
    );
}

/// Section 9: an incoming range no change brings and no rule can open (not
/// sealed): kept `aside`, never dropped, with its rows; the range it was
/// to bring is then served by none, which the report says.
#[test]
fn an_unsealed_incoming_range_is_kept_aside() {
    let (f, c) = frames(62, false);
    let last = f.last().unwrap();
    let partial = f
        .iter()
        .find(|fr| {
            let w = restored(62, fr, &[]);
            w.change_row(&shard(1))
                .is_some_and(|r| r.step == Step::Incoming && r.sealed == 0 && r.have > Some(0))
        })
        .expect("a frame with the target copying");
    let w = restored(62, last, &[(&shard(1), partial)]);
    let (report, steps) = repair_held(&w, &c);
    assert!(steps.iter().any(|s| s.starts_with("aside 1 ")), "{steps:?}");
    let r1 = node::ranges_in(&mut w.ctx(&shard(1), true)).unwrap().0;
    assert!(r1.iter().any(|r| r.state == State::Aside), "{r1:?}");
    assert!(!report.clean());
    assert!(
        report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unserved { .. })),
        "{:?}",
        report.lines
    );
}

/// Section 9: a shard holding a range the map gives to another, with rows
/// in it (the source put back before the change, the target before its
/// first page): made the source of a move of that range to the shard the
/// map names, by the protocol, under the hold.
#[test]
fn a_range_the_map_gives_another_moves_there() {
    let (f, c) = frames(63, false);
    let last = f.last().unwrap();
    let w = restored(63, last, &[(&shard(0), &f[0]), (&shard(1), &f[0])]);
    w.set_hold(Some("m"));
    let lines = w.report(Some(SHARDS - 1)).lines;
    assert!(
        lines
            .iter()
            .any(|l| matches!(l, Line::Unnamed { shard: 0, .. })),
        "{lines:?}"
    );
    let (report, steps) = repair_held(&w, &c);
    let st = ShardStatus::decode(&w.deliver(DRIVER, &shard(0), "status", &[]).unwrap().1).unwrap();
    assert!(report.clean(), "{:?} after {steps:?}; {st:?}", report.lines);
    assert!(steps.iter().any(|s| s.starts_with("move 0 ")), "{steps:?}");
    assert!(
        steps
            .iter()
            .any(|s| s.starts_with("held move alarms unpaced")),
        "{steps:?}"
    );
    // The rows of the upper half are on shard 1 now, served there.
    let rows1 = w
        .ctx(&shard(1), true)
        .query("SELECT count(*) FROM wasmkeep_shard_kv", &[])
        .unwrap();
    assert!(node::int(rows1[0].first()).unwrap() > 0);
    lifted(&w, &c, "moved");
}

/// Section 9: a grant with no source (the source put back before it asked)
/// is ended.
#[test]
fn a_grant_with_no_source_is_ended() {
    let (f, c) = frames(64, false);
    let last = f.last().unwrap();
    let granted = f
        .iter()
        .find(|fr| {
            let w = restored(64, fr, &[]);
            w.keeper_busy()
        })
        .expect("a frame with the grant held");
    let w = restored(64, &f[0], &[(KEEPER, granted)]);
    w.set_hold(Some("m"));
    let lines = w.report(Some(SHARDS - 1)).lines;
    assert!(
        lines.iter().any(|l| matches!(l, Line::Grant { .. })),
        "{lines:?}"
    );
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(!w.keeper_busy());
    lifted(&w, &c, "grant ended");
    let _ = last;
}

/// Section 9's guard: a target put back behind the copy (after the source
/// removed `delta` keys for pages it had answered) is emptied and the copy
/// starts again; no acknowledged write is lost.
#[test]
fn a_target_put_back_behind_the_copy_is_copied_again() {
    for seed in 70..76 {
        let mut r = Run::new(seed, small());
        let s = split_half(&mut r);
        let mut early = None;
        let mut put_back = false;
        for _ in 0..5_000 {
            let row = r.w.change_row(&s);
            if early.is_none() && row.as_ref().is_some_and(|c| c.pages >= 1) {
                early = Some(r.w.bucket_of(&shard(1)));
            }
            if !put_back
                && let (Some(copy), Some(c)) = (&early, &row)
                && ((c.cursor == WALKED && c.pages >= 4) || c.step == Step::Committed)
            {
                r.w.put_back(&shard(1), copy);
                put_back = true;
            }
            if r.go(1, 2) && r.w.quiescent() {
                break;
            }
        }
        assert!(put_back, "seed {seed}: the copy never reached its delta");
        r.finish(&format!("a target put back (seed {seed})"));
    }
}

/// Section 9's guard, the case it exists for: a key deleted while the copy
/// ran, its absence sent in a delta page and its `delta` entry removed, then
/// the target put back to before that page (holding the key). Without the
/// guard the key would come back; with it the target is emptied and copied
/// again.
#[test]
fn a_key_deleted_during_the_copy_stays_deleted_when_the_target_is_put_back() {
    let mut r = Run::new(90, small());
    let upper: Vec<Vec<u8>> =
        r.c.keys
            .iter()
            .filter(|k| directory::point(k) >= HALF)
            .cloned()
            .collect();
    assert!(upper.len() >= 6, "{}", upper.len());
    for k in &upper {
        let put = KeyOp::Put {
            value: b"here".to_vec(),
            options: PutOptions::default(),
        };
        assert_eq!(r.w.client(&shard(0), k, put).unwrap().0, 200);
    }
    let s = split_half(&mut r);
    let fire = |r: &mut Run| {
        r.w.now.set(r.w.now.get() + 10);
        r.w.fire(&s);
    };
    for _ in 0..200 {
        if r.w.change_row(&s).is_some_and(|c| c.cursor == WALKED) {
            break;
        }
        fire(&mut r);
    }
    // The target holds every key; then they are deleted at the source,
    // more than a page of them, so that a page of `delta` goes alone.
    let copy = r.w.bucket_of(&shard(1));
    for k in &upper {
        let delete = KeyOp::Delete {
            expect: Expect::Any,
            durable: true,
        };
        assert_eq!(r.w.client(&shard(0), k, delete).unwrap().0, 200);
    }
    let delta = |r: &Run| {
        let n =
            r.w.ctx(&s, true)
                .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
                .unwrap();
        node::int(n[0].first()).unwrap()
    };
    let before = delta(&r);
    fire(&mut r);
    assert!(delta(&r) < before, "a page of delta went");
    assert_eq!(r.w.change_row(&s).unwrap().step, Step::Copying);
    r.w.put_back(&shard(1), &copy);
    for _ in 0..5_000 {
        if r.w.quiescent() {
            break;
        }
        let Some((t, name)) = r.w.next_alarm() else {
            break;
        };
        r.w.now.set(r.w.now.get().max(t) + 3);
        r.w.fire(&name);
    }
    assert!(r.w.quiescent());
    for k in &upper {
        let target =
            r.w.map()
                .lookup(directory::point(k))
                .unwrap()
                .target
                .clone();
        let got = mapped::key_request(&mut r.w.ctx(&target, true), k, KeyOp::Get).unwrap();
        assert_eq!(got.0, 404, "{k:?}, deleted, came back on {target}");
    }
}

/// Restores of each actor (the source, the target, the keeper and the
/// directory) to each earlier step of a split, of a merge and of a split
/// with one reopening, the others left at the end: held, repaired, at most
/// one server at every event, no write lost (see [`repair_held`]), and
/// none lost once the hold is lifted either; once clean and lifted, the
/// map and the shards agree. What no rule can choose is left in the
/// report. A range
/// `check` reads as `lost` or `stale` at the restore (#786) is the
/// operator's: repair refuses it whole, before any step, and names it.
/// One history of each by default; `WASMKEEP_SHARD_SEEDS` runs more, as
/// the TypeScript sweep does (N seeds: N / 60 + 1 histories of each); in
/// release, since a debug run of 420 outlasts nextest's timeout.
#[test]
fn restores_of_each_actor_to_each_earlier_step() {
    let histories = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|n| *n > 0)
        .map_or(1, |n| n / 60 + 1);
    let mut outcomes: BTreeMap<String, u64> = BTreeMap::new();
    // Three kinds of history: a split, a merge, and a split with one
    // reopening (#835).
    for (h, kind) in (0..histories).flat_map(|h| [(h, "split"), (h, "merge"), (h, "reopen")]) {
        let merge = kind == "merge";
        let seed = if merge { 80 } else { 81 } + 2 * h;
        let (f, c) = if kind == "reopen" {
            frames_reopened(seed)
        } else {
            frames(seed, merge)
        };
        let end = f.len() - 1;
        let actors = [
            shard(0),
            shard(1),
            KEEPER.to_owned(),
            "directory".to_owned(),
        ];
        // Each actor alone put back to each earlier step, the others at the
        // end or in the middle of the change (`last`); then the source and
        // the target together at every pair of steps.
        let mut cases: Vec<(usize, Vec<(String, usize)>)> = Vec::new();
        for last in 1..=end {
            for who in &actors {
                cases.extend((0..last).map(|t| (last, vec![(who.clone(), t)])));
            }
        }
        for a in 0..f.len() {
            for b in 0..f.len() {
                cases.push((end, vec![(shard(0), a), (shard(1), b)]));
            }
        }
        for (last, case) in cases {
            {
                let context = format!("seed={seed} {kind} last={last} {case:?}");
                let back: Vec<(&str, &Frame)> =
                    case.iter().map(|(n, t)| (n.as_str(), &f[*t])).collect();
                let w = restored(seed, &f[last], &back);
                w.set_hold(Some("m"));
                let gone: Vec<String> = w
                    .report(Some(SHARDS - 1))
                    .lines
                    .iter()
                    .filter(|l| matches!(l, Line::Lost { .. } | Line::Stale { .. }))
                    .map(ToString::to_string)
                    .collect();
                let at_restore = w.rows();
                let (report, steps) = match try_repair_held(&w, &c) {
                    Ok(r) => r,
                    Err((Error::Refused(m), steps))
                        if gone
                            .first()
                            .is_some_and(|g| m.starts_with(&format!("{g}: "))) =>
                    {
                        assert!(steps.is_empty(), "{context}: {steps:?} before the refusal");
                        assert!(
                            w.rows() == at_restore,
                            "{context}: rows changed before the refusal"
                        );
                        let kind = gone[0].split(' ').next().unwrap().to_owned();
                        *outcomes.entry(kind).or_default() += 1;
                        continue;
                    }
                    Err((e, steps)) => panic!("{context}: repair: {e:?} after {steps:?}"),
                };
                assert!(gone.is_empty(), "{context}: repaired past {gone:?}");
                if report.clean() {
                    lifted(&w, &c, &context);
                    *outcomes.entry("clean".into()).or_default() += 1;
                } else {
                    for l in report.lines.iter().filter(|l| l.blocks()) {
                        let kind = l.to_string();
                        let kind = kind.split(' ').next().unwrap().to_owned();
                        assert!(
                            kind == "none",
                            "{context}: {l} left after {steps:?}; {:?}; keeper {:?}",
                            report
                                .shards
                                .iter()
                                .map(|v| v.as_ref().map(|v| (&v.ranges, &v.change)))
                                .collect::<Vec<_>>(),
                            report.keeper.as_ref().map(|k| &k.current)
                        );
                        *outcomes.entry(kind).or_default() += 1;
                    }
                }
            }
        }
    }
    assert!(
        outcomes.get("clean").copied().unwrap_or(0) > 0,
        "{outcomes:?}"
    );
    eprintln!("restores ({histories} of each history): {outcomes:?}");
}

/// A split, then the merge back, whose source is at its last step: it has
/// deleted its rows, holds no range any more, and waits for `done`. Its target
/// is put back to before the split, alone or with the keeper, and serves the
/// rows of that point. The merged map has no boundary where the range began, and
/// `check` says `stale` all the same: it was clean, and with the keeper put back
/// `repair` never ended. What `stale` says to do ends: the target put back to
/// after it opened the range.
#[test]
fn a_target_put_back_beside_a_source_at_its_last_step_is_told() {
    let seed = 81;
    let mut r = Run::new(seed, small());
    let before = r.w.frame();
    split_half(&mut r);
    assert!(r.go(5_000, 1));
    r.w.faults(true);
    r.w.f.borrow_mut().p = Probs::default();
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| match op {
        "done" => Fate::LostBefore,
        _ => Fate::Deliver,
    }));
    let keep = directory::Keep::Left;
    r.start(HALF, Kind::Merge { keep }).unwrap();
    let (target, source) = (shard(0), shard(1));
    let step = |w: &World, n: &str| w.change_row(n).map(|c| c.step);
    let mut opened = None;
    for _ in 0..5_000 {
        r.go(1, 1);
        if opened.is_none() && step(&r.w, &target) == Some(change::Step::Open) {
            opened = Some(r.w.frame());
        }
        if step(&r.w, &source) == Some(change::Step::Finishing) {
            break;
        }
    }
    let (opened, last) = (opened.unwrap(), r.w.frame());
    let live = restored(seed, &last, &[]);
    assert_eq!(step(&live, &source), Some(change::Step::Finishing));
    assert_eq!(live.map().entries.len(), 1);
    let names = Names::new("kv", "m");
    let repair = |w: &World| {
        w.set_hold(Some("m"));
        let mut io = Io {
            w,
            waits: 0,
            moved_pages: 0,
            steps: Vec::new(),
            cut: usize::MAX,
            baseline: doubled(w),
        };
        repair::run(&names, &mut io).map(|r| (r.clean(), io.steps))
    };
    for keeper in [None, Some((KEEPER, &before))] {
        let mut back = vec![(target.as_str(), &before)];
        back.extend(keeper);
        let w = restored(seed, &last, &back);
        let report = w.report(Some(SHARDS - 1));
        assert!(!report.clean(), "{:?}", report.lines);
        let stale = format!("stale 1 2 {HALF:x}-max");
        assert!(report.lines.iter().any(|l| l.to_string() == stale));
        let rows = w.rows();
        match repair(&w) {
            Err(Error::Refused(m)) => assert!(m.starts_with(&stale), "{m}"),
            r => panic!("{r:?}"),
        }
        assert_eq!(w.rows(), rows, "nothing was touched");

        // As it says: the target to after it opened the range.
        let mut back = vec![(target.as_str(), &opened)];
        back.extend(keeper);
        let w = restored(seed, &last, &back);
        let (clean, steps) = repair(&w).unwrap();
        assert!(clean, "{steps:?}");
        lifted(&w, &r.c, "after the remedy");
        assert!(w.report(Some(SHARDS - 1)).clean());
    }
}

/// A keeper that was deleted (an idle limit did so before 0.18.3) and set up
/// again counts from the start: it gives numbers of changes and of shards that
/// the map has had, also of a shard that was merged away. The shards refuse the
/// numbers they have seen, the directory answers one it remembers with the map
/// as it is, and such a change ends without effect. No write is lost, no range
/// has two servers, and once past the old numbers a change is made again.
#[test]
fn a_keeper_made_again_under_a_living_map_loses_no_write() {
    let seeds: u64 = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);
    let (mut without, mut made, mut again) = (0, 0, 0);
    for seed in 0..seeds {
        let mut r = Run::new(20_000 + seed, small());
        let new = r.w.frame().buckets[&shard(SHARDS - 1)].clone();
        let mut rng = Rng::new(seed);
        // `splits`: how many more may be asked for, since the model has so many
        // shards.
        let mut change = |r: &mut Run, splits: &mut u64, context: &str| {
            let map = r.w.map();
            let merge = map.entries.len() > 1 && (*splits == 0 || rng.chance(0.5));
            let (lo, kind) = if merge {
                let i = 1 + rng.below(map.entries.len() as u64 - 1) as usize;
                if rng.chance(0.5) {
                    let keep = directory::Keep::Left;
                    (map.entries[i].lo, Kind::Merge { keep })
                } else {
                    let keep = directory::Keep::Right;
                    (map.entries[i - 1].lo, Kind::Merge { keep })
                }
            } else {
                *splits -= 1;
                let (lo, at) = widest_cut(&map).unwrap();
                (lo, Kind::Split { at })
            };
            let _ = r.start(lo, kind);
            r.finish(context);
            let after = r.w.map();
            (after.version > map.version, after)
        };
        let mut had = BTreeSet::new();
        let mut splits = 2;
        for n in 0..1 + seed % 4 {
            if splits == 0 && r.w.map().entries.len() == 1 {
                break;
            }
            let (done, map) = change(&mut r, &mut splits, &format!("seed {seed}, before, {n}"));
            assert!(done, "seed {seed}: a change before");
            had.extend(map.entries.iter().map(|e| e.target.clone()));
        }
        r.w.put_back(KEEPER, &new);
        let mut body = Writer::default();
        body.u64(8).bytes(b"directory");
        let caller = format!("default/{DRIVER}");
        let set = node::serve_keeper_with(
            &mut r.w.ctx(KEEPER, false),
            &mut MDir { w: &r.w },
            &caller,
            "setup",
            &body.finish(),
        );
        assert_eq!(set.unwrap().0, 200, "seed {seed}");
        let mut splits = 3;
        while splits > 0 || r.w.map().entries.len() > 1 {
            let named: BTreeSet<_> = r.w.map().entries.into_iter().map(|e| e.target).collect();
            let (done, map) = change(&mut r, &mut splits, &format!("seed {seed}, after"));
            if done {
                made += 1;
                let now = map.entries.iter().map(|e| &e.target);
                again += now
                    .filter(|t| had.contains(*t) && !named.contains(*t))
                    .count();
            } else {
                without += 1;
            }
        }
    }
    // The schedules reach what they are for.
    assert!(without >= seeds, "{without} without effect");
    assert!(made >= seeds, "{made} made");
    assert!(again > 0, "no shard was given a range again");
}
