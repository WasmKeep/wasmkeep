//! The model test of ADR 0049, section 9: the hold, `check` after a
//! restore that put actors back at different steps.
use super::*;

impl World {
    /// Puts an actor back at an earlier copy of its bucket, as a restore
    /// does: its database and its bucket become that copy.
    /// What the first event after a restore does before anything else.
    pub(super) fn wakes(&self, name: &str) {
        // The code of before looks at nothing.
        if self.lives.get() && !released(name) {
            // It can ask the keeper, and that call can fail: it answers nobody
            // until one is answered, so that is when it counts.
            // Put back in the middle of an event of the keeper: here that one ends
            // only after this, so the shard sleeps on. Its next event asks again.
            let busy = Cell::new(false);
            let there = |_| {
                let r = super::super::life::present(&mut self.ctx(name, true));
                let died = self.actors[name].borrow().dead;
                assert!(
                    died || matches!(r, Ok(()) | Err(Error::Call(_))),
                    "{name}: {r:?}"
                );
                self.finish(name);
                busy.set(matches!(&r, Err(Error::Call(e)) if e == "reentrant"));
                r.is_ok() && !died || busy.get()
            };
            assert!((0..200).any(there), "{name} never woke");
        }
    }
    /// A restore waits until no call that its actor sent can still start:
    /// each has arrived by then, or never does.
    fn waits_out(&self, name: &str) {
        let mut late = std::mem::take(&mut *self.late.borrow_mut());
        let own: Vec<_> = late.extract_if(.., |c| c.0 == name).collect();
        self.late.borrow_mut().extend(late);
        for (from, to, op, body, by) in own {
            let arrives = self.f.borrow_mut().rng.chance(0.5);
            if arrives {
                let _ = self.deliver_as(&by, &from, &to, &op, &body);
            }
        }
        if name == KEEPER {
            let late = std::mem::take(&mut *self.dir_late.borrow_mut());
            for c in late {
                let arrives = self.f.borrow_mut().rng.chance(0.5);
                if arrives {
                    self.late_dir(&c);
                }
            }
        }
    }
    pub(super) fn put_back(&self, name: &str, copy: &Snapshot) {
        if self.lives.get() {
            self.waits_out(name);
            // About 31 s on a node. Two restores never fall into one moment, and the
            // versions that the second life gives lie past those of the first.
            self.now.set(self.now.get() + 1_000);
        }
        if self.audit.borrow().is_some() && name != KEEPER {
            let held = self.held_by(name);
            self.before_restore.borrow_mut().insert(name.into(), held);
        }
        {
            let mut a = self.actors[name].borrow_mut();
            a.gate.end_hold();
            a.conn = restore(copy);
            a.bucket = copy.clone();
            a.restarts += 1;
            a.restores += 1;
            a.alarm = Some(self.now.get());
            a.owes = WHOLE.with_borrow(|w| {
                let of = w.as_ref().and_then(|w| w.get(&mark_of_copy(name, copy)));
                of.cloned().unwrap_or_default()
            });
        }
        mapped::init_with(&mut self.ctx(name, true)).unwrap();
        self.wakes(name);
    }
    /// An actor as an earlier copy of it, though nobody restored it: what a
    /// restore under a version before this rule left behind, which a deploy of
    /// this one can meet. It does not know, and goes on with what it finds.
    pub(super) fn left_as(&self, name: &str, copy: &Snapshot) {
        self.unaware.set(true);
        {
            let mut a = self.actors[name].borrow_mut();
            a.gate.end_hold();
            a.conn = restore(copy);
            a.bucket = copy.clone();
            a.restarts += 1;
            a.alarm = Some(self.now.get());
        }
        mapped::init_with(&mut self.ctx(name, true)).unwrap();
        self.wakes(name);
    }
    /// As [`Self::left_as`], for a shard that a counted restore has met before: it
    /// takes itself for the one that its host now says. `another`: its host says
    /// yet another one to those it calls, and its SDK does not look.
    pub(super) fn left_as_now(&self, name: &str, copy: &Snapshot, another: bool) {
        self.unaware.set(true);
        {
            let mut a = self.actors[name].borrow_mut();
            a.restores += u64::from(another);
            let own = format!("{:016x}.{}", a.scope, a.restores);
            let conn = restore(copy);
            let q = "UPDATE wasmkeep_shard_life SET own = ?1";
            let _ = conn.execute(q, [&own]);
            a.bucket = snapshot(&conn);
        }
        let copy = self.bucket_of(name);
        self.left_as(name, &copy);
    }
    /// The highest shard that the bucket lists: one that was ever in a
    /// change, or put back. The number that an operator gives.
    pub(super) fn highest(&self) -> u64 {
        let there = |n: &u64| {
            let name = shard(*n);
            *n > 0 && *n == self.listed.get()
                || self.actors[&name].borrow().restores > 0
                || self.change_row(&name).is_some()
                // Emptied since: the bucket lists it all the same.
                || change::meta(&mut self.ctx(&name, true)).unwrap() != (0, 0)
                || !self.held_by(&name).is_empty()
                || !live_ranges(&self.actors[&name].borrow().conn).is_empty()
        };
        (0..SHARDS).rev().find(there).unwrap_or(0)
    }
    pub(super) fn bucket_of(&self, name: &str) -> Snapshot {
        self.actors[name].borrow().bucket.clone()
    }
    pub(super) fn set_hold(&self, value: Option<&str>) {
        *self.hold.borrow_mut() = value.map(Into::into);
    }
    /// What `Admin::check` reads and reports, through the shards' and the
    /// keeper's own handlers.
    pub(super) fn report(&self, highest: Option<u64>) -> Report {
        let names = Names::new("kv", "m");
        let mut shards = Vec::new();
        for n in 0..=highest.unwrap_or(SHARDS - 1) {
            let view = self
                .deliver(DRIVER, &shard(n), "inspect", &[])
                .ok()
                .filter(|r| r.0 == 200)
                .map(|r| ShardView::decode(&r.1).unwrap())
                .filter(|_| SILENT.with(Cell::get) != Some(n));
            shards.push(view);
        }
        let keeper = self
            .deliver(DRIVER, KEEPER, "status", &crate::shard::keeper::asks_all())
            .ok()
            .map(|r| KeeperStatus::decode(&r.1).unwrap());
        let map = Some(self.map());
        let lines = analyze(&names, highest, &shards, keeper.as_ref(), map.as_ref());
        let report = Report {
            highest,
            lines,
            shards,
            keeper,
            map,
        };
        self.promised(&report);
        report
    }
}

fn held_text(r: &(u16, Vec<u8>)) -> bool {
    r.0 == 503 && r.1.starts_with(b"held") && parse_refusal(r.0, &r.1).is_none()
}

/// Section 9, the hold: while `WASMKEEP_SHARD_HOLD` names the map, every
/// shard answers `503 held` to keys, listings, `start` and `cancel`, and
/// its alarm takes no step of a change; `status` and `inspect` are served.
/// Once it is lifted the change resumes and ends.
#[test]
fn the_hold_refuses_keys_and_stops_every_step() {
    let mut r = Run::new(40, small());
    let s = split_half(&mut r);
    // The change is granted and copying.
    for _ in 0..3 {
        r.w.fire(&s);
    }
    let before = r.w.change_row(&s).unwrap();
    assert_eq!(before.step, Step::Copying, "{before:?}");
    let ranges = |w: &World, n: u64| node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap();
    let (r0, r1) = (ranges(&r.w, 0), ranges(&r.w, 1));
    r.w.set_hold(Some("other, m"));
    for _ in 0..20 {
        r.w.now.set(r.w.now.get() + 1_000);
        r.w.fire(&s);
        r.w.fire(&shard(1));
    }
    assert_eq!(
        r.w.change_row(&s).unwrap(),
        before,
        "a held source took a step"
    );
    assert_eq!((ranges(&r.w, 0), ranges(&r.w, 1)), (r0, r1));
    // The alarm stays set, to look again.
    assert!(r.w.actors[&s].borrow().alarm.is_some());
    for key in &r.c.keys {
        for n in 0..2 {
            let a = r.w.client(&shard(n), key, KeyOp::Get).unwrap();
            assert!(held_text(&a), "{key:?} on {n}: {a:?}");
        }
    }
    let list = mapped::list_request(&mut r.w.ctx(&s, false), b"", None, 100).unwrap();
    assert!(held_text(&list), "{list:?}");
    let mut b = Writer::default();
    change::Ask {
        lo: 0,
        hi: Some(HALF),
        kind: Kind::Split { at: 1 << 62 },
    }
    .encode(&mut b);
    let start = r.w.deliver(DRIVER, &s, "start", &b.finish()).unwrap();
    assert!(held_text(&start), "{start:?}");
    let (status, why) = r.cancel(&s);
    assert!(held_text(&(status, why.into_bytes())));
    assert_eq!(r.w.deliver(DRIVER, &s, "status", &[]).unwrap().0, 200);
    let report = r.w.report(Some(SHARDS - 1));
    assert!(
        report
            .shards
            .iter()
            .all(|v| v.as_ref().is_some_and(|v| v.held))
    );
    // The keeper is never held; nor is another map's shard.
    r.w.set_hold(Some("mm"));
    assert!(!report.lines.contains(&Line::NotHeld(0)));
    assert!(r.w.report(Some(1)).lines.contains(&Line::NotHeld(0)));
    // Lifted: the change resumes and ends.
    r.w.set_hold(None);
    r.finish("after the hold");
    assert_eq!(r.w.map().entries.len(), 2);
}

/// Section 9: after a restore that leaves both shards serving one range
/// (the source put back before its fence, the target after its
/// activation, and an SDK before 0.19, which does not find that out), `check` names the range, served by two, and the shard the
/// map does not name; it is clean before the restore and never clean
/// without its number or with a shard silent.
#[test]
fn check_names_a_range_two_shards_serve_after_a_restore() {
    let mut r = Run::new(41, small());
    let before_fence = r.w.bucket_of(&shard(0));
    split_half(&mut r);
    assert!(r.go(5_000, 2));
    r.w.set_hold(Some("m"));
    let clean = r.w.report(Some(SHARDS - 1));
    assert!(clean.clean(), "{:?}", clean.lines);
    assert!(!r.w.report(None).clean());
    r.w.left_as(&shard(0), &before_fence);
    let report = r.w.report(Some(SHARDS - 1));
    assert!(!report.clean());
    assert!(
        report.lines.contains(&Line::Two {
            lo: HALF,
            hi: None,
            shards: vec![0, 1]
        }),
        "{:?}",
        report.lines
    );
    assert!(
        report.lines.iter().any(|l| matches!(
            l,
            Line::Unnamed { shard: 0, lo, hi: None, named, .. } if *lo == HALF && *named == shard(1)
        )),
        "{:?}",
        report.lines
    );
    // Its rows are counted: shard 0's whole range holds every key.
    let rows = report.shards[0].as_ref().unwrap().size().unwrap().0;
    assert!(rows > 0, "{rows}");
    // A shard that does not answer: never clean.
    let mut silent = r.w.report(Some(SHARDS - 1));
    silent.shards[3] = None;
    silent.lines = analyze(
        &Names::new("kv", "m"),
        silent.highest,
        &silent.shards,
        silent.keeper.as_ref(),
        silent.map.as_ref(),
    );
    assert!(silent.lines.contains(&Line::Silent(3)));
    assert!(!silent.clean());
}

impl World {
    /// What `check` promises when it says clean, in every walk that asks it:
    ///
    /// Every range is served by the shard that the map names, and by no other, or
    /// moves in a change that a line names; and wherever another shard has a newer
    /// row, a line names that shard and the range. Nothing is half done that no
    /// line names: a range that is not served, a note of a change.
    ///
    /// It says nothing of rows that only a history holds.
    fn promised(&self, report: &Report) {
        if !report.clean() || !self.lives.get() || self.unaware.get() || PROMISE.with(Cell::get) {
            return;
        }
        let Some(map) = &report.map else { return };
        let within = |p: u64, lo: u64, hi: Option<u64>| lo <= p && hi.is_none_or(|h| p < h);
        let views: Vec<_> = report.shards.iter().flatten().collect();
        // A change that a line names: its source's row, and its range.
        let moves = |p: u64| {
            report.lines.iter().any(|l| {
                let Line::Change { shard, .. } = l else {
                    return false;
                };
                let c = views[*shard as usize].change.as_ref().unwrap();
                within(p, c.lo, c.hi)
            })
        };
        let mut points = vec![0, u64::MAX];
        for v in &views {
            for r in &v.ranges {
                points.extend([r.lo, r.hi.map_or(u64::MAX, |h| h - 1)]);
            }
        }
        points.extend(map.entries.iter().map(|e| e.lo));
        for p in points {
            let named = &map.lookup(p).unwrap().target;
            let serves = |v: &&ShardView| {
                let mut r = v.ranges.iter();
                r.any(|r| r.state == State::Serving && within(p, r.lo, r.hi))
            };
            let who: Vec<_> = (0..)
                .zip(&views)
                .filter(|(_, v)| serves(v))
                .map(|(n, _)| shard(n))
                .collect();
            assert!(
                who.len() <= 1,
                "PROMISE: clean, and {p:x} served by {who:?}"
            );
            assert!(
                who.first() == Some(named) || moves(p),
                "PROMISE: clean, and {p:x} of {named} served by {who:?}: {:?}",
                report.lines
            );
        }
        for (n, v) in (0u64..).zip(&views) {
            for r in v.ranges.iter().filter(|r| r.state != State::Serving) {
                let named = report.lines.iter().any(|l| match l {
                    Line::Aside { shard, lo, .. } | Line::Waits { shard, lo, .. } => {
                        *shard == n && *lo == r.lo
                    }
                    _ => false,
                });
                assert!(
                    named || moves(r.lo),
                    "PROMISE: clean, and shard {n} has {:x}- {:?}, which no line names: {:?}",
                    r.lo,
                    r.state,
                    report.lines
                );
            }
        }
        if let Some(node::Note::Open(o)) = report.keeper.as_ref().map(|k| &k.note) {
            let there = |v: &&ShardView| v.change.as_ref().is_some_and(|c| c.op == Some(o.op));
            assert!(
                views.iter().copied().any(|v| there(&v)),
                "PROMISE: clean, and the map notes change {} that no shard is in",
                o.op
            );
        }
        let rows: Vec<_> = (0..views.len() as u64)
            .map(|n| versions_of(&self.actors[&shard(n)].borrow().conn))
            .collect();
        let deleted = self.deletes.borrow();
        for (n, all) in (0u64..).zip(&rows) {
            for (k, v) in all {
                let p = directory::point(k);
                let named = Names::new("kv", "m")
                    .shard_number(&map.lookup(p).unwrap().target)
                    .unwrap();
                if named == n || rows[named as usize].get(k).is_some_and(|m| m >= v) {
                    continue;
                }
                if deleted
                    .get(k)
                    .is_some_and(|d| i64::try_from(*d).unwrap() >= *v)
                {
                    continue;
                }
                let told = report.lines.iter().any(|l| match l {
                    Line::Aside { shard, lo, hi, .. } | Line::Waits { shard, lo, hi } => {
                        *shard == n && within(p, *lo, *hi)
                    }
                    _ => false,
                });
                assert!(
                    told || moves(p),
                    "PROMISE: clean, and shard {n} has a newer row of {} at {p:x}, which no line names: {:?}",
                    shard(named),
                    report.lines
                );
            }
        }
    }
}

also_gated!(
    the_hold_refuses_keys_and_stops_every_step,
    check_names_a_range_two_shards_serve_after_a_restore,
);
