//! The model test of ADR 0049, section 9: the hold, `check` after a
//! restore that put actors back at different steps.
use super::*;

impl World {
    /// Puts an actor back at an earlier copy of its bucket, as a restore
    /// does: its database and its bucket become that copy.
    pub(super) fn put_back(&self, name: &str, copy: &Snapshot) {
        if self.audit.borrow().is_some() && name != KEEPER {
            let held = self.held_by(name);
            self.before_restore.borrow_mut().insert(name.into(), held);
        }
        {
            let mut a = self.actors[name].borrow_mut();
            a.conn = restore(copy);
            a.bucket = copy.clone();
            a.restarts += 1;
            a.restores += 1;
            a.alarm = Some(self.now.get());
        }
        mapped::init_with(&mut self.ctx(name, true)).unwrap();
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
                .map(|mut v| {
                    v.marks &= !self.older.borrow().contains(&shard(n));
                    v
                });
            shards.push(view);
        }
        let keeper = self
            .deliver(DRIVER, KEEPER, "status", &[])
            .ok()
            .map(|r| KeeperStatus::decode(&r.1).unwrap());
        let map = Some(self.map());
        let lines = analyze(&names, highest, &shards, keeper.as_ref(), map.as_ref());
        Report {
            highest,
            lines,
            shards,
            keeper,
            map,
        }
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
/// activation), `check` names the range, served by two, and the shard the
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
    r.w.put_back(&shard(0), &before_fence);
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
