#![allow(clippy::unwrap_used)]
use super::*;
#[test]
fn r5_relay_checkpoints_and_ceiling() {
    for grow in [true, false] {
        for cut in 0..if grow { 3 } else { 4 } {
            let count = if grow { 16 } else { 13 };
            let children: Vec<_> = (0..count)
                .map(|i| ScaleChild {
                    name: format!("edge/{i}"),
                    lo: i << 59,
                    hi: if i == count - 1 {
                        None
                    } else {
                        Some((i + 1) << 59)
                    },
                    sockets: Some(if grow { 8 } else { 0 }),
                })
                .collect();
            let relays = if grow {
                vec![]
            } else {
                vec![Relay {
                    name: "relay/r.r90".into(),
                    edges: children.iter().map(|c| c.name.clone()).collect(),
                }]
            };
            let saved = ScaleState {
                children,
                relays,
                next: 100,
                version: 1,
                ..Default::default()
            };
            let mut scale = Scaling::new(
                Fake {
                    saved,
                    ..Default::default()
                },
                "edge/r",
                10,
            )
            .unwrap();
            let mut s = scale.io.saved.clone();
            scale.begin(&mut s, 60000).unwrap();
            for _ in 0..cut {
                scale.step(&mut s, 60000).unwrap();
            }
            scale.io.fail = true;
            assert!(scale.step(&mut s, 60000).is_err());
            let mut scale = Scaling::new(scale.io, "edge/r", 10).unwrap();
            let mut s = scale.state().unwrap();
            while s.op.is_some() {
                scale.step(&mut s, 60000).unwrap();
            }
            assert_eq!(s.children.len(), if grow { 17 } else { 12 });
            assert_eq!(s.relays.len(), if grow { 2 } else { 0 });
            assert!(s.relays.iter().all(|r| r.edges.len() <= 16));
            assert_eq!(
                s.relays.iter().map(|r| r.edges.len()).sum::<usize>(),
                if grow { 17 } else { 0 }
            );
            let effects = &scale.io.effects;
            assert!(effects.iter().any(|c| if grow {
                matches!(c, ScaleCommand::RelayInit(_))
            } else {
                matches!(c, ScaleCommand::RelayEnd(_))
            }));
        }
    }
    let mut s = ScaleState {
        children: (0..256)
            .map(|i| ScaleChild {
                name: format!("edge/{i}"),
                lo: i << 56,
                hi: if i == 255 { None } else { Some((i + 1) << 56) },
                sockets: Some(8),
            })
            .collect(),
        ..Default::default()
    };
    let mut scale = Scaling::new(Fake::default(), "edge/r", 10).unwrap();
    assert_eq!(
        scale.begin(&mut s, 60000),
        Err("room edge ceiling: 256".into())
    );
    assert_eq!(s.refused, 1);
    assert!(scale.io.effects.is_empty());
    assert!(s.op.is_none());
    assert_eq!(
        decision(&s.children[..1], None, 10, 10, None, Some(0), 10),
        Some((ScaleKind::Split, 0, 0))
    );
}
#[test]
fn r5_grows_past_sixteen_direct_edges() {
    let c: Vec<_> = (0..16)
        .map(|i| ScaleChild {
            name: format!("edge/{i}"),
            lo: i << 60,
            hi: if i == 15 { None } else { Some((i + 1) << 60) },
            sockets: Some(8),
        })
        .collect();
    assert_eq!(
        scale_decision(&c, 10, 60000, None, None),
        Some((ScaleKind::Split, 0, 0))
    );
}
#[test]
fn r4_hysteresis_and_pair_thresholds() {
    let mut c = vec![
        ScaleChild {
            name: "edge/a".into(),
            lo: 0,
            hi: Some(1 << 63),
            sockets: Some(8),
        },
        ScaleChild {
            name: "edge/b".into(),
            lo: 1 << 63,
            hi: None,
            sockets: Some(2),
        },
    ];
    assert_eq!(scale_decision(&c, 10, 60000, None, Some(1)), None);
    assert_eq!(
        scale_decision(&c, 10, 60001, None, Some(1)),
        Some((ScaleKind::Split, 0, 0))
    );
    c[0].sockets = Some(4);
    // An edge low but not empty keeps its sockets (amendment of
    // 2026-12-14): it was merged below 30 %.
    assert_eq!(scale_decision(&c, 10, 60001, Some(1), None), None);
    c[1].sockets = Some(0);
    assert_eq!(scale_decision(&c, 10, 60000, Some(1), None), None);
    assert_eq!(
        scale_decision(&c, 10, 60001, Some(1), None),
        Some((ScaleKind::Merge, 1, 0))
    );
    // The neighbour that takes the range ends at 60 % at most.
    c[0].sockets = Some(7);
    assert_eq!(scale_decision(&c, 10, 60001, None, None), None);
}
/// ADR 0040, section 7 (amendment of 2026-12-14), with the TypeScript
/// SDK's same case (`room-scale.test.ts`): an empty edge between two
/// neighbours drains into the one that held fewer, and one socket in
/// any quarter of its window keeps it.
#[test]
fn r4_an_empty_edge_merges_into_the_lower_neighbour_and_one_count_holds_it() {
    let child = |lo: u64, hi: Option<u64>, n: u64| ScaleChild {
        name: format!("edge/{lo}"),
        lo,
        hi,
        sockets: Some(n),
    };
    let mut c = vec![
        child(0, Some(1 << 62), 3),
        child(1 << 62, Some(1 << 63), 0),
        child(1 << 63, None, 5),
    ];
    assert_eq!(
        scale_decision(&c, 10, 60000, None, None),
        Some((ScaleKind::Merge, 1, 0))
    );
    c[0].sockets = Some(5);
    c[2].sockets = Some(3);
    assert_eq!(
        scale_decision(&c, 10, 60000, None, None),
        Some((ScaleKind::Merge, 1, 2))
    );
    // Counts every second at 0, but one at 1 mid-window.
    let mut w = ScaleWindow::default();
    let mut held = None;
    for now in (0..=60000).step_by(1000) {
        let n = u64::from(now == 30000);
        held = w.observe(1 << 62, Some(1 << 63), Some(n), true, now, 60000, 10);
    }
    assert_eq!(held, Some(1));
    let h = [Some(5), held, Some(3)];
    assert_eq!(decision(&c, Some(&h), 10, 60000, None, None, 60000), None);
}
/// ADR 0040, section 7 (amendment of 2026-11-28), with the TypeScript
/// SDK's same case (`room-scale.test.ts`).
#[test]
fn r4_merge_waits_for_a_held_low_window_and_a_minute_after_a_merge() {
    let child = |lo: u64, hi: Option<u64>, n: u64| ScaleChild {
        name: format!("edge/{lo}"),
        lo,
        hi,
        sockets: Some(n),
    };
    // (a) Two neighbours at 50 %, answering every second, then at 0.
    let mut c = vec![child(0, Some(1 << 63), 5), child(1 << 63, None, 5)];
    let mut w = [ScaleWindow::default(), ScaleWindow::default()];
    let mut held = |c: &[ScaleChild], now: u64| -> Vec<Option<u64>> {
        c.iter()
            .zip(&mut w)
            .map(|(c, w)| w.observe(c.lo, c.hi, c.sockets, true, now, 60000, 10))
            .collect()
    };
    for now in (0..=10000).step_by(1000) {
        let h = held(&c, now);
        assert_eq!(decision(&c, Some(&h), 10, now, None, None, 60000), None);
    }
    c[0].sockets = Some(0);
    c[1].sockets = Some(0);
    // Bare counts (`scale_decision`, no window) stand for counts held
    // over the window, so these merge at once; the window, below, has
    // seen one round at 0 and merges nothing yet.
    assert_eq!(
        scale_decision(&c, 10, 11000, None, None),
        Some((ScaleKind::Merge, 0, 1))
    );
    let merged = (11000..=80000).step_by(1000).find(|now| {
        let h = held(&c, *now);
        decision(&c, Some(&h), 10, *now, None, None, 60000).is_some()
    });
    // Low for the whole window since the last 5 (at 10 s), to the
    // quarter of the window the counts are kept by.
    assert_eq!(merged, Some(75000));
    let [wa, wb] = &mut w;
    // Kept and read back (a pusher that hibernated): the same window.
    let back = ScaleWindow::decode(&wa.encode()).unwrap();
    assert_eq!(
        back,
        ScaleWindow {
            dirty: false,
            ..wa.clone()
        }
    );
    // A child left out of a round (not asked) keeps its window.
    assert_eq!(
        wa.observe(0, Some(1 << 63), None, false, 76000, 60000, 10),
        Some(0)
    );
    // A round it was asked in and gave no count, or a range that
    // changed, starts the window again.
    assert_eq!(
        wa.observe(0, Some(1 << 63), None, true, 77000, 60000, 10),
        None
    );
    assert_eq!(
        wa.observe(0, Some(1 << 63), Some(0), true, 78000, 60000, 10),
        None
    );
    assert_eq!(
        wb.observe(1 << 63, None, Some(0), true, 77000, 60000, 10),
        Some(0)
    );
    assert_eq!(wb.observe(0, None, Some(0), true, 78000, 60000, 10), None);
    // Rounds a minute apart (an idle room): two low rounds a window
    // apart merge, the count of the first standing until the second.
    let mut idle = ScaleWindow::default();
    assert_eq!(idle.observe(0, None, Some(0), true, 0, 60000, 10), None);
    assert_eq!(
        idle.observe(0, None, Some(0), true, 60000, 60000, 10),
        Some(0)
    );
    let mut idle = ScaleWindow::default();
    idle.observe(0, None, Some(5), true, 0, 60000, 10);
    assert_eq!(
        idle.observe(0, None, Some(0), true, 61000, 60000, 10),
        Some(5)
    );
    assert_eq!(
        idle.observe(0, None, Some(0), true, 121000, 60000, 10),
        Some(0)
    );
    // A count past what any merge allows is kept as that bound.
    assert!(
        idle.observe(0, None, Some(9), true, 122000, 60000, 10)
            .is_some()
    );
    let before = idle.encode();
    idle.dirty = false;
    idle.observe(0, None, Some(10), true, 123000, 60000, 10);
    assert!(!idle.dirty && idle.encode() == before);
    // A newest count older than two windows, or from the future, starts
    // the window again.
    let mut gap = ScaleWindow::default();
    gap.observe(0, None, Some(0), true, 0, 60000, 10);
    assert_eq!(
        gap.observe(0, None, Some(0), true, 120000, 60000, 10),
        Some(0)
    );
    let mut gap = ScaleWindow::default();
    gap.observe(0, None, Some(0), true, 0, 60000, 10);
    assert_eq!(gap.observe(0, None, Some(0), true, 120001, 60000, 10), None);
    let mut back = ScaleWindow::default();
    back.observe(0, None, Some(0), true, 100000, 60000, 10);
    assert_eq!(back.observe(0, None, Some(0), true, 99000, 60000, 10), None);
    // The kept form is decimal digits only.
    assert!(ScaleWindow::decode("+1 - -").is_none());
    assert!(ScaleWindow::decode("1 - - 1 +2 3").is_none());
    assert!(ScaleWindow::decode("1 - - 1 2 3").is_some());
    // (b) A merge at 0: no other merge before a minute.
    let mut c = vec![
        child(0, Some(1 << 62), 0),
        child(1 << 62, Some(1 << 63), 1),
        child(1 << 63, None, 5),
    ];
    assert_eq!(scale_decision(&c, 10, 1, None, Some(0)), None);
    assert_eq!(scale_decision(&c, 10, 59999, None, Some(0)), None);
    assert_eq!(
        scale_decision(&c, 10, 60000, None, Some(0)),
        Some((ScaleKind::Merge, 0, 1))
    );
    // (c) A merge at 0, then an edge at cap: split at once; under cap,
    // it waits.
    c[2].sockets = Some(10);
    assert_eq!(
        scale_decision(&c, 10, 1, None, Some(0)),
        Some((ScaleKind::Split, 2, 2))
    );
    c[2].sockets = Some(9);
    assert_eq!(scale_decision(&c, 10, 1, None, Some(0)), None);
    assert_eq!(
        scale_decision(&c, 10, 60000, None, Some(0)),
        Some((ScaleKind::Split, 2, 2))
    );
}
#[derive(Debug, Default)]
struct Fake {
    saved: ScaleState,
    effects: Vec<ScaleCommand>,
    fail: bool,
}
impl ScaleIo for Fake {
    fn load(&self) -> Result<ScaleState, String> {
        let mut s = decode_state(&encode_state(&self.saved))?;
        s.op = self
            .saved
            .op
            .as_ref()
            .map(|o| decode_op(&encode_op(o)))
            .transpose()?;
        Ok(s)
    }
    fn save(&mut self, s: &ScaleState) -> Result<(), String> {
        if self.fail {
            self.fail = false;
            return Err("crash".into());
        }
        self.saved = s.clone();
        Ok(())
    }
    fn execute(&mut self, c: ScaleCommand) -> Result<(), String> {
        self.effects.push(c);
        Ok(())
    }
}
#[test]
fn r4_every_step_replays_after_lost_checkpoint() {
    for kind in [ScaleKind::Boot, ScaleKind::Split, ScaleKind::Merge] {
        let steps = match kind {
            ScaleKind::Boot => 2,
            ScaleKind::Split => 3,
            ScaleKind::Merge => 4,
        };
        for cut in 0..steps {
            let a = ScaleChild {
                name: "edge/a".into(),
                lo: 0,
                hi: None,
                sockets: Some(8),
            };
            let mut saved = ScaleState {
                next: 3,
                version: 1,
                ..ScaleState::default()
            };
            if kind == ScaleKind::Split {
                saved.children = vec![a.clone()];
            }
            if kind == ScaleKind::Merge {
                saved.version = 2;
                saved.children = vec![
                    ScaleChild {
                        hi: Some(1 << 63),
                        sockets: Some(0),
                        ..a.clone()
                    },
                    ScaleChild {
                        name: "edge/b".into(),
                        lo: 1 << 63,
                        hi: None,
                        sockets: Some(2),
                    },
                ];
            }
            let mut scale = Scaling::new(
                Fake {
                    saved,
                    ..Fake::default()
                },
                "edge/r",
                10,
            )
            .unwrap();
            let mut s = scale.io.saved.clone();
            assert!(scale.begin(&mut s, 60000).unwrap());
            for _ in 0..cut {
                scale.step(&mut s, 60000).unwrap();
            }
            scale.io.fail = true;
            assert!(scale.step(&mut s, 60000).is_err());
            let mut scale = Scaling::new(scale.io, "edge/r", 10).unwrap();
            let mut s = scale.state().unwrap();
            while s.op.is_some() {
                scale.step(&mut s, 60000).unwrap();
            }
            assert_eq!(scale.io.effects.len(), steps + 1);
            assert_eq!(scale.io.effects[cut], scale.io.effects[cut + 1]);
            assert_eq!(
                s.children.len(),
                if kind == ScaleKind::Split { 2 } else { 1 }
            );
            assert!(s.children.iter().all(|c| c.sockets.is_none()));
        }
    }
}

/// The tables of [`ScaleHost`], which fail at one statement of a save.
struct Tables {
    db: super::super::core::tests::Db,
    fail_at: Option<&'static str>,
}
impl super::super::Store for Tables {
    fn exec(&mut self, sql: &str, p: &[crate::Value], durable: bool) -> Result<(), String> {
        if self.fail_at.is_some_and(|start| sql.starts_with(start)) {
            return Err("crash".into());
        }
        assert_eq!(durable, sql == "COMMIT", "{sql}");
        self.db.exec(sql, p, durable)
    }
    fn query(&self, sql: &str, p: &[crate::Value]) -> Result<Vec<Vec<crate::Value>>, String> {
        self.db.query(sql, p)
    }
    fn flush(&mut self) -> Result<(), String> {
        Ok(())
    }
}
impl ScaleIo for Tables {
    fn load(&self) -> Result<ScaleState, String> {
        let bytes = |sql| -> Result<Option<Vec<u8>>, String> {
            let rows = super::super::Store::query(self, sql, &[])?;
            Ok(rows.first().map(|r| r[0].as_bytes().unwrap().to_vec()))
        };
        let state = bytes("SELECT data FROM wasmkeep_room_scale")?;
        let op = bytes("SELECT args FROM wasmkeep_room_ops")?;
        let mut state = state.map_or(Ok(ScaleState::default()), |b| decode_state(&b))?;
        state.op = op.map(|b| decode_op(&b)).transpose()?;
        Ok(state)
    }
    fn save(&mut self, s: &ScaleState) -> Result<(), String> {
        write(self, s, false)
    }
    fn execute(&mut self, _: ScaleCommand) -> Result<(), String> {
        Ok(())
    }
}
/// The group and the change under way are one: a save that fails at any statement leaves
/// both as they were, and the change goes on from there to its end.
#[test]
fn r4_the_group_and_its_change_are_saved_together_or_not() {
    for merge in [false, true] {
        for cut in 0..if merge { 4 } else { 3 } {
            for fail_at in [
                "INSERT INTO wasmkeep_room_scale",
                "DELETE FROM wasmkeep_room_ops",
                "INSERT INTO wasmkeep_room_ops",
                "COMMIT",
            ] {
                let last = cut + 1 == if merge { 4 } else { 3 };
                if last && fail_at.ends_with("INTO wasmkeep_room_ops") {
                    continue; // The last step leaves no change to save.
                }
                let what = format!("merge {merge}, step {cut}, {fail_at}");
                let child = |name: &str, lo, hi, sockets| ScaleChild {
                    name: name.into(),
                    lo,
                    hi,
                    sockets: Some(sockets),
                };
                let mut s = ScaleState {
                    next: 3,
                    version: 1,
                    children: if merge {
                        let half = 1 << 63;
                        vec![
                            child("edge/a", 0, Some(half), 0),
                            child("edge/b", half, None, 2),
                        ]
                    } else {
                        vec![child("edge/a", 0, None, 8)]
                    },
                    ..ScaleState::default()
                };
                let mut tables = Tables {
                    db: super::super::core::tests::Db::new(),
                    fail_at: None,
                };
                for t in &PATTERN.tables[..2] {
                    super::super::Store::exec(&mut tables, t.ddl, &[], false).unwrap();
                }
                let mut scale = Scaling::new(tables, "edge/r", 10).unwrap();
                assert!(scale.begin(&mut s, 60000).unwrap(), "{what}");
                for _ in 0..cut {
                    scale.step(&mut s, 60000).unwrap();
                }
                let before = format!("{:?}", scale.state().unwrap());
                scale.io.fail_at = Some(fail_at);
                assert_eq!(scale.step(&mut s, 60000), Err("crash".into()), "{what}");
                scale.io.fail_at = None;
                // As an instance that starts again reads it.
                let mut s = scale.state().unwrap();
                assert_eq!(format!("{s:?}"), before, "{what}");
                assert_eq!(s.op.as_ref().unwrap().step, cut, "{what}");
                while s.op.is_some() {
                    scale.step(&mut s, 60000).unwrap();
                }
                let s = scale.state().unwrap();
                assert!(s.op.is_none(), "{what}");
                assert_eq!(s.children.len(), if merge { 1 } else { 2 }, "{what}");
            }
        }
    }
}
