#![allow(clippy::unwrap_used, clippy::panic)] // test code

use super::super::{ScaleIo, ScaleOp, Scaling};
use super::*;
use crate::directory::State;
use std::collections::BTreeMap;

/// One line of `agree-vectors.txt`.
struct Case {
    name: String,
    state: ScaleState,
    map: Option<Map>,
    rule: Rule,
    children: Vec<ScaleChild>,
    end: Vec<ScaleChild>,
    changes: String,
}

fn sixteenth(s: &str) -> u64 {
    u64::from_str_radix(s, 16).unwrap() << 60
}
fn edges(s: &str) -> Vec<ScaleChild> {
    let edge = |s: &str| {
        let (name, range) = s.split_once(':').unwrap();
        let (lo, hi) = range.split_once('-').unwrap();
        ScaleChild {
            name: format!("edge/{name}"),
            lo: sixteenth(lo),
            hi: (!hi.is_empty()).then(|| sixteenth(hi)),
            sockets: None,
        }
    };
    s.split(' ').filter(|s| *s != "-").map(edge).collect()
}
fn list(s: &str) -> Map {
    let (version, s) = s.split_once(' ').unwrap();
    (version.parse().unwrap(), edges(s))
}
fn cases() -> Vec<Case> {
    let lines = crate::broadcast::core::tests::AGREE.lines();
    let case = |line: &str| {
        let f: Vec<_> = line.split(" ; ").collect();
        let [name, own, op, map, rule, children, end, changes] = f[..] else {
            panic!("{line}");
        };
        let (version, own) = list(own);
        let op = (op != "-").then(|| {
            let f: Vec<_> = op.splitn(3, ' ').collect();
            let mut two = edges(f[2]).into_iter();
            ScaleOp {
                relays: vec![],
                id: "edge/r.op7".into(),
                kind: match f[0] {
                    "split" => ScaleKind::Split,
                    _ => ScaleKind::Merge,
                },
                step: f[1].parse().unwrap(),
                a: two.next().unwrap(),
                b: two.next().unwrap(),
                expect: version,
                started: 0,
            }
        });
        Case {
            name: name.into(),
            state: ScaleState {
                children: own,
                version,
                next: 9,
                op,
                ..Default::default()
            },
            map: (map != "none").then(|| list(map)),
            rule: match rule {
                "same" => Rule::Same,
                "directory" => Rule::Directory,
                _ => Rule::Pusher,
            },
            children: edges(children),
            end: edges(end),
            changes: changes.into(),
        }
    };
    lines
        .filter(|l| !l.starts_with(['#', '@']))
        .map(case)
        .collect()
}

/// A group in memory. The actors are real where that is cheap: the directory is the
/// SDK's own state.
#[derive(Default)]
struct Group {
    directory: Option<State>,
    /// Range, whether it drains, and the number it was given under.
    edges: BTreeMap<String, (u64, Option<u64>, bool, u64)>,
    saved: ScaleState,
    number: u64,
    /// The highest number that an edge answered instead of taking a range.
    later: Option<u64>,
    back: bool,
    /// Edges may be there that no list names.
    unlisted: bool,
    said: Vec<String>,
    /// The call from which on none is answered.
    dies_at: Option<usize>,
    calls: usize,
}
impl Group {
    fn call(&mut self) -> Result<(), String> {
        self.calls += 1;
        match self.dies_at {
            Some(at) if self.calls > at => Err("dead".into()),
            _ => Ok(()),
        }
    }
}
impl ScaleIo for Group {
    fn load(&self) -> Result<ScaleState, String> {
        Ok(self.saved.clone())
    }
    fn save(&mut self, s: &ScaleState) -> Result<(), String> {
        self.call()?;
        // Whoever is in no list any more is gone by now.
        for name in self.edges.keys() {
            let map = self.directory.iter().flat_map(|d| &d.map.entries);
            let listed = s.children.iter().any(|c| c.name == *name)
                || map.into_iter().any(|e| e.target == *name);
            assert!(listed || self.unlisted, "{name} is left behind");
        }
        self.saved = s.clone();
        Ok(())
    }
    fn execute(&mut self, c: ScaleCommand) -> Result<(), String> {
        self.call()?;
        let nibble = |n: u64| format!("{:x}", n >> 60);
        let init = matches!(c, ScaleCommand::Init(_));
        match c {
            ScaleCommand::Range(c) | ScaleCommand::Init(c) => {
                let number = self.number;
                let has = self.edges.get(&c.name).map(|edge| edge.3);
                if let Some(has) = has.filter(|has| *has > number) {
                    self.later = self.later.max(Some(has));
                    return Err("a later range".into());
                }
                // The same `init` again.
                if !(init && has == Some(number)) {
                    self.edges.insert(c.name, (c.lo, c.hi, false, number));
                }
            }
            ScaleCommand::Drain(c) => {
                if let Some(edge) = self.edges.get_mut(&c.name) {
                    edge.2 = true;
                }
            }
            ScaleCommand::End(c, force) => {
                let edge = self.edges.remove(&c.name);
                assert!(force && edge.is_none_or(|edge| edge.2), "{}", c.name);
            }
            ScaleCommand::Create(c) => {
                let made = State::create("pusher", &c.name, &[]).unwrap();
                self.directory.get_or_insert(made);
                self.said.push(format!("create {}", &c.name[5..]));
            }
            ScaleCommand::Change(change) => {
                self.said.push(match &change {
                    Change::Split { lo, at, target, .. } => {
                        format!("split {} {} {}", nibble(*lo), nibble(*at), &target[5..])
                    }
                    Change::Merge { lo, keep, .. } => {
                        format!("merge {} {keep:?}", nibble(*lo)).to_lowercase()
                    }
                });
                let map = self.directory.as_ref().unwrap();
                let made = map.change("pusher", &change).map_err(|e| e.to_string())?;
                assert_ne!(Some(&made), self.directory.as_ref(), "an id comes twice");
                self.directory = Some(made);
            }
            ScaleCommand::RelayInit(_) | ScaleCommand::RelayEnd(_) => {}
        }
        Ok(())
    }
    fn map(&self) -> Result<Option<Map>, String> {
        let child = |e: &crate::directory::Entry| ScaleChild {
            name: e.target.clone(),
            lo: e.lo,
            hi: e.hi,
            sockets: None,
        };
        let map = |s: &State| (s.map.version, s.map.entries.iter().map(child).collect());
        Ok(self.directory.as_ref().map(map))
    }
    fn settled(&mut self) -> Result<(), String> {
        self.call()?;
        self.back = false;
        Ok(())
    }
    fn counts_from(&mut self, next: u64) {
        self.number = next;
    }
    fn later(&mut self) -> Option<u64> {
        self.later.take()
    }
}

/// The group of `case`: each edge that somebody names is there, as the pusher has it.
fn group(case: &Case) -> Group {
    let mut g = Group {
        saved: case.state.clone(),
        ..Default::default()
    };
    if let Some((version, entries)) = &case.map {
        let mut state = State::create("pusher", "edge/a", &[]).unwrap();
        state.map.version = *version;
        state.map.entries = entries
            .iter()
            .map(|e| crate::directory::Entry {
                lo: e.lo,
                hi: e.hi,
                target: e.name.clone(),
                version: 1,
                meta: vec![],
            })
            .collect();
        g.directory = Some(state);
    }
    for c in &case.state.children {
        g.edges.insert(c.name.clone(), (c.lo, c.hi, false, 1));
    }
    g
}

/// Works until the group agrees: as the pusher's alarm does, by one instance.
fn agrees(g: Group, back: bool, now: u64) -> (Group, bool) {
    let mut scale = Scaling::new(g, "edge/r", 10).unwrap();
    let mut a = Agreeing::default();
    if back {
        a.is_back();
    }
    let mut s = scale.state().unwrap();
    for _ in 0..1000 {
        match scale.agree(&mut a, &mut s, now, &[]) {
            Ok(true) if a.goes_on() => {}
            Ok(_) => return (scale.io, true),
            Err(_) => return (scale.io, false),
        }
    }
    panic!("it never ends");
}

fn is_whole(g: &Group, case: &Case) {
    let name = &case.name;
    let map = g.map().unwrap().unwrap();
    assert_eq!(map.1, case.children, "{name}: the directory");
    assert_eq!(g.saved.children, case.children, "{name}: the pusher");
    assert_eq!(g.saved.version, map.0, "{name}: the version");
    assert!(g.saved.op.is_none(), "{name}");
    let there: Vec<_> = g.edges.iter().map(|(n, e)| (n, e.0, e.1, e.2)).collect();
    let mut want: Vec<_> = case
        .children
        .iter()
        .map(|c| (&c.name, c.lo, c.hi, false))
        .collect();
    want.sort();
    assert_eq!(there, want, "{name}: the edges");
}

#[test]
fn whose_list_holds_and_what_becomes_of_the_other() {
    for case in cases() {
        let plan = plan(&case.state, case.map.as_ref()).unwrap();
        assert_eq!(plan.rule, case.rule, "{}", case.name);
        assert_eq!(plan.children, case.children, "{}", case.name);
        assert_eq!(plan.end, case.end, "{}", case.name);
        let (g, done) = agrees(group(&case), true, 1_000_000);
        assert!(done, "{}", case.name);
        is_whole(&g, &case);
        let said = g.said.join(", ");
        let want = if case.changes == "-" {
            ""
        } else {
            &case.changes
        };
        assert_eq!(said, want, "{}", case.name);
        // Past the clock: no name and no number comes again.
        assert!(
            g.saved.next >= crate::life::clock(1_000_000),
            "{}",
            case.name
        );
    }
}

/// The pusher dies at each call in turn, and another instance goes on: with the group as
/// it is then, it comes to the same end.
#[test]
fn a_pass_that_was_cut_anywhere_is_made_good() {
    for case in cases() {
        for at in 0.. {
            let mut g = group(&case);
            g.dies_at = Some(at);
            let (mut g, done) = agrees(g, true, 1_000_000);
            if done {
                break;
            }
            g.dies_at = None;
            let (g, done) = agrees(g, true, 2_000_000);
            assert!(done, "{} at {at}", case.name);
            // A directory that came forward half way may have the higher version by then.
            // It holds, and the group agrees all the same.
            let map = g.map().unwrap().unwrap();
            let same = map.1 == case.children;
            assert!(same || case.rule == Rule::Pusher, "{} at {at}", case.name);
            let end = Case {
                children: map.1,
                name: format!("{} at {at}", case.name),
                state: ScaleState::default(),
                map: None,
                rule: case.rule,
                end: vec![],
                changes: String::new(),
            };
            is_whole(&g, &end);
        }
    }
}

/// Nothing is asked of a group that agrees but its map; and after a refusal, the edge
/// that refused gets its range again.
#[test]
fn a_group_that_agrees_costs_one_look() {
    let case = &cases()[0];
    let (g, done) = agrees(group(case), false, 1_000_000);
    assert!(done);
    assert_eq!((g.calls, g.saved.next), (0, 9));
    let mut scale = Scaling::new(g, "edge/r", 10).unwrap();
    scale
        .io
        .edges
        .insert("edge/b".into(), (0, Some(1), false, 1));
    let mut s = scale.state().unwrap();
    let told = ["edge/b".to_owned()];
    let mut a = Agreeing::default();
    assert_eq!(scale.agree(&mut a, &mut s, 1_000_000, &told), Ok(true));
    assert!(!a.goes_on());
    is_whole(&scale.io, case);
    assert_eq!(scale.io.saved.next, 9, "nothing new was named");
}

/// Above 16 edges a relay layer comes with the list, and goes with it.
#[test]
fn the_relays_follow_the_list() {
    let many = |n: u64| -> Vec<ScaleChild> {
        (0..n)
            .map(|i| ScaleChild {
                name: format!("edge/e{i}"),
                lo: i << 58,
                hi: (i + 1 < n).then(|| (i + 1) << 58),
                sockets: None,
            })
            .collect()
    };
    let names = |rs: &[Relay]| -> Vec<String> { rs.iter().flat_map(|r| r.edges.clone()).collect() };
    for (own, found) in [(1, 40), (40, 3)] {
        let mut case = Case {
            name: format!("{own} edges, {found} in the directory"),
            state: ScaleState {
                children: many(own),
                version: 1,
                next: 9,
                ..Default::default()
            },
            map: Some((50, many(found))),
            rule: Rule::Directory,
            children: many(found),
            end: vec![],
            changes: "-".into(),
        };
        let listed = many(own).into_iter().map(|c| c.name).collect();
        let mut next = 5;
        case.state.relays = relays(listed, &[], "relay/r", &mut next).unwrap();
        let (g, done) = agrees(group(&case), true, 1_000_000);
        assert!(done);
        is_whole(&g, &case);
        let relays = &g.saved.relays;
        assert_eq!(relays.len(), if found > 16 { 3 } else { 0 });
        assert!(relays.iter().all(|r| r.edges.len() <= 16));
        assert_eq!(names(relays).len(), if found > 16 { 40 } else { 0 });
    }
}

#[test]
fn when_it_looks() {
    let s = ScaleState {
        children: edges("a:0-"),
        split: Some(100_000),
        ..Default::default()
    };
    let minute = |n: u64| n * 60_000;
    let looks =
        |a: &mut Agreeing, now: u64, empty: bool, told: bool| a.is_due(&s, now, empty, told);
    // The first round of an instance: in one minute of ten, or if the room was empty.
    let first = |now, empty| looks(&mut Agreeing::default(), now, empty, false);
    assert!(first(minute(20), false) && !first(minute(21), false) && first(minute(21), true));
    let mut a = Agreeing::default();
    assert!(!looks(&mut a, minute(21), false, false));
    assert!(!looks(&mut a, minute(30), true, false));
    assert!(looks(&mut a, minute(31), false, false), "ten minutes on");
    assert!(
        !looks(&mut a, minute(31) + 29_000, false, true),
        "just looked"
    );
    assert!(
        looks(&mut a, minute(31) + 30_000, false, true),
        "an edge refused somebody"
    );
    // Just after a split the old edge refuses who was looked up before.
    assert!(!looks(&mut Agreeing::default(), 104_999, false, true));
    assert!(looks(&mut Agreeing::default(), 105_000, false, true));
    a.due();
    assert!(looks(&mut a, minute(31) + 31_000, false, false));
}

/// An edge that ignores a range says so, and the pusher goes on from above its number: in
/// whichever order the two came to that. Without a word the edge would keep a wrong range
/// for good.
#[test]
fn an_edge_with_a_later_number_gets_its_range_all_the_same() {
    let lines = crate::broadcast::core::tests::AGREE.lines();
    let mut seen = 0;
    for line in lines.filter_map(|l| l.strip_prefix('@')) {
        let f: Vec<_> = line.split(" ; ").collect();
        let [name, own, map, next, has, clock] = f[..] else {
            panic!("{line}");
        };
        let number = |s: &str| s.parse::<u64>().unwrap();
        let (version, children) = list(own);
        let (next, has, clock) = (number(next), number(has), number(clock));
        let case = Case {
            name: name.into(),
            state: ScaleState {
                children,
                version,
                next,
                ..Default::default()
            },
            map: (map != "none").then(|| list(map)),
            rule: Rule::Same,
            children: vec![],
            end: vec![],
            changes: String::new(),
        };
        let mut g = group(&case);
        // Those of the directory; or, of a group that is gone, the first that a new pusher
        // names.
        let listed = case.map.iter().flat_map(|m| &m.1);
        let mut left: Vec<_> = listed.map(|c| c.name.clone()).collect();
        if left.is_empty() {
            left.push("edge/r.e1".into());
            g.unlisted = true;
        }
        for name in left {
            g.edges.insert(name, (0, Some(1), false, has));
        }
        let g = works(g, clock);
        let whole = Case {
            children: g.saved.children.clone(),
            ..case
        };
        assert!(!whole.children.is_empty(), "{name}");
        is_whole(&g, &whole);
        assert!(g.saved.next > has, "{name}: {}", g.saved.next);
        seen += 1;
    }
    assert_eq!(seen, 4);
}

/// Works as the pusher's alarm does until there is nothing to do: it looks first, boots if
/// there is nothing, and looks again when an edge refuses somebody.
fn works(g: Group, clock: u64) -> Group {
    let mut scale = Scaling::new(g, "edge/r", 10).unwrap();
    let mut a = Agreeing::default();
    a.due();
    for _ in 0..100 {
        let mut s = scale.state().unwrap();
        scale.io.counts_from(s.next);
        let wrong = |c: &&ScaleChild| {
            let edge = &scale.io.edges[&c.name];
            (edge.0, edge.1) != (c.lo, c.hi)
        };
        let told = s.children.iter().filter(wrong);
        let told: Vec<_> = told.map(|c| c.name.clone()).collect();
        let looks = a.due || a.goes_on() || (s.op.is_none() && !told.is_empty());
        if looks && scale.agree(&mut a, &mut s, clock, &told).unwrap() {
            continue;
        }
        if !scale.begin(&mut s, clock).unwrap() {
            return scale.io;
        }
        scale.io.counts_from(s.next);
        if scale.step(&mut s, clock).is_err() {
            assert!(scale.goes_above(&mut s, clock).unwrap());
        }
    }
    panic!("it never ends: {:?}", scale.io.edges);
}
