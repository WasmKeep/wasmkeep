use super::*;
use crate::directory::Entry;
use std::collections::{BTreeMap, VecDeque};

fn lines(s: &str) -> impl Iterator<Item = &str> {
    s.lines().filter(|s| !s.is_empty() && !s.starts_with('#'))
}
fn hex_point(s: &str) -> u64 {
    u64::from_str_radix(s, 16).unwrap()
}
fn parse_ranges(s: &str) -> Vec<Range> {
    if s == "-" {
        return vec![];
    }
    s.split(';')
        .map(|r| {
            let p: Vec<_> = r.split(',').collect();
            // `held`: serving, but not yet in the bucket (a reopening).
            Range {
                lo: hex_point(p[0]),
                hi: (p[1] != "max").then(|| hex_point(p[1])),
                state: State::parse(p[2]).unwrap_or(State::Serving),
                version: 1,
                held: p[2] == "held",
            }
        })
        .collect()
}
fn answer_text(a: Answer) -> String {
    match a {
        Answer::Serve => "serve".into(),
        Answer::Moved(v) => format!("moved {v}"),
        Answer::Closed(ms) => format!("closed {ms}"),
    }
}

#[test]
fn check_vectors() {
    let mut seen = 0;
    for line in lines(include_str!("check-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let ranges = parse_ranges(p[0]);
        let answer = check(&ranges, p[1].parse().unwrap(), hex_point(p[2]));
        assert_eq!(answer_text(answer), p[3], "{line}");
        seen += 1;
    }
    assert!(seen >= 15);
}

/// Builds the map `setup(n)` builds by applying its cuts as directory splits.
fn shape_map(names: &Names, n: u64) -> Map {
    let mut map = Map {
        version: 1,
        entries: vec![Entry {
            lo: 0,
            hi: None,
            target: names.shard(0),
            version: 1,
            meta: vec![],
        }],
    };
    for cut in shape_cuts(n).unwrap() {
        let i = map.entries.iter().position(|e| e.lo == cut.lo).unwrap();
        let hi = map.entries[i].hi;
        map.version += 1;
        map.entries[i].hi = Some(cut.at);
        map.entries[i].version = map.version;
        map.entries.insert(
            i + 1,
            Entry {
                lo: cut.at,
                hi,
                target: names.shard(cut.shard),
                version: map.version,
                meta: vec![],
            },
        );
    }
    map
}

#[test]
fn shape_vectors() {
    let names = Names::new("kv", "users");
    let mut routes = 0;
    for line in lines(include_str!("shape-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        match p[0] {
            "shape" => {
                let n: u64 = p[1].parse().unwrap();
                let cuts = shape_cuts(n)
                    .unwrap()
                    .iter()
                    .map(|c| format!("{:016x},{:016x},{}", c.lo, c.at, c.shard))
                    .collect::<Vec<_>>()
                    .join(";");
                assert_eq!(cuts, p[2], "cuts of {n}");
                let map = shape_map(&names, n);
                let entries = map
                    .entries
                    .iter()
                    .map(|e| format!("{:016x}:{}", e.lo, names.shard_number(&e.target).unwrap()))
                    .collect::<Vec<_>>()
                    .join(";");
                assert_eq!(entries, p[3], "entries of {n}");
            }
            "route" => {
                let point = directory::point(&wire::unhex(p[1]).unwrap());
                let n: u64 = p[2].parse().unwrap();
                let want: u64 = p[3].parse().unwrap();
                assert_eq!(shape_shard(n, point).unwrap(), want, "{line}");
                routes += 1;
            }
            _ => panic!("bad vector {line}"),
        }
    }
    assert!(routes >= 20);
}

#[test]
fn shape_route_agrees_with_the_map_it_names() {
    let names = Names::new("kv", "m");
    let mut points = vec![0, 1, u64::MAX, 1 << 63, (1 << 63) - 1];
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    for _ in 0..400 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        points.push(x);
    }
    for n in (1..=130).chain([255, 256, 257, 1000, 4095, 4096]) {
        let map = shape_map(&names, n);
        assert_eq!(map.entries.len() as u64, n);
        // Every cut boundary and its neighbours, plus the random points.
        let mut ps = points.clone();
        for e in &map.entries {
            ps.extend([e.lo, e.lo.wrapping_sub(1)]);
        }
        for p in ps {
            let want = names.shard_number(&map.lookup(p).unwrap().target).unwrap();
            assert_eq!(shape_shard(n, p).unwrap(), want, "n={n} p={p:016x}");
        }
    }
    assert!(shape_shard(0, 0).is_err());
    assert!(shape_shard(MAX_SHAPE + 1, 0).is_err());
    assert!(shape_cuts(0).is_err());
}

#[test]
fn shape_cuts_follow_the_tree_rule() {
    // ADR 0047's setup splits by the same rule: the cuts must agree.
    let c = crate::aggregate::Config::new();
    for n in [1u64, 2, 3, 8, 70, 300] {
        let mut map = Map {
            version: 1,
            entries: vec![Entry {
                lo: 0,
                hi: None,
                target: "leaf/t.0".into(),
                version: 1,
                meta: vec![],
            }],
        };
        let mut tree = Vec::new();
        while (map.entries.len() as u64) < n {
            let Ok(directory::Change::Split { lo, at, .. }) =
                crate::aggregate::core_split_for_tests(&c, "t", &map)
            else {
                panic!("not a split")
            };
            let i = map.entries.iter().position(|e| e.lo == lo).unwrap();
            let hi = map.entries[i].hi;
            map.entries[i].hi = Some(at);
            let shard = map.entries.len() as u64;
            map.entries.insert(
                i + 1,
                Entry {
                    lo: at,
                    hi,
                    target: format!("leaf/t.{shard}"),
                    version: 1,
                    meta: vec![],
                },
            );
            map.version += 1;
            tree.push(Cut { lo, at, shard });
        }
        assert_eq!(shape_cuts(n).unwrap(), tree, "n={n}");
    }
}

#[test]
fn coverage_once() {
    assert!(covers_once(&[(0, None)]));
    assert!(covers_once(&[(1 << 63, None), (0, Some(1 << 63))]));
    assert!(!covers_once(&[]));
    assert!(!covers_once(&[(0, Some(1 << 63))]), "a hole at the top");
    assert!(!covers_once(&[(1, None)]), "a hole at the bottom");
    assert!(
        !covers_once(&[(0, Some(10)), (20, None)]),
        "a hole in between"
    );
    assert!(
        !covers_once(&[(0, None), (1 << 63, None)]),
        "an overlap: the change was under way"
    );
    assert!(!covers_once(&[(0, Some(10)), (5, None)]));
    assert!(!covers_once(&[(0, None), (0, None)]));
}

#[test]
fn refusals_round_trip_and_a_conflict_is_not_one() {
    for a in [Answer::Moved(0), Answer::Moved(7), Answer::Closed(50)] {
        let (status, body) = refusal(a).unwrap();
        assert_eq!(parse_refusal(status, &body), Some((a, None)));
    }
    assert_eq!(refusal(Answer::Serve), None);
    // A key-value conflict, or a host's own 503, is not a shard's refusal.
    assert_eq!(parse_refusal(409, b"conflict\n"), None);
    assert_eq!(parse_refusal(503, b"unavailable"), None);
    let (_, moved) = refusal(Answer::Moved(3)).unwrap();
    assert_eq!(
        parse_refusal(503, &moved),
        None,
        "status and tag must agree"
    );
    let (_, closed) = refusal(Answer::Closed(3)).unwrap();
    assert_eq!(parse_refusal(409, &closed), None);
    // A later version's byte after the fields is ignored (wire-vectors.txt,
    // rule 1): still the refusal, with no hint.
    let mut long = moved.clone();
    long.push(0);
    assert_eq!(parse_refusal(409, &long), Some((Answer::Moved(3), None)));
    // The hint is written only when asked for, and only in a moved.
    assert_eq!(
        refusal_with(Answer::Moved(3), None),
        refusal(Answer::Moved(3))
    );
    assert_eq!(
        refusal_with(Answer::Closed(3), Some("kv/users.2")),
        refusal(Answer::Closed(3))
    );
    let (status, hinted) = refusal_with(Answer::Moved(3), Some("kv/users.2")).unwrap();
    assert_eq!(
        parse_refusal(status, &hinted),
        Some((Answer::Moved(3), Some("kv/users.2".into())))
    );
}

#[test]
fn names_and_roles() {
    let n = Names::new("kv", "users");
    assert_eq!(n.shard(3), "kv/users.3");
    assert_eq!(n.keeper(), "kv/users");
    assert_eq!(n.directory(), "directory/shard:users");
    assert_eq!(
        n.clone().with_directory_class("dir").directory(),
        "dir/shard:users"
    );
    assert_eq!(n.shard_number("kv/users.12"), Some(12));
    for bad in [
        "kv/users",
        "kv/users.",
        "kv/users.01",
        "kv/users.-1",
        "kv/users.1x",
        "kv/other.1",
        "kvx/users.1",
        "other/users.1",
        "kv/users.9223372036854775808",
    ] {
        assert_eq!(n.shard_number(bad), None, "{bad}");
    }
    assert!(n.validate().is_ok());
    for (class, map) in [
        ("kv", ""),
        ("kv", "Users"),
        ("kv", "a.b"),
        ("", "m"),
        ("a/b", "m"),
    ] {
        assert!(Names::new(class, map).validate().is_err(), "{class} {map}");
    }
    assert!(Names::new("kv", &"m".repeat(48)).validate().is_ok());
    assert!(Names::new("kv", &"m".repeat(49)).validate().is_err());
    assert_eq!(
        Role::parse("users.0").unwrap(),
        Role::Shard {
            map: "users".into(),
            number: 0
        }
    );
    assert_eq!(
        Role::parse("users").unwrap(),
        Role::Keeper {
            map: "users".into()
        }
    );
    for bad in ["users.", "users.01", "Users.1", ".1", "", "a.b.c"] {
        assert!(Role::parse(bad).is_err(), "{bad}");
    }
}

/// A scripted [`Io`]: a clock that only moves when slept, and a directory
/// that answers from a list of maps (the last one repeats).
#[derive(Debug, Default)]
struct Fake {
    now: u64,
    slept: Vec<u64>,
    maps: VecDeque<Map>,
    lookups: u64,
    entries: u64,
}
impl Fake {
    fn map(&mut self) -> Map {
        if self.maps.len() > 1 {
            self.maps.pop_front().unwrap()
        } else {
            self.maps[0].clone()
        }
    }
}
impl Io for Fake {
    fn now_ms(&mut self) -> u64 {
        self.now
    }
    fn sleep_ms(&mut self, ms: u64) {
        self.slept.push(ms);
        self.now += ms;
    }
    fn random(&mut self) -> u64 {
        0
    }
    fn lookup(&mut self, point: u64) -> Result<(Entry, u64), directory::Error> {
        self.lookups += 1;
        let m = self.map();
        Ok((m.lookup(point).unwrap().clone(), m.version))
    }
    fn entries(&mut self) -> Result<Map, directory::Error> {
        self.entries += 1;
        Ok(self.map())
    }
}
fn one_entry(names: &Names, shard: u64, version: u64) -> Map {
    Map {
        version,
        entries: vec![Entry {
            lo: 0,
            hi: None,
            target: names.shard(shard),
            version,
            meta: vec![],
        }],
    }
}
type Script = VecDeque<(String, Reply<u32>)>;
fn run(
    route: Route,
    io: &mut Fake,
    point: u64,
    script: Vec<(&str, Reply<u32>)>,
) -> (Result<u32, Failure<String>>, Vec<String>) {
    let names = Names::new("kv", "users");
    let mut snapshot = match &route {
        Route::Snapshot(m) => Some(m.clone()),
        _ => None,
    };
    let mut script: Script = script.into_iter().map(|(t, r)| (t.into(), r)).collect();
    let mut called = Vec::new();
    let result = routed(&names, &route, &mut snapshot, point, 1000, io, |target| {
        called.push(target.to_owned());
        match script.pop_front() {
            Some((want, reply)) => {
                assert_eq!(target, want);
                Ok(reply)
            }
            None => Ok(Reply::Refused(Answer::Closed(50), None)),
        }
    });
    (result, called)
}

#[test]
fn shape_route_is_one_call_when_right() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    let p = u64::MAX;
    let (r, called) = run(
        Route::Shape(8),
        &mut io,
        p,
        vec![("kv/users.7", Reply::Served(1))],
    );
    assert_eq!(r.unwrap(), 1);
    assert_eq!(called, ["kv/users.7"]);
    assert_eq!((io.lookups, io.entries), (0, 0));
}

#[test]
fn shape_route_on_a_miss_looks_up_then_retries_at_once() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    let (r, called) = run(
        Route::Shape(8),
        &mut io,
        u64::MAX,
        vec![
            ("kv/users.7", Reply::Refused(Answer::Moved(0), None)),
            ("kv/users.0", Reply::Served(2)),
        ],
    );
    assert_eq!(r.unwrap(), 2);
    assert_eq!(called.len(), 2, "three calls: shard, lookup, shard");
    assert_eq!(io.lookups, 1);
    assert!(io.slept.is_empty(), "a moved goes to the map at once");
}

#[test]
fn a_moved_at_or_below_the_held_version_counts_as_closed() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 5)].into(),
        ..Fake::default()
    };
    // The snapshot is at version 5; the shard says moved at 4: not a stale
    // map, so the caller waits instead of rereading at once.
    let (r, _) = run(
        Route::Snapshot(one_entry(&names, 0, 5)),
        &mut io,
        1,
        vec![
            ("kv/users.0", Reply::Refused(Answer::Moved(4), None)),
            ("kv/users.0", Reply::Served(3)),
        ],
    );
    assert_eq!(r.unwrap(), 3);
    assert_eq!(io.slept.len(), 1);
    assert_eq!(io.entries, 1, "one read per wait");
}

#[test]
fn snapshot_route_refreshes_its_copy_on_a_miss() {
    let names = Names::new("kv", "users");
    let old = one_entry(&names, 0, 1);
    let mut io = Fake {
        maps: [one_entry(&names, 3, 4)].into(),
        ..Fake::default()
    };
    let mut snapshot = Some(old.clone());
    let route = Route::Snapshot(old);
    let r: Result<u32, Failure<String>> =
        routed(&names, &route, &mut snapshot, 9, 1000, &mut io, |t| {
            Ok(if t == "kv/users.3" {
                Reply::Served(4)
            } else {
                Reply::Refused(Answer::Moved(4), None)
            })
        });
    assert_eq!(r.unwrap(), 4);
    assert_eq!(snapshot.unwrap().version, 4, "the copy is replaced");
    assert_eq!(io.entries, 1);
}

#[test]
fn closed_is_waited_out_with_a_growing_wait_then_reported() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    let (r, called) = run(Route::Shape(1), &mut io, 1, vec![]);
    assert!(matches!(r, Err(Failure::Shard(Error::Closed))));
    // 50 doubling to 800 (half plus jitter, at least the shard's 50 ms),
    // cut at the 1,000 ms deadline.
    assert_eq!(io.slept[..4], [50, 50, 100, 200]);
    assert!(io.slept.iter().all(|s| *s <= 800));
    assert_eq!(io.slept.iter().sum::<u64>(), 1000);
    // No attempt after the last wait, which reached the deadline.
    assert_eq!(called.len(), io.slept.len());
    assert_eq!(io.lookups, io.slept.len() as u64, "one read per wait");
}

#[test]
fn repeated_moved_never_spins_without_waiting() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    let names2 = names.clone();
    let mut snapshot = None;
    let mut calls = 0;
    let r: Result<u32, Failure<String>> = routed(
        &names2,
        &Route::Shape(4),
        &mut snapshot,
        u64::MAX,
        1000,
        &mut io,
        |_| {
            calls += 1;
            // A shard that keeps claiming a newer map than the directory's.
            Ok(Reply::Refused(Answer::Moved(99), None))
        },
    );
    assert!(matches!(r, Err(Failure::Shard(Error::Closed))));
    // At most one immediate reread between two waits.
    assert!(calls <= 2 * io.slept.len() + 2, "{calls} {:?}", io.slept);
}

#[test]
fn directory_route_looks_up_first_and_waits_on_a_miss() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 2, 3)].into(),
        ..Fake::default()
    };
    let (r, called) = run(
        Route::Directory,
        &mut io,
        5,
        vec![
            ("kv/users.2", Reply::Refused(Answer::Moved(7), None)),
            ("kv/users.2", Reply::Served(9)),
        ],
    );
    assert_eq!(r.unwrap(), 9);
    assert_eq!(called.len(), 2);
    assert_eq!(io.lookups, 2);
    assert_eq!(io.slept.len(), 1, "the same again after a wait");
}

#[test]
fn an_attempt_error_is_never_retried() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    let mut calls = 0;
    let r: Result<u32, Failure<&str>> = routed(
        &names,
        &Route::Shape(1),
        &mut None,
        0,
        1000,
        &mut io,
        |_| {
            calls += 1;
            Err("timed out")
        },
    );
    assert!(matches!(r, Err(Failure::Attempt("timed out"))));
    assert_eq!(calls, 1);
}

#[test]
fn a_map_naming_another_class_or_map_is_refused() {
    let foreign = Map {
        version: 2,
        entries: vec![Entry {
            lo: 0,
            hi: None,
            target: "kv/orders.0".into(),
            version: 2,
            meta: vec![],
        }],
    };
    let mut io = Fake {
        maps: [foreign.clone()].into(),
        ..Fake::default()
    };
    let (r, called) = run(Route::Snapshot(foreign), &mut io, 0, vec![]);
    assert!(matches!(r, Err(Failure::Shard(Error::Invalid(_)))));
    assert!(called.is_empty());
    let (r, _) = run(Route::Directory, &mut io, 0, vec![]);
    assert!(matches!(r, Err(Failure::Shard(Error::Invalid(_)))));
}

fn cursor_text(s: &str) -> Vec<u8> {
    match s {
        "-" | "start" => vec![],
        "walked" => WALKED.to_vec(),
        "walk" => vec![1, 0, 0, 0, 0, 0, 0, 0, 9, b'k'],
        hex => wire::unhex(hex).unwrap(),
    }
}

#[test]
fn page_vectors() {
    let (mut seen, mut rounds) = (0, 0);
    for line in lines(include_str!("page-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let older = p.len() > 6
            && older_round(
                p[6].parse().unwrap(),
                (p[7] != "-").then(|| p[7].parse().unwrap()),
            );
        let d = if older {
            PageDecision::Refuse
        } else {
            page_decision(
                p[0].parse().unwrap(),
                &cursor_text(p[1]),
                p[2] == "1",
                p[3].parse().unwrap(),
                &cursor_text(p[4]),
            )
        };
        assert_eq!(format!("{d:?}").to_lowercase(), p[5], "{line}");
        seen += 1;
        rounds += usize::from(p.len() > 6);
    }
    assert!(seen >= 12 && rounds >= 8);
}

/// #686: the round after the fields of 0.16, on a page and on the
/// target's answer. A body without it is a 0.16 peer's; a round of 0, or a
/// last page whose round is not its seal's, is invalid.
#[test]
fn a_page_and_its_answer_carry_the_round_after_the_fields_of_016() {
    let page = Page {
        op: 3,
        lo: 1 << 63,
        hi: None,
        seq: 4,
        id: vec![7; 16],
        after: WALKED.to_vec(),
        end: WALKED.to_vec(),
        last: 0,
        seal: Vec::new(),
        rows: Vec::new(),
        absent: vec![b"k".to_vec()],
        round: Some(2),
        prev: None,
    };
    let body = page.encode();
    assert_eq!(Page::decode(&body).unwrap(), page);
    // From 0.18 the id of the page before it, after the round.
    for prev in [vec![], vec![9; 16]] {
        let named = Page {
            prev: Some(prev.clone()),
            ..page.clone()
        };
        let mut w = Writer::default();
        w.bytes(&prev);
        assert_eq!(named.encode(), [&body[..], &w.finish()].concat());
        assert_eq!(Page::decode(&named.encode()).unwrap(), named);
    }
    let old = Page {
        round: None,
        ..page.clone()
    };
    assert_eq!(&body[..body.len() - 8], old.encode().as_slice());
    assert_eq!(Page::decode(&old.encode()).unwrap(), old);
    for bad in [
        Page {
            round: Some(0),
            ..page.clone()
        },
        Page {
            last: 1,
            ..page.clone()
        },
    ] {
        assert!(Page::decode(&bad.encode()).is_err(), "{bad:?}");
    }
    let last = Page {
        last: 2,
        ..page.clone()
    };
    assert_eq!(Page::decode(&last.encode()).unwrap(), last);
    let p = Progress {
        decision: PageDecision::Refuse,
        have: 9,
        cursor: WALKED.to_vec(),
        last_id: vec![1; 16],
        sealed: 0,
        round: Some(5),
    };
    assert_eq!(Progress::decode(&p.encode()).unwrap(), p);
    let old = Progress {
        round: None,
        ..p.clone()
    };
    assert_eq!(Progress::decode(&old.encode()).unwrap(), old);
}

#[test]
fn step_vectors() {
    let opt = |s: &str| (s != "-").then(|| s.parse::<u64>().unwrap());
    let (mut seen, mut gaps) = (0, 0);
    for line in lines(include_str!("step-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        if p[0] == "gap" {
            let t: Vec<u64> = p[1].split(',').map(|n| n.parse().unwrap()).collect();
            assert_eq!(page_gap(t[0], t[1]), p[2].parse::<u64>().unwrap(), "{line}");
            gaps += 1;
            continue;
        }
        let f: Vec<_> = p[0].split(',').collect();
        let row = ChangeRow {
            copy: CopyMark::default(),
            side: Side::Source,
            op: Some(1),
            request: vec![0; 16],
            kind: Some(Kind::Split { at: 1 << 63 }),
            entry: 0,
            lo: 1 << 63,
            hi: None,
            peer: Some("kv/m.1".into()),
            step: Step::parse(f[0]).unwrap(),
            round: f[1].parse().unwrap(),
            sealed: f[2].parse().unwrap(),
            have: opt(f[3]),
            cursor: cursor_text(f[4]),
            last_id: vec![],
            cancel: f[5] == "1",
            walked: opt(f[6]),
            closed_at: opt(f[7]),
            fence_after: f[8].parse().unwrap(),
            fence_wait: 0,
            retry_at: f[9].parse().unwrap(),
            backoff: 0,
            version: Some(2),
            reopenings: 0,
            pages: 0,
            started: 0,
            closed_ms: 0,
        };
        let facts: Vec<_> = p[2].split(',').collect();
        let a = next_action(
            &row,
            p[1].parse().unwrap(),
            &node::Config::default(),
            facts[0] == "1",
            facts[1] == "1",
        );
        assert_eq!(a.as_str(), p[3], "{line}");
        seen += 1;
    }
    assert!(seen >= 20 && gaps >= 6);
}

#[test]
fn retries_double_to_their_bound() {
    let mut row = ChangeRow {
        copy: CopyMark::default(),
        side: Side::Source,
        op: Some(1),
        request: vec![],
        kind: None,
        entry: 0,
        lo: 0,
        hi: None,
        peer: None,
        step: Step::Copying,
        round: 1,
        have: None,
        cursor: vec![],
        last_id: vec![],
        sealed: 0,
        walked: None,
        closed_at: None,
        fence_after: 0,
        fence_wait: 0,
        retry_at: 0,
        backoff: 0,
        version: None,
        cancel: false,
        reopenings: 0,
        pages: 0,
        started: 0,
        closed_ms: 0,
    };
    let mut seen = Vec::new();
    for _ in 0..8 {
        let (at, b) = retry(&row, 10);
        assert_eq!(at, 10 + b);
        row.backoff = b;
        seen.push(b);
    }
    assert_eq!(
        seen,
        [1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000]
    );
    row.step = Step::Closed;
    row.backoff = 0;
    let mut seen = Vec::new();
    for _ in 0..7 {
        let b = retry(&row, 0).1;
        row.backoff = b;
        seen.push(b);
    }
    assert_eq!(seen, [250, 500, 1_000, 2_000, 4_000, 5_000, 5_000]);
}

fn vector_lines(s: &str) -> impl Iterator<Item = &str> {
    s.lines().filter(|s| !s.is_empty() && !s.starts_with('#'))
}
fn range(lo: u64, hi: Option<u64>) -> String {
    format!("{lo:x}-{}", hi.map_or("max".into(), |h| format!("{h:x}")))
}
fn granted(g: &Granted) -> String {
    format!(
        "{},{},{},{},{},{}",
        g.op,
        g.source,
        g.target,
        g.state,
        g.begun,
        g.ended.map_or("-".into(), |e| e.to_string())
    )
}
/// What this SDK's decoder of `message` reads from `body`, as
/// wire-vectors.txt writes it.
fn decoded(message: &str, body: &[u8]) -> Result<String, Error> {
    let (name, arg) = message.split_once(':').unwrap_or((message, ""));
    Ok(match name {
        "refusal" => match parse_refusal(arg.parse().unwrap(), body) {
            None => "none".into(),
            Some((Answer::Moved(n), None)) => format!("moved {n}"),
            Some((Answer::Moved(n), Some(h))) => format!("moved {n} {h}"),
            Some((Answer::Closed(ms), _)) => format!("closed {ms}"),
            Some((Answer::Serve, _)) => panic!("not a refusal"),
        },
        "entry" => {
            let e = crate::kv::read_entry(&mut Reader::new(body)).ok_or_else(invalid)?;
            format!(
                "{},{},{}",
                e.version,
                e.expires_at.map_or("-".into(), |t| t.to_string()),
                String::from_utf8(e.value).unwrap()
            )
        }
        "listing" => {
            let (ranges, keys) = crate::kv::decode_listing(body).ok_or_else(invalid)?;
            format!(
                "{};{}",
                ranges
                    .iter()
                    .map(|(lo, hi)| range(*lo, *hi))
                    .collect::<Vec<_>>()
                    .join(","),
                keys.iter()
                    .map(|k| String::from_utf8(k.clone()).unwrap())
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
        // A PUT's or a DELETE's 200 (the mapped client), the keeper's setup
        // 200 (`Admin::setup`): one number.
        "version" => Reader::new(body).u64().ok_or_else(invalid)?.to_string(),
        "keeper-setup" => {
            let (n, class) = keeper::decode_setup(body)?;
            format!("{n},{class}")
        }
        "ask" => {
            let a = Ask::decode(&mut Reader::new(body))?;
            match a.kind {
                Kind::Split { at } => format!("split {} at {at:016x}", range(a.lo, a.hi)),
                Kind::Merge { keep } => format!(
                    "merge {} {}",
                    range(a.lo, a.hi),
                    if keep == directory::Keep::Right {
                        "right"
                    } else {
                        "left"
                    }
                ),
                Kind::Move => format!("move {}", range(a.lo, a.hi)),
            }
        }
        // `start`'s 200, as `Admin::start` reads it.
        "start-reply" => wire::hex(Reader::new(body).bytes().ok_or_else(invalid)?),
        "cancel" => {
            let (op, request) = change::decode_cancel(body)?;
            format!("{op},{}", wire::hex(&request))
        }
        "keeper-status" => {
            let k = KeeperStatus::decode(body)?;
            format!(
                "current={};last={};changes={}",
                k.current.as_ref().map_or("-".into(), granted),
                k.last_ended,
                k.changes.iter().map(granted).collect::<Vec<_>>().join(";")
            )
        }
        "shard-status" => {
            let s = ShardStatus::decode(body)?;
            let change = s.change.as_ref().map_or("-".into(), |c| {
                format!(
                    "{},{},{},{},{},{},{},{},{},{},{},{}",
                    if c.source { "source" } else { "target" },
                    c.op.map_or("-".into(), |o| o.to_string()),
                    wire::hex(&c.request),
                    c.step,
                    c.round,
                    range(c.lo, c.hi),
                    c.peer,
                    c.delta,
                    u8::from(c.stalled),
                    c.closed_ms,
                    c.reopenings,
                    c.pages
                )
            });
            let outcomes = s
                .outcomes
                .iter()
                .map(|(r, op, s)| {
                    format!(
                        "{},{},{s}",
                        wire::hex(r),
                        op.map_or("-".into(), |o| o.to_string())
                    )
                })
                .collect::<Vec<_>>()
                .join(";");
            format!("change={change};outcomes={outcomes}")
        }
        // A repair's step, as the shard numbered 0 reads it.
        "repair" => repair::decode_step(body, 0)?.to_string(),
        "keeper-raise" => {
            let mut r = Reader::new(body);
            let op = r.u64().ok_or_else(invalid)?;
            let shard = r.u64().ok_or_else(invalid)?;
            format!("{op},{shard}")
        }
        "inspect" => {
            let v = ShardView::decode(body)?;
            let n = |v: Option<u64>| v.map_or("-".into(), |v| v.to_string());
            let ranges = v
                .ranges
                .iter()
                .map(|r| {
                    format!(
                        "{}:{}:{}:{}:{}:{}",
                        range(r.lo, r.hi),
                        r.state.as_str(),
                        u8::from(r.held),
                        r.version,
                        n(r.rows),
                        n(r.bytes)
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            let change = v.change.as_ref().map_or("-".into(), |c| {
                format!(
                    "{},{},{},{},{},{},{},{}",
                    if c.source { "source" } else { "target" },
                    n(c.op),
                    c.step,
                    c.kind,
                    range(c.lo, c.hi),
                    c.peer,
                    c.round,
                    c.sealed
                )
            });
            format!(
                "held={};version={};seen={};ended={};ranges={ranges};change={change}",
                u8::from(v.held),
                v.version,
                v.seen,
                v.ended
            )
        }
        _ => panic!("unknown message {message}"),
    })
}
/// The bytes this SDK writes for each message's first line of
/// wire-vectors.txt, from the value that line describes.
fn first_bytes(message: &str) -> Vec<u8> {
    let mut w = Writer::default();
    match message {
        "refusal:409" => return refusal(Answer::Moved(7)).unwrap().1,
        "entry" => {
            return crate::kv::encode_entry(&crate::kv::Entry {
                value: b"Ada".to_vec(),
                version: 3,
                expires_at: None,
            });
        }
        "listing" => {
            return crate::kv::encode_listing(&[(0, None)], &[b"a".to_vec(), b"b".to_vec()]);
        }
        "version" => {
            w.u64(4);
        }
        // As `Admin::setup` writes it.
        "keeper-setup" => {
            w.u64(8).bytes(b"directory");
        }
        "ask" => Ask {
            lo: 0,
            hi: None,
            kind: Kind::Split { at: 1 << 63 },
        }
        .encode(&mut w),
        // As `start` answers.
        "start-reply" => {
            w.bytes(&[0, 1]);
        }
        // As `Admin::cancel` writes it.
        "cancel" => {
            w.u64(3).bytes(b"");
        }
        "keeper-status" => {
            let g = |op, state: &str, begun, ended| Granted {
                op,
                source: "kv/users.0".into(),
                target: "kv/users.1".into(),
                state: state.into(),
                begun,
                ended,
            };
            return KeeperStatus {
                current: Some(g(2, "granted", 100, None)),
                last_ended: 1,
                changes: vec![g(1, "ended", 10, Some(20))],
            }
            .encode();
        }
        "shard-status" => {
            return ShardStatus {
                change: Some(ChangeStatus {
                    source: true,
                    op: Some(2),
                    request: vec![0, 1],
                    step: "copying".into(),
                    round: 1,
                    lo: 0,
                    hi: None,
                    peer: "kv/users.1".into(),
                    delta: 2,
                    stalled: false,
                    closed_ms: 0,
                    reopenings: 0,
                    pages: 4,
                }),
                outcomes: vec![(vec![0, 2], None, "refused: busy".into())],
            }
            .encode();
        }
        "repair" => {
            return repair::encode_step(&RepairStep::Aside {
                shard: 0,
                lo: 1 << 63,
                hi: None,
                op: 3,
            })
            .unwrap();
        }
        "keeper-raise" => {
            w.u64(6).u64(2);
        }
        "inspect" => {
            return ShardView {
                marks: false,
                held: true,
                version: 2,
                seen: 4,
                ended: 3,
                ranges: vec![
                    RangeView {
                        latest: None,
                        lo: 0,
                        hi: Some(1 << 63),
                        state: State::Serving,
                        held: false,
                        version: 2,
                        rows: Some(5),
                        bytes: Some(120),
                    },
                    RangeView {
                        latest: None,
                        lo: 1 << 63,
                        hi: None,
                        state: State::Closed,
                        held: false,
                        version: 2,
                        rows: None,
                        bytes: None,
                    },
                ],
                change: Some(ChangeView {
                    kept: false,
                    source: true,
                    op: Some(4),
                    step: "closed".into(),
                    kind: "split".into(),
                    lo: 1 << 63,
                    hi: None,
                    peer: "kv/users.1".into(),
                    round: 1,
                    sealed: 0,
                }),
            }
            .encode();
        }
        m => panic!("no first line for {m}"),
    }
    w.finish()
}
#[test]
fn wire_vectors() {
    let mut first = std::collections::BTreeSet::new();
    for line in vector_lines(include_str!("wire-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let body = wire::unhex(p[1]).unwrap();
        match decoded(p[0], &body) {
            Ok(d) => assert_eq!(d, p[2], "{line}"),
            Err(e) => assert_eq!("invalid", p[2], "{line}: {e}"),
        }
        // Rule 3: the first line of a message is the bytes this SDK writes.
        if first.insert(p[0]) && p[0] != "refusal:503" {
            assert_eq!(wire::hex(&first_bytes(p[0])), p[1], "{line}");
        }
    }
    assert_eq!(
        wire::hex(&refusal(Answer::Closed(50)).unwrap().1),
        "00000006636c6f7365640000000000000032"
    );
    // The hold's answer is the refusal:503 vector that is not a refusal.
    let (status, body) = node::held_answer();
    assert_eq!(status, 503);
    assert!(
        include_str!("wire-vectors.txt")
            .contains(&format!("refusal:503|{}|none", wire::hex(&body)))
    );
}
#[test]
fn client_vectors() {
    let names = Names::new("kv", "users");
    for line in vector_lines(include_str!("client-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        match p[0] {
            "admin" => {
                let kind = match answer_error(p[1].parse().unwrap(), p[2].as_bytes()) {
                    Error::Closed => "closed",
                    Error::NotBuilt(_) => "not-built",
                    Error::Busy(_) => "busy",
                    Error::Refused(_) => "refused",
                    Error::Forbidden => "forbidden",
                    Error::Conflict => "conflict",
                    Error::Invalid(_) => "invalid",
                    Error::Storage(_) => "storage",
                    Error::Call(_) => "call",
                };
                assert_eq!(kind, p[3], "{line}");
            }
            "kv" => {
                use crate::kv::{self, mapped_delete, mapped_get, mapped_put};
                let status: u16 = p[2].parse().unwrap();
                let body = match p[3].strip_prefix("hex:") {
                    Some(h) => wire::unhex(h).unwrap(),
                    None => p[3].as_bytes().to_vec(),
                };
                let kind = |e: kv::Error| match e {
                    kv::Error::Conflict => "conflict",
                    kv::Error::Refused(..) => "refused",
                    e => panic!("{e}"),
                };
                // A refusal is the loop's (followed or waited out), never
                // the request's answer; anything else is the answer.
                let got = match parse_refusal(status, &body) {
                    Some((Answer::Moved(_), _)) => "follow",
                    Some((Answer::Closed(_), _)) => "wait",
                    _ => match p[1] {
                        "get" => match mapped_get(status, &body) {
                            Ok(Some(_)) => "served",
                            Ok(None) => "absent",
                            Err(e) => kind(e),
                        },
                        "put" => mapped_put(status, &body).map_or_else(kind, |_| "served"),
                        "delete" => mapped_delete(status, &body).map_or_else(kind, |_| "served"),
                        m => panic!("{m}"),
                    },
                };
                assert_eq!(got, p[4], "{line}");
            }
            "hint" => assert_eq!(follows_hint(&names, p[1], p[2]), p[3] == "follow", "{line}"),
            "budget" => budget_vector(&names, &p, line),
            _ => panic!("bad vector {line}"),
        }
    }
}

/// A [`Io`] whose clock the attempts move too (an attempt that takes time).
struct Clock(std::rc::Rc<std::cell::Cell<u64>>, Map);
impl Io for Clock {
    fn now_ms(&mut self) -> u64 {
        self.0.get()
    }
    fn sleep_ms(&mut self, ms: u64) {
        self.0.set(self.0.get() + ms);
    }
    fn random(&mut self) -> u64 {
        0
    }
    fn lookup(&mut self, point: u64) -> Result<(Entry, u64), directory::Error> {
        Ok((self.1.lookup(point).unwrap().clone(), self.1.version))
    }
    fn entries(&mut self) -> Result<Map, directory::Error> {
        Ok(self.1.clone())
    }
}
/// A `budget` line of client-vectors.txt: the retry time is never
/// overrun, whatever the refusal.
fn budget_vector(names: &Names, p: &[&str], line: &str) {
    let entry = |lo: u64, hi: Option<u64>, n: u64| Entry {
        lo,
        hi,
        target: names.shard(n),
        version: 2,
        meta: vec![],
    };
    let map = Map {
        version: 2,
        entries: vec![entry(0, Some(1 << 63), 0), entry(1 << 63, None, 1)],
    };
    let clock = std::rc::Rc::new(std::cell::Cell::new(0));
    let mut io = Clock(clock.clone(), map);
    let mut replies: VecDeque<&str> = p[2].split(';').filter(|s| !s.is_empty()).collect();
    let mut attempts = 0;
    let r: Result<u32, Failure<()>> = routed(
        names,
        &Route::Shape(2),
        &mut None,
        0,
        p[1].parse().unwrap(),
        &mut io,
        |_| {
            attempts += 1;
            let Some(reply) = replies.pop_front() else {
                return Ok(Reply::Served(1));
            };
            let (reply, took) = reply.split_once('+').unwrap_or((reply, "0"));
            clock.set(clock.get() + took.parse::<u64>().unwrap());
            let f: Vec<_> = reply.split(':').collect();
            Ok(match f[0] {
                "closed" => Reply::Refused(Answer::Closed(f[1].parse().unwrap()), None),
                _ => Reply::Refused(
                    Answer::Moved(f[1].parse().unwrap()),
                    f.get(2).map(|h| h.to_string()),
                ),
            })
        },
    );
    let outcome = match r {
        Ok(_) => "served",
        Err(Failure::Shard(Error::Closed)) => "closed",
        Err(_) => panic!("{line}"),
    };
    assert_eq!(
        (attempts.to_string().as_str(), outcome),
        (p[3], p[4]),
        "{line}"
    );
}

#[test]
fn a_hint_is_followed_once_without_reading_the_map() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    // Off the setup family: shard 7 gave the range to shard 9 and says so.
    let (r, called) = run(
        Route::Shape(8),
        &mut io,
        u64::MAX,
        vec![
            (
                "kv/users.7",
                Reply::Refused(Answer::Moved(4), Some("kv/users.9".into())),
            ),
            ("kv/users.9", Reply::Served(5)),
        ],
    );
    assert_eq!(r.unwrap(), 5);
    assert_eq!(called, ["kv/users.7", "kv/users.9"], "two calls, not three");
    assert_eq!((io.lookups, io.entries), (0, 0));
}

#[test]
fn a_hint_is_advice_and_never_loops() {
    let names = Names::new("kv", "users");
    let mut io = Fake {
        maps: [one_entry(&names, 0, 1)].into(),
        ..Fake::default()
    };
    // The named shard refuses too, naming the first one back: the caller
    // reads the map, as without a hint, and never goes back and forth.
    let (r, called) = run(
        Route::Shape(8),
        &mut io,
        u64::MAX,
        vec![
            (
                "kv/users.7",
                Reply::Refused(Answer::Moved(4), Some("kv/users.9".into())),
            ),
            (
                "kv/users.9",
                Reply::Refused(Answer::Moved(4), Some("kv/users.7".into())),
            ),
            ("kv/users.0", Reply::Served(6)),
        ],
    );
    assert_eq!(r.unwrap(), 6);
    assert_eq!(called, ["kv/users.7", "kv/users.9", "kv/users.0"]);
    assert_eq!(io.lookups, 1);
}

#[test]
fn a_hint_outside_the_map_is_ignored() {
    let names = Names::new("kv", "users");
    for hint in ["other/users.3", "kv/users.7", "kv/users", "kv/people.1"] {
        let mut io = Fake {
            maps: [one_entry(&names, 0, 1)].into(),
            ..Fake::default()
        };
        let (r, called) = run(
            Route::Shape(8),
            &mut io,
            u64::MAX,
            vec![
                (
                    "kv/users.7",
                    Reply::Refused(Answer::Moved(4), Some(hint.into())),
                ),
                ("kv/users.0", Reply::Served(7)),
            ],
        );
        assert_eq!(r.unwrap(), 7, "{hint}");
        assert_eq!(called, ["kv/users.7", "kv/users.0"], "{hint}");
        assert_eq!(io.lookups, 1, "{hint}");
    }
}

// Section 9: the hold, `check`'s analysis, `move_boundary`'s steps.

#[test]
fn the_hold_names_maps_or_every_map() {
    for (value, map, held) in [
        ("users", "users", true),
        ("users,people", "people", true),
        ("users people", "people", true),
        (" users , people ", "users", true),
        ("*", "users", true),
        ("user", "users", false),
        ("users2", "users", false),
        ("", "users", false),
        ("users.0", "users", false),
    ] {
        assert_eq!(node::hold_names(value, map), held, "{value:?} {map}");
    }
}

fn opt_hex(s: &str) -> Option<u64> {
    (s != "max").then(|| hex_point(s))
}
fn span_of(s: &str) -> (u64, Option<u64>) {
    let (lo, hi) = s.split_once('-').unwrap();
    (hex_point(lo), opt_hex(hi))
}
fn shard_view(names: &Names, s: &str) -> Option<ShardView> {
    if s == "!" {
        return None;
    }
    // `@N `: the highest op the shard ended.
    let (ended, s) = match s.strip_prefix('@').and_then(|r| r.split_once(' ')) {
        Some((n, rest)) => (n.parse().unwrap(), rest),
        None => (0, s),
    };
    let (held, s) = match s.strip_prefix('~') {
        Some(rest) => (false, rest),
        None => (true, s),
    };
    let (ranges, change) = match s.split_once('/') {
        Some((r, c)) => (r, Some(c)),
        None => (s, None),
    };
    let ranges = if ranges == "-" {
        vec![]
    } else {
        ranges
            .split(',')
            .map(|r| {
                let (span, state) = r.split_once(':').unwrap();
                let (lo, hi) = span_of(span);
                RangeView {
                    latest: None,
                    lo,
                    hi,
                    state: State::parse(state).unwrap_or(State::Serving),
                    held: state == "held",
                    version: 1,
                    rows: Some(0),
                    bytes: Some(0),
                }
            })
            .collect()
    };
    let change = change.map(|c| {
        let p: Vec<_> = c.split(':').collect();
        let (lo, hi) = span_of(p[3]);
        ChangeView {
            kept: false,
            source: p[0] == "src",
            op: p[1].parse().ok(),
            step: p[2].into(),
            kind: if p[0] == "src" {
                "split".into()
            } else {
                String::new()
            },
            lo,
            hi,
            peer: p[4].parse().map_or(String::new(), |n| names.shard(n)),
            // A field "rN" past the peer gives the round (1 if none).
            round: p[5.min(p.len())..]
                .iter()
                .find_map(|f| f.strip_prefix('r'))
                .map_or(1, |r| r.parse().unwrap()),
            sealed: p
                .get(5)
                .filter(|s| !s.starts_with('r'))
                .map_or(0, |s| s.parse().unwrap()),
        }
    });
    Some(ShardView {
        marks: false,
        held,
        version: 1,
        seen: 0,
        ended,
        ranges,
        change,
    })
}
fn entries_of(names: &Names, spec: &str) -> Map {
    Map {
        version: 1,
        entries: spec
            .split(',')
            .map(|e| {
                let (span, n) = e.split_once(':').unwrap();
                let (lo, hi) = span_of(span);
                Entry {
                    lo,
                    hi,
                    target: names.shard(n.parse().unwrap()),
                    version: 1,
                    meta: vec![],
                }
            })
            .collect(),
    }
}

#[test]
fn report_vectors() {
    let names = Names::new("kv", "m");
    let mut seen = 0;
    for line in lines(include_str!("report-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        assert_eq!(p.len(), 6, "{line}");
        let highest = p[0].parse().ok();
        let shards: Vec<_> = p[1].split(';').map(|s| shard_view(&names, s)).collect();
        let map = (p[2] != "!").then(|| entries_of(&names, p[2]));
        let keeper = (p[3] != "!").then(|| {
            let (grant, ended) = p[3].split_once('/').unwrap();
            KeeperStatus {
                current: grant.split_once(':').map(|(op, n)| Granted {
                    op: op.parse().unwrap(),
                    source: names.shard(n.parse().unwrap()),
                    target: String::new(),
                    state: "granted".into(),
                    begun: 0,
                    ended: None,
                }),
                last_ended: ended.parse().unwrap(),
                changes: vec![],
            }
        });
        let found = analyze(&names, highest, &shards, keeper.as_ref(), map.as_ref());
        let text: Vec<String> = found.iter().map(ToString::to_string).collect();
        assert_eq!(text.join(";"), p[5], "{line}");
        let report = Report {
            highest,
            lines: found,
            shards,
            keeper,
            map,
        };
        assert_eq!(report.clean(), p[4] == "clean", "{line}");
        seen += 1;
    }
    assert!(seen >= 20, "{seen}");
}

#[test]
fn a_report_is_never_clean_without_its_number() {
    let names = Names::new("kv", "m");
    let view = shard_view(&names, "0-max:serving");
    let map = one_entry(&names, 0, 1);
    let keeper = KeeperStatus::default();
    let lines = analyze(
        &names,
        None,
        std::slice::from_ref(&view),
        Some(&keeper),
        Some(&map),
    );
    assert_eq!(lines, [Line::NoNumber]);
    // Even with its lines dropped, a report without its number is unclean.
    for highest in [None, Some(0)] {
        let report = Report {
            highest,
            lines: vec![],
            shards: vec![view.clone()],
            keeper: Some(keeper.clone()),
            map: Some(map.clone()),
        };
        assert_eq!(report.clean(), highest.is_some());
    }
}

#[test]
fn an_inspect_answer_round_trips_and_ignores_trailing_bytes() {
    let names = Names::new("kv", "m");
    let mut v = shard_view(
        &names,
        "0-8000000000000000:serving,8000000000000000-max:closed/src:4:closed:8000000000000000-max:1",
    )
    .unwrap();
    v.ranges[0].rows = None;
    v.ranges[1].bytes = Some(7);
    v.seen = 4;
    v.ended = 3;
    let body = v.encode();
    assert_eq!(ShardView::decode(&body).unwrap(), v);
    let mut longer = body.clone();
    longer.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 7]);
    assert_eq!(ShardView::decode(&longer).unwrap(), v);
    assert!(ShardView::decode(&body[..body.len() - 1]).is_err());
    assert_eq!(v.size(), None);
}

#[test]
fn a_boundary_moves_by_a_split_then_a_merge() {
    use directory::Keep;
    let names = Names::new("kv", "m");
    let (a, b, c) = (names.shard(0), names.shard(1), names.shard(2));
    let step = |spec: &str, last: Option<(&str, &str)>, lo: u64, at: u64| {
        boundary_step(&entries_of(&names, spec), last, lo, at)
    };
    // Left: move the boundary at 8 to 4. Shard 0 gives [4,8) to a new
    // shard, which then gives it to its right neighbour.
    assert_eq!(
        step("0-8:0,8-max:1", None, 0, 4),
        Ok(BoundaryStep::Split { lo: 0, at: 4 })
    );
    assert_eq!(
        step("0-4:0,4-8:2,8-max:1", Some((&a, &c)), 0, 4),
        Ok(BoundaryStep::Merge {
            lo: 4,
            keep: Keep::Right
        })
    );
    assert_eq!(
        step("0-4:0,4-max:1", Some((&c, &b)), 0, 4),
        Ok(BoundaryStep::Done)
    );
    assert_eq!(step("0-4:0,4-max:1", None, 0, 4), Ok(BoundaryStep::Done));
    // Right: move it to c. Shard 1 gives [c,max) to a new shard, then
    // gives [8,c) to its left neighbour.
    assert_eq!(
        step("0-8:0,8-max:1", None, 0, 0xc),
        Ok(BoundaryStep::Split { lo: 8, at: 0xc })
    );
    assert_eq!(
        step("0-8:0,8-c:1,c-max:2", Some((&b, &c)), 0, 0xc),
        Ok(BoundaryStep::Merge {
            lo: 8,
            keep: Keep::Left
        })
    );
    assert_eq!(
        step("0-c:0,c-max:2", Some((&b, &a)), 0, 0xc),
        Ok(BoundaryStep::Done)
    );
    // A split of the last entry is never the first half of a move: its
    // new entry has no right neighbour.
    assert_eq!(
        step("0-8:0,8-max:2", Some((&a, &c)), 0, 8),
        Ok(BoundaryStep::Done)
    );
    // Refused: no entry at lo; the last entry; at outside (lo, next end].
    assert!(matches!(
        step("0-8:0,8-c:1,c-max:2", None, 1, 4),
        Err(Error::Refused(_))
    ));
    for (lo, at) in [(0xc, 0xd), (0, 0), (0, 0xd)] {
        assert!(
            matches!(
                step("0-8:0,8-c:1,c-max:2", None, lo, at),
                Err(Error::Invalid(_))
            ),
            "{lo} {at}"
        );
    }
}

/// What `check` read, as `repair-vectors.txt` writes it
/// (`highest|shards|map|keeper`), analyzed.
fn repair_report(names: &Names, p: &[&str]) -> Report {
    let highest = p[0].parse().ok();
    let shards: Vec<_> = p[1].split(';').map(|s| shard_view(names, s)).collect();
    let map = (p[2] != "!").then(|| entries_of(names, p[2]));
    let keeper = (p[3] != "!").then(|| {
        let (grant, ended) = p[3].split_once('/').unwrap();
        KeeperStatus {
            // "op:source", or "op:source:target".
            current: grant.split_once(':').map(|(op, rest)| {
                let (n, t) = rest.split_once(':').unwrap_or((rest, ""));
                Granted {
                    op: op.parse().unwrap(),
                    source: names.shard(n.parse().unwrap()),
                    target: t.parse().map_or(String::new(), |t| names.shard(t)),
                    state: "granted".into(),
                    begun: 0,
                    ended: None,
                }
            }),
            last_ended: ended.parse().unwrap(),
            changes: vec![],
        }
    });
    let lines = analyze(names, highest, &shards, keeper.as_ref(), map.as_ref());
    Report {
        highest,
        lines,
        shards,
        keeper,
        map,
    }
}

#[test]
fn repair_vectors() {
    let names = Names::new("kv", "m");
    let mut seen = 0;
    // The second is of the SDKs with the amendment of 0.18.
    let all = [
        include_str!("repair-vectors.txt"),
        include_str!("repair-018-vectors.txt"),
    ];
    for line in all.into_iter().flat_map(lines) {
        let p: Vec<_> = line.split('|').collect();
        assert_eq!(p.len(), 5, "{line}");
        let report = repair_report(&names, &p);
        let got = match repair_plan(&names, &report) {
            Ok(steps) => steps
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(";"),
            Err(Error::Refused(_)) => "refused".into(),
            Err(e) => panic!("{line}: {e}"),
        };
        assert_eq!(got, p[4], "{line}");
        seen += 1;
    }
    assert_eq!(seen, 51);
}

/// A repair's loop over reports given in turn, its steps recorded, its plan
/// optionally replaced by an error.
struct FakeRepair {
    reports: VecDeque<Report>,
    applied: Vec<String>,
    plan_error: Option<Error>,
}
impl repair::RepairIo for FakeRepair {
    fn report(&mut self) -> Result<Report, Error> {
        Ok(self.reports.pop_front().expect("a report too many"))
    }
    fn apply(&mut self, step: &RepairStep) -> Result<(), Error> {
        self.applied.push(step.to_string());
        Ok(())
    }
    fn wait(&mut self) -> bool {
        false
    }
    fn plan(&mut self, names: &Names, report: &Report) -> Result<Vec<RepairStep>, Error> {
        match self.plan_error.take() {
            Some(e) => Err(e),
            None => repair_plan(names, report),
        }
    }
}
/// Clean: a copy in progress, the keeper granting, its target holding a
/// copy (#835); its plan acts.
const CLEAN_ACTING: &str = "1|0-8000000000000000:serving,8000000000000000-max:serving/src:6:copying:8000000000000000-max:1;8000000000000000-max:incoming/tgt:6:incoming:8000000000000000-max:0:0|0-max:0|6:0/5";
/// Clean, nothing in progress: its plan raises the counters only.
const CLEAN_RAISE: &str = "1|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1";
/// Clean, a shard not held: its plan is refused.
const CLEAN_REFUSED: &str = "1|0-8000000000000000:serving;~8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1";

#[test]
fn repair_loop_on_a_clean_report() {
    let names = Names::new("kv", "m");
    let report = |l: &str| repair_report(&names, &l.split('|').collect::<Vec<_>>());
    let fake = |ls: &[&str], plan_error| FakeRepair {
        reports: ls.iter().map(|l| report(l)).collect(),
        applied: vec![],
        plan_error,
    };
    for l in [CLEAN_ACTING, CLEAN_RAISE, CLEAN_REFUSED] {
        assert!(report(l).clean(), "{l}");
    }
    // An acting plan is applied, then the next report, raise only, returned.
    let mut io = fake(&[CLEAN_ACTING, CLEAN_RAISE], None);
    let last = repair::run(&names, &mut io).unwrap();
    assert_eq!(
        io.applied,
        [
            "raise op=6 shard=2",
            "aside 1 8000000000000000-max end 6",
            "adopt 0 6 cancel"
        ]
    );
    assert_eq!(last.shards, report(CLEAN_RAISE).shards);
    assert!(io.reports.is_empty());
    // Raise only: returned, nothing applied.
    let mut io = fake(&[CLEAN_RAISE], None);
    repair::run(&names, &mut io).unwrap();
    assert!(io.applied.is_empty());
    // A refused plan: returned, nothing applied.
    let mut io = fake(&[CLEAN_REFUSED], None);
    let last = repair::run(&names, &mut io).unwrap();
    assert_eq!(last.shards, report(CLEAN_REFUSED).shards);
    assert!(io.applied.is_empty());
    // Any other plan error is raised (#850), not taken for a clean map.
    for e in [
        Error::Invalid("bad".into()),
        Error::Storage("corrupt".into()),
    ] {
        let want = e.to_string();
        let mut io = fake(&[CLEAN_RAISE], Some(e));
        match repair::run(&names, &mut io) {
            Err(got) => assert_eq!(got.to_string(), want),
            Ok(_) => panic!("{want} swallowed on a clean report"),
        }
        assert!(io.applied.is_empty());
    }
    // Unclean, a refused plan is raised as before.
    let unclean = "-|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1";
    let mut io = fake(&[unclean], None);
    assert!(matches!(
        repair::run(&names, &mut io),
        Err(Error::Refused(_))
    ));
}

#[test]
fn a_repair_step_round_trips_through_its_call() {
    let steps = [
        RepairStep::Aside {
            shard: 3,
            lo: 4,
            hi: None,
            op: 0,
        },
        RepairStep::Aside {
            shard: 3,
            lo: 4,
            hi: Some(9),
            op: 2,
        },
        RepairStep::Open {
            shard: 3,
            lo: 4,
            hi: Some(9),
            op: 2,
            version: 7,
        },
        RepairStep::EndTarget { shard: 3, op: 2 },
        RepairStep::Move {
            shard: 3,
            lo: 0,
            hi: Some(1 << 63),
        },
        RepairStep::Adopt {
            shard: 3,
            op: 6,
            how: repair::Adopt::Commit,
            version: 4,
        },
        RepairStep::Adopt {
            shard: 3,
            op: 6,
            how: repair::Adopt::Cancel,
            version: 4,
        },
    ];
    for step in steps {
        let body = repair::encode_step(&step).unwrap();
        assert_eq!(repair::decode_step(&body, 3).unwrap(), step);
        assert!(repair::decode_step(&body[..body.len() - 1], 3).is_err());
    }
    assert!(repair::encode_step(&RepairStep::Abandon { op: 1 }).is_none());
}

/// ADR 0049, amendment of 2026-12-18, A3: the policy's decision, its
/// counts and the middle of a shard's bytes, from `policy-vectors.txt`
/// (shared with the TypeScript SDK).
#[cfg(feature = "actor")]
#[test]
fn policy_vectors() {
    use super::auto::{Decision, PairCount, Policy, Sized, decide, middle_of, next_counts};
    let names = Names::new("kv", "m");
    let entries = |s: &str| -> Vec<Sized> {
        let parts: Vec<(u64, u64, u64)> = s
            .split(',')
            .map(|e| {
                let p: Vec<_> = e.split(':').collect();
                (
                    hex_point(p[0]),
                    p[1].parse().unwrap(),
                    p[2].parse().unwrap(),
                )
            })
            .collect();
        parts
            .iter()
            .enumerate()
            .map(|(i, (lo, n, bytes))| Sized {
                lo: *lo,
                hi: parts.get(i + 1).map(|p| p.0),
                shard: names.shard(*n),
                bytes: *bytes,
            })
            .collect()
    };
    let counts = |s: &str| -> Vec<PairCount> {
        if s == "-" {
            return vec![];
        }
        s.split(',')
            .map(|c| {
                let p: Vec<_> = c.split('/').collect();
                PairCount {
                    left: hex_point(p[0]),
                    right: hex_point(p[1]),
                    left_shard: names.shard(p[2].parse().unwrap()),
                    right_shard: names.shard(p[3].parse().unwrap()),
                    readings: p[4].parse().unwrap(),
                }
            })
            .collect()
    };
    let show_counts = |c: &[PairCount]| -> String {
        if c.is_empty() {
            return "-".into();
        }
        c.iter()
            .map(|c| {
                format!(
                    "{:x}/{:x}/{}/{}/{}",
                    c.left,
                    c.right,
                    names.shard_number(&c.left_shard).unwrap(),
                    names.shard_number(&c.right_shard).unwrap(),
                    c.readings
                )
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    let mut seen = 0;
    for line in lines(include_str!("policy-vectors.txt")) {
        let f: Vec<&str> = line.split('|').collect();
        match f[0] {
            "decide" => {
                let n: Vec<u64> = f[1].split(',').map(|x| x.parse().unwrap()).collect();
                let p = Policy {
                    split_above: n[0],
                    merge_below: n[1],
                    merge_after: n[2],
                    gap_ms: n[3],
                    max_shards: n[4],
                    min_shards: n[5],
                    ..Policy::default()
                };
                let (now, last) = f[4].split_once(',').unwrap();
                let last = (last != "-").then(|| last.parse().unwrap());
                let d: Decision = decide(
                    &p,
                    &entries(f[2]),
                    &counts(f[3]),
                    now.parse().unwrap(),
                    last,
                );
                assert_eq!(d.to_string(), f[5], "{line}");
            }
            "counts" => {
                let got = next_counts(&counts(f[2]), &entries(f[3]), f[1].parse().unwrap());
                assert_eq!(show_counts(&got), f[4], "{line}");
            }
            "middle" => {
                let points: Vec<(u64, u64)> = if f[2] == "-" {
                    vec![]
                } else {
                    f[2].split(',')
                        .map(|p| {
                            let (a, b) = p.split_once(':').unwrap();
                            (hex_point(a), b.parse().unwrap())
                        })
                        .collect()
                };
                let got = middle_of(&points, hex_point(f[1]));
                assert_eq!(
                    got.map_or("none".into(), |a| format!("{a:x}")),
                    f[3],
                    "{line}"
                );
            }
            other => panic!("unknown vector {other}"),
        }
        seen += 1;
    }
    assert!(seen >= 25, "{seen}");
}

/// A2's bounds: no policy that could flap is accepted, and `Admin::auto`'s
/// floors apply on top.
#[cfg(feature = "actor")]
#[test]
fn a_policy_that_could_flap_is_refused() {
    use super::auto::Policy;
    assert_eq!(Policy::default().check(), Ok(()));
    let flaps = Policy {
        merge_below: 40 << 20,
        ..Policy::default()
    };
    assert!(flaps.check_shape().is_err());
    assert!(
        Policy {
            gap_ms: 1,
            ..Policy::default()
        }
        .check_shape()
        .is_err()
    );
    assert!(
        Policy {
            min_shards: 65,
            ..Policy::default()
        }
        .check_shape()
        .is_err()
    );
    // The floors are the route's, not the shape's.
    let small = Policy {
        interval_ms: 40,
        split_above: 600,
        merge_below: 300,
        gap_ms: 40,
        ..Policy::default()
    };
    assert_eq!(small.check_shape(), Ok(()));
    assert!(small.check().is_err());
}

fn mark_of(p: &[&str]) -> CopyMark {
    let some = |s: &str| (s != "-").then(|| Incarnation::parse(s).unwrap());
    let flags: u64 = p[0].parse().unwrap();
    CopyMark {
        began: some(p[1]),
        heard: some(p[2]),
        kept: flags & 1 != 0,
        emptying: flags & 2 != 0,
        token: bytes_of(p[3]),
        own: p.get(4).and_then(|o| some(o)),
        put_back: flags & 4 != 0,
    }
}
fn bytes_of(hex: &str) -> Vec<u8> {
    if hex == "-" {
        Vec::new()
    } else {
        crate::wire::unhex(hex).unwrap()
    }
}

#[test]
fn incarnation_vectors() {
    use super::incarnation::{
        Dropped, EMPTYING_COPY, HELD, KEPT_COPY, Reset, STALE, asked_token, is_kept, kept_token,
        kept_with, token_with,
    };
    let mut seen = BTreeMap::<&str, u32>::new();
    for line in lines(include_str!("incarnation-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        *seen.entry(p[0]).or_default() += 1;
        match p[0] {
            "parse" => {
                let got = Incarnation::parse(p[1]);
                let want = got.as_ref().map(|i| format!("{} {}", i.scope, i.n));
                assert_eq!(want.unwrap_or("bad".into()), p[2], "{line}");
                assert!(got.is_none_or(|i| i.to_string() == p[1]), "{line}");
                assert_eq!(
                    Incarnations::of_caller(Some(p[1])).caller.is_some(),
                    p[2] != "bad"
                );
            }
            "mark" => {
                let mark = mark_of(&p[1..5]);
                assert_eq!(mark.encode(), bytes_of(p[5]), "{line}");
                assert_eq!(CopyMark::decode(&bytes_of(p[5])).unwrap(), mark, "{line}");
            }
            "owned" => {
                let mark = mark_of(&p[1..6]);
                assert_eq!(mark.encode(), bytes_of(p[6]), "{line}");
                assert_eq!(CopyMark::decode(&bytes_of(p[6])).unwrap(), mark, "{line}");
            }
            "look" => {
                let mut mark = mark_of(&p[1..6]);
                let of = Incarnations::default().and_callee(Some(p[6]).filter(|s| *s != "-"));
                let token = || bytes_of(p[7]).try_into().unwrap();
                let changed = mark.look(of.callee.as_ref(), token);
                assert_eq!(
                    (changed, mark),
                    (p[8] == "changed", mark_of(&p[9..14])),
                    "{line}"
                );
            }
            "asked" => {
                let token = asked_token(p[1].as_bytes());
                let got = token.map_or("no".into(), |t| crate::wire::hex(&t));
                assert_eq!(got, p[2], "{line}");
            }
            "unmark" => {
                let got = CopyMark::decode(&bytes_of(p[1]));
                if p[2] == "bad" {
                    assert!(got.is_err(), "{line}");
                } else {
                    assert_eq!(got.unwrap(), mark_of(&p[2..6]), "{line}");
                }
            }
            "hear" => {
                let mut mark = mark_of(&p[1..5]);
                let caller = Incarnations::of_caller(Some(p[5]).filter(|s| *s != "-")).caller;
                let heard = mark.hear(caller.as_ref(), || bytes_of(p[6]).try_into().unwrap());
                let heard = match heard {
                    Heard::Stale => "stale",
                    Heard::Same => "same",
                    Heard::Raised => "raised",
                };
                assert_eq!((heard, mark), (p[7], mark_of(&p[8..12])), "{line}");
            }
            "reset" => {
                let reset = Reset {
                    op: p[1].parse().unwrap(),
                    round: p[2].parse().unwrap(),
                    token: (p[3] != "none").then(|| bytes_of(p[3])),
                    held: p[4] == "1",
                };
                assert_eq!(reset.encode(), bytes_of(p[5]), "{line}");
                assert_eq!(Reset::decode(&bytes_of(p[5])).unwrap(), reset, "{line}");
            }
            "drop" => {
                let held = (p[2] != "none").then(|| p[2] == "1");
                let op = p[1].parse().unwrap();
                let asked = Dropped { op, held };
                assert_eq!(asked.encode(), bytes_of(p[3]), "{line}");
                assert_eq!(Dropped::decode(&bytes_of(p[3])).unwrap(), asked, "{line}");
                assert_eq!(asked.done(false), bytes_of(p[4]), "{line}");
                assert_eq!(asked.done(true), bytes_of(p[5]), "{line}");
            }
            "answer" => {
                let token = |s: &str| bytes_of(&s[5..37]);
                let (status, text) = match p[1] {
                    "page" => (409, KEPT_COPY.to_owned()),
                    "reset" => (409, kept_with(&token(p[3]))),
                    "token" => (409, token_with(&bytes_of(&p[3][6..38]))),
                    "stale" => (409, STALE.to_owned()),
                    "emptying" => (409, EMPTYING_COPY.to_owned()),
                    "held" => (503, HELD.to_owned()),
                    other => panic!("{other}"),
                };
                assert_eq!((status.to_string().as_str(), text.as_str()), (p[2], p[3]));
            }
            "kept" => {
                let token = kept_token(p[1].as_bytes());
                let got = match (&token, is_kept(p[1].as_bytes())) {
                    (Some(t), true) => crate::wire::hex(t),
                    (None, true) => "yes".into(),
                    (_, false) => "no".into(),
                };
                assert_eq!(got, p[2], "{line}");
            }
            "inspect" => {
                let view = ShardView::decode(&bytes_of(p[1])).unwrap();
                let latest = view.ranges.iter().map(|r| r.latest);
                let latest: Vec<_> = latest
                    .map(|v| v.map_or("-".to_owned(), |v| v.to_string()))
                    .collect();
                assert!(view.marks && view.change.as_ref().unwrap().kept == (p[2] == "1"));
                assert_eq!(latest.join(","), p[3], "{line}");
                assert_eq!(view.encode(), bytes_of(p[1]), "{line}");
            }
            other => panic!("{other}"),
        }
    }
    assert_eq!(seen.len(), 12, "{seen:?}");
    // A copy once emptied belongs to the source last heard.
    // It keeps this shard's own incarnation, and takes another token.
    let (one, two) = ("00112233445566aa.0", "00112233445566aa.1");
    let mut mark = mark_of(&["7", one, two, "0011", "0123456789abcdef.4"]);
    mark.emptied([255; 16]);
    let token = "ff".repeat(16);
    assert_eq!(
        mark,
        mark_of(&["0", two, two, &token, "0123456789abcdef.4"])
    );
}

/// The text of [`Admin::advice`], from what `check` reads: the calls it
/// names are the way out, so they are pinned.
#[test]
fn advice_vectors() {
    let names = Names::new("kv", "m");
    let opt = |s: &str| (s != "-").then(|| s.parse::<u64>().unwrap());
    let view = |s: &str| {
        let mut p = s.split(' ');
        let (held, marks) = (p.next() == Some("held"), p.next() == Some("0.18"));
        let ranges = p.next().unwrap().split(',').filter(|r| *r != "-");
        let ranges = ranges.map(|r| {
            let f: Vec<_> = r.split(':').collect();
            let (lo, hi) = span_of(f[0]);
            RangeView {
                lo,
                hi,
                state: State::parse(f[1]).unwrap(),
                held: false,
                version: f[2].parse().unwrap(),
                rows: opt(f[3]),
                bytes: opt(f[3]),
                latest: opt(f[4]),
            }
        });
        let ranges = ranges.collect();
        let change = p.next().map(|c| {
            let f: Vec<_> = c.split(':').collect();
            let (lo, hi) = span_of(f[2]);
            ChangeView {
                source: matches!(f[0], "copying" | "cancelling" | "cleaning"),
                op: f[1].parse().ok(),
                step: if f[0] == "kept" {
                    "incoming".into()
                } else {
                    f[0].into()
                },
                kind: String::new(),
                lo,
                hi,
                peer: names.shard(f[3].parse().unwrap()),
                round: 1,
                sealed: 0,
                kept: f[0] == "kept",
            }
        });
        let view = ShardView {
            held,
            version: 2,
            seen: 3,
            ended: 0,
            ranges,
            change,
            marks,
        };
        // Through the wire, as `check` reads it: 0.17 says none of it.
        ShardView::decode(&view.encode()).unwrap()
    };
    let mut seen = 0;
    let mut texts = lines(include_str!("advice-vectors.txt")).peekable();
    while let Some(line) = texts.next() {
        let p: Vec<_> = line.split('|').collect();
        assert_eq!(p.len(), 3, "{line}");
        let shards: Vec<_> = p[1].split(';').map(|s| Some(view(s))).collect();
        let (map, mut keeper) = (entries_of(&names, p[2]), KeeperStatus::default());
        keeper.current = shards.iter().enumerate().find_map(|(n, v)| {
            let c = v.as_ref()?.change.as_ref().filter(|c| c.source)?;
            Some(Granted {
                op: c.op?,
                source: names.shard(n as u64),
                target: c.peer.clone(),
                state: "granted".into(),
                begun: 0,
                ended: None,
            })
        });
        let highest = p[0].parse().ok();
        let lines = analyze(&names, highest, &shards, Some(&keeper), Some(&map));
        let report = Report {
            highest,
            lines,
            shards,
            keeper: Some(keeper),
            map: Some(map),
        };
        let mut want = Vec::new();
        while let Some(t) = texts.next_if(|t| t.starts_with("-> ")) {
            want.push(t[3..].to_owned());
        }
        assert_eq!(
            crate::shard::advice::advice(&names, &report),
            want,
            "{line}"
        );
        seen += 1;
    }
    assert_eq!(seen, 20);
}

#[test]
fn kept_vectors() {
    let names = Names::new("kv", "m");
    let mut seen = 0;
    for line in lines(include_str!("kept-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        assert_eq!(p.len(), 6, "{line}");
        let view = |s: &str| {
            let old = s.starts_with('=');
            let kept = s.ends_with(":kept");
            let s = s.trim_start_matches('=').trim_end_matches(":kept");
            let mut view = shard_view(&names, s)?;
            view.marks = !old;
            if let Some(c) = &mut view.change {
                c.kept = kept;
            }
            Some(view)
        };
        let shards: Vec<_> = p[1].split(';').map(view).collect();
        let map = entries_of(&names, p[2]);
        let (grant, last) = p[3].split_once('/').unwrap();
        let keeper = KeeperStatus {
            current: grant.split_once(':').map(|(op, n)| Granted {
                op: op.parse().unwrap(),
                source: names.shard(n.parse().unwrap()),
                target: names.shard(1),
                state: "granted".into(),
                begun: 0,
                ended: None,
            }),
            last_ended: last.parse().unwrap(),
            ..KeeperStatus::default()
        };
        let highest = p[0].parse().ok();
        let lines = analyze(&names, highest, &shards, Some(&keeper), Some(&map));
        let got: Vec<_> = lines.iter().map(ToString::to_string).collect();
        assert_eq!(got.join(";"), p[5], "{line}");
        let clean = lines.iter().all(|l| !l.blocks());
        assert_eq!(clean, p[4] == "clean", "{line}");
        seen += 1;
    }
    assert_eq!(seen, 15);
}

/// The keeper's answer to who the map names for a range, byte for byte.
#[test]
fn the_shards_the_map_names_on_the_wire() {
    let named = keeper::Named {
        version: 7,
        entries: vec![(4, Some(8), "kv/m.1".into()), (8, None, "kv/m.2".into())],
    };
    let mut w = Writer::default();
    w.u64(7).u64(2);
    w.u64(4).u64(8).bytes(b"kv/m.1");
    w.u64(8).u64(0).bytes(b"kv/m.2");
    let body = w.finish();
    assert_eq!(keeper::Named::decode(&body), Some(named));
    assert_eq!(keeper::Named::decode(&body[..body.len() - 1]), None);
}
