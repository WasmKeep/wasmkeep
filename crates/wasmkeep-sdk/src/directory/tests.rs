use super::*;

fn initial() -> State {
    State::create("app/owner", "edge/a", b"a").unwrap()
}
fn split(lo: u64, at: u64, expect: u64, op: &str) -> Change {
    Change::Split {
        lo,
        at,
        target: "edge/b".into(),
        meta: b"b".to_vec(),
        expect,
        op: op.into(),
    }
}
#[test]
fn split_merge_versions_and_replay() {
    let a = initial();
    let b = a.change("app/owner", &split(0, 1 << 63, 1, "s")).unwrap();
    assert_eq!(a.map.lookup(u64::MAX).unwrap().target, "edge/a");
    assert_eq!(b.map.version, 2);
    assert_eq!(
        b.map.entries.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![2, 2]
    );
    assert_eq!(
        b.change("app/owner", &split(0, 1 << 63, 1, "s")).unwrap(),
        b
    );
    assert_eq!(
        b.change("app/owner", &split(0, 10, 1, "other")),
        Err(Error::Conflict(2))
    );
    for keep in [Keep::Left, Keep::Right] {
        let c = b
            .change(
                "app/owner",
                &Change::Merge {
                    lo: 1 << 63,
                    keep,
                    expect: 2,
                    op: "m".into(),
                },
            )
            .unwrap();
        assert_eq!(c.map.entries.len(), 1);
        assert_eq!(c.map.entries[0].hi, None);
        assert_eq!(c.map.entries[0].version, 3);
        assert_eq!(
            c.map.entries[0].target,
            if keep == Keep::Left {
                "edge/a"
            } else {
                "edge/b"
            }
        );
    }
}
#[test]
fn ownership_limits_and_invalid_boundaries() {
    let a = initial();
    assert_eq!(
        a.change("other", &split(0, 10, 1, "x")),
        Err(Error::Forbidden)
    );
    for (lo, at) in [(1, 2), (0, 0)] {
        assert!(a.change("app/owner", &split(lo, at, 1, "x")).is_err());
    }
    assert!(State::create("app/owner", "edge/a", &vec![0; 1025]).is_err());
    let mut a = a;
    for at in 1..4096 {
        a = a
            .change("app/owner", &split(at - 1, at, at, &at.to_string()))
            .unwrap();
    }
    assert!(
        a.change("app/owner", &split(4095, 4096, 4096, "full"))
            .is_err()
    );
}
#[test]
fn arbitrary_sequences_cover_the_space_and_lookup_sees_whole_snapshots() {
    let mut a = initial();
    let mut seed = 17u64;
    for n in 0..300 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let e = a.map.lookup(seed).unwrap().clone();
        let change = if n % 3 == 0 && a.map.entries.len() > 1 {
            Change::Merge {
                lo: a.map.entries[1].lo,
                keep: Keep::Right,
                expect: a.map.version,
                op: n.to_string(),
            }
        } else {
            split(e.lo, seed, a.map.version, &n.to_string())
        };
        let before = a.map.clone();
        if let Ok(after) = a.change("app/owner", &change) {
            a = after;
        }
        assert_eq!(before.lookup(seed).unwrap().hi, e.hi);
        assert_eq!(a.map.entries[0].lo, 0);
        assert_eq!(a.map.entries.last().unwrap().hi, None);
        for pair in a.map.entries.windows(2) {
            assert_eq!(pair[0].hi, Some(pair[1].lo));
            assert!(pair[0].lo < pair[1].lo);
        }
        assert!(a.map.lookup(0).is_some() && a.map.lookup(u64::MAX).is_some());
    }
}
#[test]
fn shared_point_vectors() {
    for line in include_str!("point-vectors.txt").lines() {
        let (key, expected) = line.split_once(' ').unwrap();
        assert_eq!(
            point(&wire::unhex(key).unwrap()),
            u64::from_str_radix(expected, 16).unwrap()
        );
    }
}

#[test]
fn untouched_versions_boundaries_and_old_operations() {
    let a = initial()
        .change("app/owner", &split(0, 100, 1, "a"))
        .unwrap();
    let b = a.change("app/owner", &split(100, 200, 2, "b")).unwrap();
    assert_eq!(
        b.map.entries.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![2, 3, 3]
    );
    assert_eq!(
        b.change("app/owner", &split(0, 100, 1, "a")),
        Err(Error::Conflict(3))
    );
    assert!(
        b.change("app/owner", &split(0, 100, 3, "boundary"))
            .is_err()
    );
    assert!(
        b.change(
            "app/owner",
            &Change::Merge {
                lo: 0,
                keep: Keep::Left,
                expect: 3,
                op: "zero".into()
            }
        )
        .is_err()
    );
    assert!(State::create("owner", "edge/a", &vec![0; 1024]).is_ok());
    let encoded = encode_map(&b.map);
    assert_eq!(decode_map(&encoded), Some(b.map));
    for end in 0..encoded.len() {
        assert!(decode_map(&encoded[..end]).is_none());
    }
}

fn merge(lo: u64, keep: Keep, expect: u64, op: &str) -> Change {
    Change::Merge {
        lo,
        keep,
        expect,
        op: op.into(),
    }
}
fn open(op: &str, lo: u64, hi: Option<u64>, source: &str, target: &str) -> Open {
    Open {
        op: op.into(),
        lo,
        hi,
        source: source.into(),
        target: target.into(),
    }
}
const ME: &str = "app/owner";

/// ADR 0058: each change notes the range that it gave, and between whom, for
/// a split and for a merge to either side.
#[test]
fn a_change_notes_what_it_gave_and_between_whom() {
    let a = initial();
    assert_eq!(a.note(ME), Ok(Note::Ended));
    let b = a.change(ME, &split(0, 100, 1, "s")).unwrap();
    let s = open("s", 100, None, "edge/a", "edge/b");
    assert_eq!(b.note(ME), Ok(Note::Open(s)));
    let left = b.change(ME, &merge(100, Keep::Left, 2, "m")).unwrap();
    let m = open("m", 100, None, "edge/b", "edge/a");
    assert_eq!(left.note(ME), Ok(Note::Open(m)));
    let right = b.change(ME, &merge(100, Keep::Right, 2, "m")).unwrap();
    let m = open("m", 0, Some(100), "edge/a", "edge/b");
    assert_eq!(right.note(ME), Ok(Note::Open(m)));
    assert_eq!(right.map.entries[0].target, "edge/b");
}

/// The note goes with its own change only, a repeated change does not bring
/// it back, and the map's version stays.
#[test]
fn a_note_is_taken_out_by_its_own_change_only() {
    let b = initial().change(ME, &split(0, 100, 1, "s")).unwrap();
    assert_eq!(b.settled(ME, "older").unwrap(), b);
    let c = b.settled(ME, "s").unwrap();
    assert_eq!(c.note(ME), Ok(Note::Ended));
    assert_eq!(c.map, b.map);
    assert_eq!(c.settled(ME, "s").unwrap(), c);
    let again = c.change(ME, &split(0, 100, 1, "s")).unwrap();
    assert_eq!(again.note(ME), Ok(Note::Ended), "sent again after its end");
    for r in [
        b.note("app/other").map(drop),
        b.settled("app/other", "s").map(drop),
        b.noting("app/other", "s", None).map(drop),
    ] {
        assert_eq!(r, Err(Error::Forbidden));
    }
}

/// A change that code without the note made, before the note came or after a
/// rollback, is not known, whatever the note says of an earlier one. Its owner
/// says what became of it; of no other change.
#[test]
fn a_change_made_without_the_note_is_not_known_until_its_owner_says() {
    let s = open("s", 100, None, "edge/a", "edge/b");
    let b = initial().change(ME, &split(0, 100, 1, "s")).unwrap();
    let mut before = b.clone();
    (before.open, before.noted) = (None, None);
    let mut after = b.change(ME, &split(0, 50, 2, "t")).unwrap();
    (after.open, after.noted) = (b.open.clone(), b.noted.clone());
    for (state, op) in [(before, "s"), (after, "t")] {
        let unknown = Note::Unknown { op: op.into() };
        assert_eq!(state.note(ME), Ok(unknown.clone()));
        let other = state.noting(ME, "u", None).unwrap();
        assert_eq!(other, state);
        let settled = state.settled(ME, "s").unwrap();
        assert_eq!(settled.note(ME), Ok(unknown), "nobody said how it ended");
        let ended = state.noting(ME, op, None).unwrap();
        assert_eq!(ended.note(ME), Ok(Note::Ended));
        let runs = Open {
            op: op.into(),
            ..s.clone()
        };
        let running = state.noting(ME, op, Some(&runs)).unwrap();
        assert_eq!(running.note(ME), Ok(Note::Open(runs)));
        assert_eq!(running.map, state.map);
    }
}

/// A change shut out before it came is never made, and one that was made before is
/// told. Nothing but the version moves, and only once.
#[test]
fn a_change_shut_out_is_never_made_however_late() {
    let late = split(0, 100, 1, "7");
    let a = initial();
    let (b, made) = a.fenced(ME, "7", 1).unwrap();
    assert!(!made);
    assert_eq!((b.map.version, &b.map.entries), (2, &a.map.entries));
    assert_eq!(b.note(ME), Ok(Note::Ended));
    assert_eq!(b.change(ME, &late), Err(Error::Conflict(2)));
    assert_eq!(b.fenced(ME, "7", 1), Ok((b.clone(), false)), "again");
    // The next one goes on from there.
    let c = b.change(ME, &split(0, 100, 2, "8")).unwrap();
    assert_eq!(c.fenced(ME, "7", 1), Ok((c.clone(), false)), "overtaken");
    // Made before: told, and nothing moves.
    let made = a.change(ME, &late).unwrap();
    assert_eq!(made.fenced(ME, "7", 1), Ok((made.clone(), true)));
    let other = a.fenced("app/other", "7", 1).map(drop);
    assert_eq!(other, Err(Error::Forbidden));
}

/// The bytes of the four questions, both ways (`note-vectors.txt`).
#[test]
fn shared_note_vectors() {
    let hex = |s: &str| crate::wire::unhex(s).unwrap();
    let said = |o: &Open| {
        let hi = o.hi.map_or("end".into(), |h| h.to_string());
        format!("{} {} {hi} {} {}", o.op, o.lo, o.source, o.target)
    };
    let mut lines = 0;
    for line in include_str!("note-vectors.txt").lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        lines += 1;
        let f: Vec<&str> = line.split('|').collect();
        let body = hex(f[1]);
        let read = match f[0] {
            "named" => decode_named(&body).map(|n| {
                assert_eq!(encode_named(&n), body, "{line}");
                let map = n.map.entries.iter().map(|e| {
                    let hi = e.hi.map_or("end".into(), |h| h.to_string());
                    format!("{} {hi} {}", e.lo, e.target)
                });
                let map = map.collect::<Vec<_>>().join(", ");
                let note = match &n.note {
                    Note::Ended => "ended".to_owned(),
                    Note::Open(o) => format!("open {}", said(o)),
                    Note::Unknown { op } => format!("unknown {op}"),
                };
                let life = n.incarnation.as_deref().unwrap_or("none");
                format!("{}: {map}; {note}; {life}", n.map.version)
            }),
            "note" => decode_note(&body).ok().map(|(op, open)| {
                assert_eq!(encode_note(&op, open.as_ref()), body, "{line}");
                open.map_or(format!("{op} ended"), |o| said(&o))
            }),
            "fence" => decode_fence(&body).ok().map(|(op, expect)| {
                assert_eq!(encode_fence(&op, expect), body, "{line}");
                format!("{op} at {expect}")
            }),
            other => panic!("{other}"),
        };
        assert_eq!(read.as_deref().unwrap_or("invalid"), f[2], "{line}");
        if f[2] == "invalid" {
            continue;
        }
        // Cut anywhere, a body is refused, but where it ends as another.
        for end in 0..body.len() {
            let cut = &body[..end];
            match f[0] {
                "named" => assert!(decode_named(cut).is_none(), "{line} at {end}"),
                "fence" => assert!(decode_fence(cut).is_err(), "{line} at {end}"),
                _ => {
                    if let Ok((op, open)) = decode_note(cut) {
                        assert_eq!(encode_note(&op, open.as_ref()), cut, "{line} at {end}");
                    }
                }
            }
        }
    }
    assert!(lines >= 12, "{lines}");
}
