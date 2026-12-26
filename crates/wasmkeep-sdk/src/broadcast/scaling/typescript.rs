//! A scaled pusher whose rows the TypeScript SDK wrote: the same state and the same steps
//! of a change, as JSON in columns of text instead of bytes. They are read once and
//! written in this SDK's form, so that this class goes on where that one stopped, in the
//! middle of a split too. TypeScript's class then refuses the actor.

use super::{PATTERN, Relay, ScaleChild, ScaleKind, ScaleOp, ScaleState, encode_op, encode_state};
use crate::Value;
use crate::json::Json;
use crate::schema::Sql;

/// Whether the rows were TypeScript's; they are this SDK's now. All in one transaction:
/// one that is lost with its node is done again.
///
/// Rows that nobody can read are dropped: the pusher is then as one that was deleted, and
/// goes by the directory.
pub(super) fn take_over(db: &mut impl Sql) -> Result<bool, String> {
    let Some((state, op)) = rows(db)? else {
        return Ok(false);
    };
    let read = state.as_deref().map(|state| read(state, op.as_deref()));
    if let Some(None) = read {
        // A change under way goes with them. The directory has it, or has it not.
        let start = |s: &str| s.chars().take(500).collect::<String>();
        eprintln!(
            "room group: rows of the TypeScript pusher that cannot be read are dropped, and the \
             directory holds: state {} ; change {}",
            start(state.as_deref().unwrap_or("none")),
            start(op.as_deref().unwrap_or("none"))
        );
    }
    db.exec("BEGIN", &[])?;
    let moved = put(db, read.flatten().as_ref()).and_then(|()| db.exec("COMMIT", &[]));
    if moved.is_err() {
        let _ = db.exec("ROLLBACK", &[]);
    }
    moved.map(|()| true)
}

type Rows = (Option<String>, Option<String>);

/// The state and the change as text; `None` if the tables are not TypeScript's.
fn rows(db: &mut impl Sql) -> Result<Option<Rows>, String> {
    let declared = "SELECT 1 FROM pragma_table_info('wasmkeep_room_scale') WHERE name='data' AND upper(type)='TEXT'";
    if db.query(declared, &[])?.is_empty() {
        return Ok(None);
    }
    let mut text = |sql: &str| -> Result<Option<String>, String> {
        let rows = db.query(sql, &[])?;
        let first = rows.first().and_then(|r| r.first());
        Ok(first.and_then(Value::as_str).map(str::to_owned))
    };
    let state = text("SELECT data FROM wasmkeep_room_scale WHERE id=1")?;
    let op = text("SELECT args FROM wasmkeep_room_ops LIMIT 1")?;
    Ok(Some((state, op)))
}

/// TypeScript's state, left as it is; `None` if the tables are not its.
pub(super) fn state(db: &mut impl Sql) -> Result<Option<ScaleState>, String> {
    let Some((state, op)) = rows(db)? else {
        return Ok(None);
    };
    let read = state.and_then(|state| read(&state, op.as_deref()));
    Ok(Some(read.unwrap_or_default()))
}

fn put(db: &mut impl Sql, state: Option<&ScaleState>) -> Result<(), String> {
    for table in &PATTERN.tables[..2] {
        db.exec(&format!("DROP TABLE IF EXISTS {}", table.name), &[])?;
        db.exec(table.ddl, &[])?;
    }
    let Some(state) = state else { return Ok(()) };
    db.exec(
        "INSERT INTO wasmkeep_room_scale(id,data) VALUES(1,?1)",
        &[encode_state(state).into()],
    )?;
    let Some(op) = &state.op else { return Ok(()) };
    db.exec(
        "INSERT INTO wasmkeep_room_ops(id,kind,step,args) VALUES(?1,?2,?3,?4)",
        &[
            op.id.clone().into(),
            format!("{:?}", op.kind).into(),
            i64::try_from(op.step).unwrap_or(i64::MAX).into(),
            encode_op(op).into(),
        ],
    )
}

/// The state and its change, from `JSON.stringify` with each `bigint` as
/// `{"$u64":"<decimal>"}`.
pub(super) fn read(state: &str, op: Option<&str>) -> Option<ScaleState> {
    let j = crate::json::parse_unique(state)?;
    let children: Option<Vec<_>> = j.get("children")?.as_array()?.iter().map(child).collect();
    Some(ScaleState {
        children: children?,
        relays: relays(&j)?,
        refused: maybe(&j, "refused")?.unwrap_or(0),
        next: j.get("next")?.as_count()?,
        version: big(j.get("version")?)?,
        split: maybe(&j, "split")?,
        merge: maybe(&j, "merge")?,
        op: match op {
            Some(op) => Some(change(&crate::json::parse_unique(op)?)?),
            None => None,
        },
    })
}

fn change(j: &Json) -> Option<ScaleOp> {
    Some(ScaleOp {
        relays: relays(j)?,
        id: j.get("id")?.as_str()?.to_owned(),
        kind: match j.get("kind")?.as_str()? {
            "boot" => ScaleKind::Boot,
            "split" => ScaleKind::Split,
            "merge" => ScaleKind::Merge,
            _ => return None,
        },
        step: j.get("step")?.as_count()?,
        a: child(j.get("a")?)?,
        b: child(j.get("b")?)?,
        expect: big(j.get("expect")?)?,
        started: j.get("started")?.as_count()?,
    })
}

fn child(j: &Json) -> Option<ScaleChild> {
    Some(ScaleChild {
        name: j.get("name")?.as_str()?.to_owned(),
        lo: big(j.get("lo")?)?,
        hi: match j.get("hi") {
            None | Some(Json::Null) => None,
            Some(hi) => Some(big(hi)?),
        },
        sockets: None,
    })
}

fn relays(j: &Json) -> Option<Vec<Relay>> {
    let Some(all) = j.get("relays") else {
        return Some(Vec::new());
    };
    let relay = |r: &Json| {
        let edges = r.get("edges")?.as_array()?.iter();
        Some(Relay {
            name: r.get("name")?.as_str()?.to_owned(),
            edges: edges
                .map(|e| e.as_str().map(str::to_owned))
                .collect::<Option<_>>()?,
        })
    };
    all.as_array()?.iter().map(relay).collect()
}

fn big(j: &Json) -> Option<u64> {
    j.get("$u64")?.as_str()?.parse().ok()
}

/// A number that may be missing; `None` if it is something else.
fn maybe(j: &Json, key: &str) -> Option<Option<u64>> {
    match j.get(key) {
        None | Some(Json::Null) => Some(None),
        Some(n) => n.as_count().map(Some),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::super::{decode_op, decode_state};
    use super::*;
    use crate::schema::tests::Db;

    const TEXT: [&str; 2] = [
        "CREATE TABLE wasmkeep_room_scale(id INTEGER PRIMARY KEY CHECK(id=1),data TEXT NOT NULL)",
        "CREATE TABLE wasmkeep_room_ops(id TEXT PRIMARY KEY,kind TEXT NOT NULL,step INTEGER NOT NULL,args TEXT NOT NULL)",
    ];

    fn typescripts(state: &str, op: Option<&str>) -> Db {
        let mut db = Db::new();
        for ddl in TEXT {
            db.exec(ddl, &[]).unwrap();
        }
        let put = "INSERT INTO wasmkeep_room_scale VALUES (1,?1)";
        db.exec(put, &[state.into()]).unwrap();
        if let Some(op) = op {
            let put = "INSERT INTO wasmkeep_room_ops VALUES ('x','split',1,?1)";
            db.exec(put, &[op.into()]).unwrap();
        }
        db
    }

    fn stored(db: &mut Db) -> Option<ScaleState> {
        let mut bytes = |sql: &str| {
            let rows = db.query(sql, &[]).unwrap();
            rows.first().map(|r| r[0].as_bytes().unwrap().to_vec())
        };
        let state = bytes("SELECT data FROM wasmkeep_room_scale")?;
        let op = bytes("SELECT args FROM wasmkeep_room_ops");
        let mut state = decode_state(&state).unwrap();
        state.op = op.map(|op| decode_op(&op).unwrap());
        Some(state)
    }

    /// Rows that TypeScript's class wrote (its tests write the same ones), and what this
    /// SDK has afterwards.
    #[test]
    fn a_typescript_pushers_rows_are_taken_over() {
        let mut seen = 0;
        for line in include_str!("pusher-vectors.txt").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let f: Vec<_> = line.split(" ; ").collect();
            let [name, state, op, want] = f[..] else {
                unreachable!("{line}")
            };
            let mut db = typescripts(state, Some(op).filter(|op| *op != "-"));
            assert_eq!(take_over(&mut db), Ok(true), "{name}");
            assert_eq!(shown(&stored(&mut db).unwrap()), want, "{name}");
            assert_eq!(take_over(&mut db), Ok(false), "{name}: once");
            crate::schema::ensure(&mut db, &PATTERN).unwrap();
            seen += 1;
        }
        assert_eq!(seen, 6);
    }

    /// `next version split merge refused | edges | relays | change`.
    fn shown(s: &ScaleState) -> String {
        let n = |v: Option<u64>| v.map_or("-".into(), |v| v.to_string());
        let hi = |c: &ScaleChild| c.hi.map_or("-".into(), |hi| format!("{hi:x}"));
        let child = |c: &ScaleChild| format!("{}:{:x}-{}", c.name, c.lo, hi(c));
        let list = |v: Vec<String>| {
            if v.is_empty() {
                "-".into()
            } else {
                v.join(",")
            }
        };
        let relays = |rs: &[Relay]| {
            let all = rs
                .iter()
                .map(|r| format!("{}={}", r.name, r.edges.join("+")));
            list(all.collect())
        };
        let op = s.op.as_ref().map_or("-".into(), |o| {
            let (a, b) = (child(&o.a), child(&o.b));
            let of = relays(&o.relays);
            format!(
                "{} {:?} {} {a} {b} {} {} {of}",
                o.id, o.kind, o.step, o.expect, o.started
            )
        });
        format!(
            "{} {} {} {} {} | {} | {} | {op}",
            s.next,
            s.version,
            n(s.split),
            n(s.merge),
            s.refused,
            list(s.children.iter().map(child).collect()),
            relays(&s.relays),
        )
    }

    #[test]
    fn rows_that_nobody_can_read_leave_a_pusher_that_goes_by_the_directory() {
        // No version of it wrote a `null`; it says the same as nothing.
        let null = r#"{"children":[{"name":"e","lo":{"$u64":"0"},"hi":null}],"next":1,"version":{"$u64":"1"},"split":null}"#;
        let read = read(null, None).unwrap();
        assert_eq!((read.children[0].hi, read.split), (None, None));
        for state in [
            "",
            "{}",
            r#"{"children":[],"next":-1,"version":{"$u64":"1"}}"#,
        ] {
            let mut db = typescripts(state, None);
            assert_eq!(take_over(&mut db), Ok(true), "{state}");
            assert!(stored(&mut db).is_none(), "{state}");
        }
    }

    #[test]
    fn this_sdks_own_tables_and_a_new_pusher_are_left_alone() {
        let mut db = Db::new();
        assert_eq!(take_over(&mut db), Ok(false));
        for table in PATTERN.tables {
            db.exec(table.ddl, &[]).unwrap();
        }
        assert_eq!(take_over(&mut db), Ok(false));
    }
}
