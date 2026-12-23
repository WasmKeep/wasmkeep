//! The keeper (ADR 0049, sections 1 and 5): it owns the directory's map, so
//! it is the only actor that changes it, and it grants one change per map at
//! a time. A request is its shard's own counter: the keeper answers the
//! last request of each shard as it first did, refusals included, and
//! refuses any older one, so a `begin` that runs late never takes the lock.
use super::change::{Ask, Kind, end};
use super::node::{Db, Dir, Env, blob, corrupt, flush, i, int, sql, text, transaction};
use super::*;
use crate::Value;

/// Grants kept for `status` (and always each shard's last request).
const KEPT: u64 = 256;
/// Changes `status` lists.
const LISTED: u64 = 64;

/// The keeper's tables, in the form `wasmkeep_schema` names.
pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
    name: "shard.keeper",
    version: 1,
    tables: &[
        crate::schema::Table {
            name: "wasmkeep_shard_keeper",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_keeper (id INTEGER PRIMARY KEY CHECK (id = 1), directory TEXT NOT NULL, next_shard INTEGER NOT NULL, next_op INTEGER NOT NULL, current INTEGER, last_ended INTEGER NOT NULL)",
            columns: &[
                ("id", "INTEGER"),
                ("directory", "TEXT"),
                ("next_shard", "INTEGER"),
                ("next_op", "INTEGER"),
                ("current", "INTEGER"),
                ("last_ended", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_grants",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, request INTEGER NOT NULL, caller TEXT NOT NULL, args BLOB NOT NULL, status INTEGER NOT NULL, answer BLOB NOT NULL, op INTEGER, state TEXT NOT NULL, change BLOB, target TEXT, version INTEGER, begun INTEGER NOT NULL, ended INTEGER, UNIQUE (caller, request))",
            columns: &[
                ("seq", "INTEGER"),
                ("request", "INTEGER"),
                ("caller", "TEXT"),
                ("args", "BLOB"),
                ("status", "INTEGER"),
                ("answer", "BLOB"),
                ("op", "INTEGER"),
                ("state", "TEXT"),
                ("change", "BLOB"),
                ("target", "TEXT"),
                ("version", "INTEGER"),
                ("begun", "INTEGER"),
                ("ended", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_callers",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_callers (caller TEXT PRIMARY KEY, last INTEGER NOT NULL)",
            columns: &[("caller", "TEXT"), ("last", "INTEGER")],
        },
    ],
};

pub(crate) fn init(db: &mut dyn Db) -> Result<(), Error> {
    crate::schema::ensure(&mut crate::schema::ShardDb(db), &PATTERN).map_err(sql)?;
    for t in PATTERN.tables {
        db.exec(t.ddl, &[]).map_err(sql)?;
    }
    super::auto::init(db)
}

pub(crate) struct Keeper {
    pub(crate) directory: String,
    pub(crate) next_shard: u64,
    pub(crate) next_op: u64,
    /// The `seq` of the grant in progress.
    pub(crate) current: Option<u64>,
    pub(crate) last_ended: u64,
}
/// The keeper's counters, for the policy's alarm.
pub(crate) fn numbers(db: &mut dyn Db) -> Result<Option<Keeper>, Error> {
    load(db)
}
fn load(db: &mut dyn Db) -> Result<Option<Keeper>, Error> {
    let rows = db
        .query(
            "SELECT directory, next_shard, next_op, current, last_ended FROM wasmkeep_shard_keeper WHERE id = 1",
            &[],
        )
        .map_err(sql)?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    Ok(Some(Keeper {
        directory: text(r.first()).ok_or_else(corrupt)?,
        next_shard: int(r.get(1)).ok_or_else(corrupt)?,
        next_op: int(r.get(2)).ok_or_else(corrupt)?,
        current: int(r.get(3)),
        last_ended: int(r.get(4)).ok_or_else(corrupt)?,
    }))
}
fn save(db: &mut dyn Db, k: &Keeper) -> Result<(), Error> {
    db.exec(
        "INSERT OR REPLACE INTO wasmkeep_shard_keeper (id, directory, next_shard, next_op, current, last_ended) VALUES (1, ?1, ?2, ?3, ?4, ?5)",
        &[
            Value::Text(k.directory.clone()),
            i(k.next_shard),
            i(k.next_op),
            k.current.map_or(Value::Null, i),
            i(k.last_ended),
        ],
    )
    .map_err(sql)?;
    Ok(())
}
struct Grant {
    seq: u64,
    caller: String,
    args: Vec<u8>,
    status: u16,
    answer: Vec<u8>,
    op: Option<u64>,
    state: String,
    change: Option<directory::Change>,
    version: Option<u64>,
    target: Option<String>,
}
fn grant_where(db: &mut dyn Db, filter: &str, key: &[Value]) -> Result<Option<Grant>, Error> {
    let rows = db
        .query(
            &format!("SELECT seq, caller, args, status, answer, op, state, change, version, target FROM wasmkeep_shard_grants WHERE {filter}"),
            key,
        )
        .map_err(sql)?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    Ok(Some(Grant {
        seq: int(r.first()).ok_or_else(corrupt)?,
        caller: text(r.get(1)).ok_or_else(corrupt)?,
        args: blob(r.get(2)).ok_or_else(corrupt)?,
        status: u16::try_from(int(r.get(3)).ok_or_else(corrupt)?).map_err(|_| corrupt())?,
        answer: blob(r.get(4)).ok_or_else(corrupt)?,
        op: int(r.get(5)),
        state: text(r.get(6)).ok_or_else(corrupt)?,
        change: blob(r.get(7)).map(|b| decode_change(&b)).transpose()?,
        version: int(r.get(8)),
        target: text(r.get(9)),
    }))
}
fn encode_change(c: &directory::Change) -> Vec<u8> {
    let mut w = Writer::default();
    match c {
        directory::Change::Split {
            lo,
            at,
            target,
            expect,
            op,
            ..
        } => {
            w.u64(0)
                .u64(*lo)
                .u64(*at)
                .bytes(target.as_bytes())
                .u64(*expect)
                .bytes(op.as_bytes());
        }
        directory::Change::Merge {
            lo,
            keep,
            expect,
            op,
        } => {
            w.u64(1)
                .u64(*lo)
                .u64(u64::from(*keep == directory::Keep::Right))
                .bytes(b"")
                .u64(*expect)
                .bytes(op.as_bytes());
        }
    }
    w.finish()
}
fn decode_change(b: &[u8]) -> Result<directory::Change, Error> {
    let mut r = Reader::new(b);
    let n = |r: &mut Reader<'_>| r.u64().ok_or_else(corrupt);
    let s = |r: &mut Reader<'_>| {
        String::from_utf8(r.bytes().ok_or_else(corrupt)?.to_vec()).map_err(|_| corrupt())
    };
    let kind = n(&mut r)?;
    let lo = n(&mut r)?;
    let x = n(&mut r)?;
    let target = s(&mut r)?;
    let expect = n(&mut r)?;
    let op = s(&mut r)?;
    Ok(if kind == 0 {
        directory::Change::Split {
            lo,
            at: x,
            target,
            meta: Vec::new(),
            expect,
            op,
        }
    } else {
        directory::Change::Merge {
            lo,
            keep: if x == 1 {
                directory::Keep::Right
            } else {
                directory::Keep::Left
            },
            expect,
            op,
        }
    })
}
fn reply(status: u16, s: &str) -> (u16, Vec<u8>) {
    (status, format!("{s}\n").into_bytes())
}
/// Answers once the bucket holds what the answer rests on.
fn flushed(db: &mut dyn Db, answer: (u16, Vec<u8>)) -> Result<(u16, Vec<u8>), Error> {
    if flush(db)? {
        Ok(answer)
    } else {
        Ok(reply(503, "not durable: still uploading"))
    }
}

pub(crate) fn serve<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    caller: &str,
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    let me = env.me();
    let Ok(Role::Keeper { map }) = Role::parse(&me.name) else {
        return None;
    };
    let names = Names::new(&me.class, &map);
    // The caller as `class/name` in this tenant.
    let local = caller
        .strip_prefix(&format!("{}/", me.tenant))
        .unwrap_or("")
        .to_owned();
    let result = match op {
        "setup" => setup(env, dir, &names, body),
        "begin" => begin(env, dir, &names, &local, body),
        "commit" => commit(env, dir, &local, body),
        "end" => end_grant(env, &local, body),
        "named" => named(env, dir, body),
        "status" => status(env),
        "raise" => held(env, &map).and_then(|()| raise(env, body)),
        "abandon" => held(env, &map).and_then(|()| abandon(env, body)),
        "auto" => super::auto::auto(env, dir, body),
        "policy" => super::auto::policy(env),
        _ => return None,
    };
    // A3: a policy `on` never stays without an alarm.
    let result = result.and_then(|r| super::auto::wake(env).map(|()| r));
    Some(match result {
        Ok(r) => r,
        Err(Error::Forbidden) => reply(403, "forbidden"),
        Err(Error::Conflict) => reply(409, "conflict: the map belongs to another actor"),
        Err(Error::Invalid(m)) => reply(400, &m),
        Err(Error::Refused(m)) => reply(409, &format!("refused: {m}")),
        Err(e) => reply(500, &e.to_string()),
    })
}
/// A repair's calls are served only while the hold names the map.
fn held<E: Env>(env: &mut E, map: &str) -> Result<(), Error> {
    if env
        .var(super::node::HOLD_VAR)
        .is_some_and(|v| super::node::hold_names(&v, map))
    {
        Ok(())
    } else {
        Err(Error::Refused(
            "repair runs only while the map is held".into(),
        ))
    }
}
/// A repair's first step (ADR 0049, section 9): the counters raised past
/// every `op` the shards have seen and every shard number the bucket
/// holds, so that a keeper put back by a restore never issues one twice.
fn raise<E: Env>(env: &mut E, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let (op, shard) = (r.u64().ok_or_else(invalid)?, r.u64().ok_or_else(invalid)?);
    end(&r);
    let Some(mut k) = load(env)? else {
        return Ok(reply(409, "refused: the map is not set up"));
    };
    k.next_op = k.next_op.max(op.saturating_add(1));
    k.next_shard = k.next_shard.max(shard);
    save(env, &k)?;
    flushed(env, reply(200, "raised"))
}
/// A repair's step: ends the grant whose source has no change (the source
/// was put back before it), as its `end` would.
fn abandon<E: Env>(env: &mut E, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let op = op_body(body)?;
    let Some(mut k) = load(env)? else {
        return Ok(reply(409, "refused: the map is not set up"));
    };
    let current = match k.current {
        Some(seq) => grant_where(env, "seq = ?1", &[i(seq)])?,
        None => None,
    };
    match current {
        Some(g) if g.op == Some(op) => {
            let now = env.now_ms();
            k.current = None;
            k.last_ended = k.last_ended.max(op);
            transaction(env, false, |db| {
                db.exec(
                    "UPDATE wasmkeep_shard_grants SET state = 'ended', ended = ?1 WHERE seq = ?2",
                    &[i(now), i(g.seq)],
                )
                .map_err(sql)?;
                super::auto::on_end(db, op, false, "abandoned by a repair", now)?;
                save(db, &k)
            })?;
            flushed(env, reply(200, "ended"))
        }
        _ if op > 0 && op < k.next_op => flushed(env, reply(200, "ended")),
        _ => Ok(reply(409, "stale: the keeper never issued that op")),
    }
}
/// Creates the map naming shard `0` (repeated, it changes nothing) and
/// records the directory's class; answers the entry count.
fn setup<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    names: &Names,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let (n, directory_class) = decode_setup(body)?;
    check_shape(n)?;
    let names = names.clone().with_directory_class(&directory_class);
    names.validate()?;
    if let Some(k) = load(env)?
        && k.directory != names.directory()
    {
        return Err(Error::Invalid(format!(
            "the map is published in {}",
            k.directory
        )));
    }
    let map = match dir.create(&names.directory(), &names.shard(0)) {
        Ok(map) => map,
        Err(directory::Error::Conflict(_)) => return Err(Error::Conflict),
        Err(e) => return Err(e.into()),
    };
    if load(env)?.is_none() {
        save(
            env,
            &Keeper {
                directory: names.directory(),
                next_shard: 1,
                next_op: 1,
                current: None,
                last_ended: 0,
            },
        )?;
    }
    let mut w = Writer::default();
    w.u64(map.entries.len() as u64);
    flushed(env, (200, w.finish()))
}
/// Checks an asked change against the published map: the caller must own
/// the entry. Returns the directory's change (without `op`), the target and
/// the shard number it uses up, or why it is refused.
fn plan(
    names: &Names,
    map: &Map,
    caller: &str,
    ask: &Ask,
    next_shard: u64,
) -> Result<(Option<directory::Change>, String, u64), String> {
    if ask.kind == Kind::Move {
        // A repair's move: the range lies in one entry, which names
        // another shard of the map; the map does not change.
        let e = map
            .entries
            .iter()
            .find(|e| {
                e.lo <= ask.lo
                    && match (ask.hi, e.hi) {
                        (_, None) => true,
                        (None, Some(_)) => false,
                        (Some(a), Some(b)) => a <= b,
                    }
            })
            .ok_or("the map has no entry holding that range")?;
        if e.target == caller || names.shard_number(&e.target).is_none() {
            return Err("the map does not give that range to another shard".into());
        }
        return Ok((None, e.target.clone(), next_shard));
    }
    let idx = map
        .entries
        .iter()
        .position(|e| e.lo == ask.lo && e.hi == ask.hi)
        .ok_or("the map has no such entry")?;
    match ask.kind {
        Kind::Split { at } => {
            if map.entries[idx].target != caller {
                return Err("the entry is not the caller's".into());
            }
            if map.entries.len() >= directory::MAX_ENTRIES {
                return Err("the map is full".into());
            }
            let highest = map
                .entries
                .iter()
                .filter_map(|e| names.shard_number(&e.target))
                .max()
                .unwrap_or(0);
            let n = next_shard.max(highest + 1);
            let target = names.shard(n);
            Ok((
                Some(directory::Change::Split {
                    lo: ask.lo,
                    at,
                    target: target.clone(),
                    meta: Vec::new(),
                    expect: map.version,
                    op: String::new(),
                }),
                target,
                n + 1,
            ))
        }
        Kind::Merge { keep } => {
            // The caller gives its whole entry to its neighbour on `keep`'s
            // side; the directory's merge names the right entry's `lo`.
            let (right, target) = match keep {
                directory::Keep::Left if idx > 0 => (idx, &map.entries[idx - 1]),
                directory::Keep::Right if idx + 1 < map.entries.len() => {
                    (idx + 1, &map.entries[idx + 1])
                }
                _ => return Err("the entry has no neighbour on that side".into()),
            };
            if map.entries[idx].target != caller {
                return Err("the entry is not the caller's".into());
            }
            if target.target == caller {
                return Err("both entries are the caller's".into());
            }
            Ok((
                Some(directory::Change::Merge {
                    lo: map.entries[right].lo,
                    keep: match keep {
                        directory::Keep::Left => directory::Keep::Left,
                        directory::Keep::Right => directory::Keep::Right,
                    },
                    expect: map.version,
                    op: String::new(),
                }),
                target.target.clone(),
                next_shard,
            ))
        }
        Kind::Move => Err("not a change of the map".into()),
    }
}
/// P2 at the keeper. A shard's last request, asked again with the same
/// arguments, gets the recorded answer, whatever it was; an older one is
/// refused.
fn begin<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    names: &Names,
    caller: &str,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let request = r.bytes().ok_or_else(invalid)?;
    let request = u64::from_be_bytes(request.try_into().map_err(|_| invalid())?);
    // The arguments a repeated request must match are the ask's own bytes:
    // a later version's fields after it are ignored here too.
    let before = r.rest();
    let ask = Ask::decode(&mut r)?;
    let args = before[..before.len() - r.rest().len()].to_vec();
    // After the ask: the source's mark of an automatic change (amendment of
    // 2026-12-18, A1), outside the arguments a repeat must match.
    let mark = r.u64().filter(|m| *m > 0);
    end(&r);
    if names.shard_number(caller).is_none() {
        return Err(Error::Forbidden);
    }
    let mine = [Value::Text(caller.into()), i(request)];
    if let Some(g) = grant_where(env, "caller = ?1 AND request = ?2", &mine)? {
        if g.args == args {
            return flushed(env, (g.status, g.answer));
        }
        return Ok(reply(
            409,
            "conflict: that request was made with other arguments",
        ));
    }
    let last = env
        .query(
            "SELECT last FROM wasmkeep_shard_callers WHERE caller = ?1",
            &[Value::Text(caller.into())],
        )
        .map_err(sql)?;
    if int(last.first().and_then(|r| r.first())).is_some_and(|last| request <= last) {
        return Ok(reply(409, "stale: an older request of this shard"));
    }
    let Some(mut k) = load(env)? else {
        return Ok(reply(409, "refused: the map is not set up"));
    };
    let now = env.now_ms();
    // Records the answer and the caller's last request; returns the `seq`.
    let record = |db: &mut dyn Db,
                  k: &Keeper,
                  status: u16,
                  answer: &[u8],
                  op: Option<u64>,
                  state: &str,
                  change: Option<(Option<&directory::Change>, &str)>|
     -> Result<u64, Error> {
        db.exec(
            "INSERT INTO wasmkeep_shard_grants (request, caller, args, status, answer, op, state, change, target, begun) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            &[
                i(request),
                Value::Text(caller.into()),
                Value::Blob(args.clone()),
                i(u64::from(status)),
                Value::Blob(answer.to_vec()),
                op.map_or(Value::Null, i),
                Value::Text(state.into()),
                change
                    .and_then(|c| c.0)
                    .map_or(Value::Null, |c| Value::Blob(encode_change(c))),
                change.map_or(Value::Null, |c| Value::Text(c.1.into())),
                i(now),
            ],
        )
        .map_err(sql)?;
        db.exec(
            "INSERT OR REPLACE INTO wasmkeep_shard_callers (caller, last) VALUES (?1, ?2)",
            &[Value::Text(caller.into()), i(request)],
        )
        .map_err(sql)?;
        let seq = db
            .query(
                "SELECT seq FROM wasmkeep_shard_grants WHERE caller = ?1 AND request = ?2",
                &[Value::Text(caller.into()), i(request)],
            )
            .map_err(sql)?;
        let seq = int(seq.first().and_then(|r| r.first())).ok_or_else(corrupt)?;
        // Evicted by sequence, never the grant in progress or a shard's
        // last request.
        db.exec(
            "DELETE FROM wasmkeep_shard_grants WHERE seq NOT IN (SELECT seq FROM wasmkeep_shard_grants ORDER BY seq DESC LIMIT ?1) AND seq IS NOT ?2 AND seq IS NOT ?3 AND NOT EXISTS (SELECT 1 FROM wasmkeep_shard_callers c WHERE c.caller = wasmkeep_shard_grants.caller AND c.last = wasmkeep_shard_grants.request)",
            &[i(KEPT), k.current.map_or(Value::Null, i), i(seq)],
        )
        .map_err(sql)?;
        save(db, k)?;
        Ok(seq)
    };
    // An automatic change the policy no longer stands behind (A3, step 5).
    if let Some(m) = mark
        && !super::auto::stands_behind(env, caller, m)?
    {
        let answer = b"refused: the policy no longer asks for this change\n".to_vec();
        transaction(env, false, |db| {
            record(db, &k, 409, &answer, None, "refused", None)?;
            super::auto::on_begin(db, caller, mark, None, now)
        })?;
        return flushed(env, (409, answer));
    }
    if let Some(current) = k.current {
        let busy = grant_where(env, "seq = ?1", &[i(current)])?
            .and_then(|g| g.op)
            .map_or("busy".to_owned(), |op| {
                format!("busy: op {op} is in progress")
            });
        let answer = format!("{busy}\n").into_bytes();
        transaction(env, false, |db| {
            record(db, &k, 409, &answer, None, "refused", None)?;
            super::auto::on_begin(db, caller, mark, None, now)
        })?;
        return flushed(env, (409, answer));
    }
    // A move is granted only while the map is held: it is a repair's.
    if ask.kind == Kind::Move && held(env, names.map()).is_err() {
        let answer = b"refused: a move is granted only while the map is held\n".to_vec();
        transaction(env, false, |db| {
            record(db, &k, 409, &answer, None, "refused", None)?;
            super::auto::on_begin(db, caller, mark, None, now)
        })?;
        return flushed(env, (409, answer));
    }
    let map = match dir.entries(&k.directory) {
        Ok(map) => map,
        Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
    };
    let (mut change, target, next_shard) = match plan(names, &map, caller, &ask, k.next_shard) {
        Ok(p) => p,
        Err(why) => {
            let answer = format!("refused: {why}\n").into_bytes();
            transaction(env, false, |db| {
                record(db, &k, 409, &answer, None, "refused", None)?;
                super::auto::on_begin(db, caller, mark, None, now)
            })?;
            return flushed(env, (409, answer));
        }
    };
    let op = k.next_op;
    if let Some(directory::Change::Split { op: o, .. } | directory::Change::Merge { op: o, .. }) =
        &mut change
    {
        *o = op.to_string();
    }
    k.next_op += 1;
    k.next_shard = next_shard;
    let mut w = Writer::default();
    w.u64(op).bytes(target.as_bytes()).u64(map.version);
    let answer = w.finish();
    transaction(env, false, |db| {
        let seq = record(
            db,
            &k,
            200,
            &answer,
            Some(op),
            "granted",
            Some((change.as_ref(), &target)),
        )?;
        k.current = Some(seq);
        super::auto::on_begin(db, caller, mark, Some(op), now)?;
        save(db, &k)
    })?;
    flushed(env, (200, answer))
}
/// `setup`'s request: the shard count and the directory's class.
pub(crate) fn decode_setup(body: &[u8]) -> Result<(u64, String), Error> {
    let mut r = Reader::new(body);
    let n = r.u64().ok_or_else(invalid)?;
    let directory_class =
        String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())?;
    end(&r);
    Ok((n, directory_class))
}
fn op_body(body: &[u8]) -> Result<u64, Error> {
    let mut r = Reader::new(body);
    let op = r.u64().ok_or_else(invalid)?;
    end(&r);
    Ok(op)
}
fn version_answer(v: u64) -> (u16, Vec<u8>) {
    let mut w = Writer::default();
    w.u64(v);
    (200, w.finish())
}
/// P6 at the keeper: the directory's change with the recorded `expect` and
/// `op`. A `409` from the directory means "not applied, and never at this
/// `expect`": the grant is recorded as failed.
fn commit<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    caller: &str,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let op = op_body(body)?;
    let Some(g) = grant_where(env, "op = ?1", &[i(op)])? else {
        return Ok(reply(409, "stale: no such change"));
    };
    if g.caller != caller {
        return Ok(reply(409, "stale: not the change's source"));
    }
    let answered = match g.state.as_str() {
        "granted" => None,
        "committed" => Some(version_answer(g.version.ok_or_else(corrupt)?)),
        "failed" => return flushed(env, reply(409, "failed")),
        _ => return Ok(reply(409, "stale: the change has ended")),
    };
    let Some(k) = load(env)? else {
        return Err(corrupt());
    };
    let current = k.current == Some(g.seq);
    if !current && answered.is_none() {
        return Ok(reply(409, "stale: not the change in progress"));
    }
    let change = g.change.ok_or_else(corrupt)?;
    // Answered before: the same, as long as the map holds the change. A
    // directory put back since has forgotten it, and the target would serve
    // what the map gives to the source: made again (0.18).
    if let Some(answer) = answered {
        let target = g.target.as_deref().unwrap_or_default();
        match dir.entries(&k.directory) {
            Ok(map) if current && !holds(&map, &change, target) => {}
            Ok(_) => return flushed(env, answer),
            Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
        }
    }
    let (state, version, answer) = match dir.change(&k.directory, &change) {
        // The map the directory answers must hold the change: a directory
        // put back by a restore can remember this `op` from a change a
        // keeper put back issued before.
        Ok(map) if !holds(&map, &change, g.target.as_deref().unwrap_or_default()) => {
            ("failed", None, reply(409, "failed"))
        }
        Ok(map) => ("committed", Some(map.version), version_answer(map.version)),
        Err(directory::Error::Conflict(_)) => ("failed", None, reply(409, "failed")),
        Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
    };
    env.exec(
        "UPDATE wasmkeep_shard_grants SET state = ?1, version = ?2 WHERE seq = ?3",
        &[
            Value::Text(state.into()),
            version.map_or(Value::Null, i),
            i(g.seq),
        ],
    )
    .map_err(sql)?;
    flushed(env, answer)
}
/// Which shards the map names for a range, now (0.18): the map's version,
/// then each entry over the range, cut to it. Reads only. A source asks
/// before it gives its range up, or deletes it: a map put back can name it
/// again.
fn named<E: Env, D: Dir>(env: &mut E, dir: &mut D, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let (lo, hi) = Named::ask_of(body).ok_or_else(invalid)?;
    let Some(k) = load(env)? else {
        return Ok(reply(409, "no: this keeper has no map"));
    };
    let map = match dir.entries(&k.directory) {
        Ok(map) => map,
        Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
    };
    let entries = map.entries.iter().filter_map(|e| {
        let from = e.lo.max(lo);
        let to = match (e.hi, hi) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        to.is_none_or(|t| from < t)
            .then(|| (from, to, e.target.clone()))
    });
    let entries = entries.collect();
    let version = map.version;
    Ok((200, Named { version, entries }.encode()))
}
/// `named`'s answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Named {
    pub version: u64,
    pub entries: Vec<(u64, Option<u64>, String)>,
}
impl Named {
    /// The question: a range, its end `0` for the last point.
    pub(crate) fn ask(lo: u64, hi: Option<u64>) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(lo).u64(hi.unwrap_or(0));
        w.finish()
    }
    fn ask_of(body: &[u8]) -> Option<(u64, Option<u64>)> {
        let mut r = Reader::new(body);
        let (lo, hi) = (r.u64()?, r.u64()?);
        let hi = (hi > 0).then_some(hi);
        hi.is_none_or(|h| lo < h).then_some((lo, hi))
    }
    fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.version).u64(self.entries.len() as u64);
        for (lo, hi, target) in &self.entries {
            w.u64(*lo).u64(hi.unwrap_or(0)).bytes(target.as_bytes());
        }
        w.finish()
    }
    pub(crate) fn decode(body: &[u8]) -> Option<Self> {
        let mut r = Reader::new(body);
        let (version, n) = (r.u64()?, r.u64()?);
        let mut entries = Vec::new();
        for _ in 0..n {
            let (lo, hi) = (r.u64()?, r.u64()?);
            let target = String::from_utf8(r.bytes()?.to_vec()).ok()?;
            entries.push((lo, (hi > 0).then_some(hi), target));
        }
        Some(Self { version, entries })
    }
}
/// Whether `map` holds `change`: a split's new entry; a merge's entry gone
/// and its range given to the change's `target` (#686: a map without the
/// entry, whose range some other change gave elsewhere, does not hold it).
fn holds(map: &Map, change: &directory::Change, target: &str) -> bool {
    match change {
        directory::Change::Split { at, target, .. } => map
            .entries
            .iter()
            .any(|e| e.lo == *at && e.target == *target),
        directory::Change::Merge { lo, .. } => {
            !map.entries.iter().any(|e| e.lo == *lo)
                && map.lookup(*lo).is_some_and(|e| e.target == target)
        }
    }
}

#[cfg(test)]
mod holds_tests {
    use super::*;

    fn entry(lo: u64, hi: Option<u64>, target: &str) -> directory::Entry {
        directory::Entry {
            lo,
            hi,
            target: target.into(),
            version: 1,
            meta: Vec::new(),
        }
    }
    fn map(entries: Vec<directory::Entry>) -> Map {
        Map {
            version: 3,
            entries,
        }
    }

    /// #686: a merge's map must give the merged range to the change's
    /// target, not only have lost the right entry's `lo`.
    #[test]
    fn a_merge_holds_only_when_the_target_has_the_range() {
        let merge = directory::Change::Merge {
            lo: 100,
            keep: directory::Keep::Left,
            expect: 2,
            op: "7".into(),
        };
        let merged = map(vec![entry(0, None, "kv/m.0")]);
        assert!(holds(&merged, &merge, "kv/m.0"));
        // The entry at 100 is gone, but the range went to another shard:
        // a map some other change made, not this one.
        let other = map(vec![
            entry(0, Some(50), "kv/m.0"),
            entry(50, None, "kv/m.4"),
        ]);
        assert!(!holds(&other, &merge, "kv/m.0"));
        assert!(!holds(&merged, &merge, "kv/m.2"));
    }

    #[test]
    fn a_split_holds_its_new_entry() {
        let split = directory::Change::Split {
            lo: 0,
            at: 100,
            target: "kv/m.1".into(),
            meta: Vec::new(),
            expect: 1,
            op: "3".into(),
        };
        let m = map(vec![
            entry(0, Some(100), "kv/m.0"),
            entry(100, None, "kv/m.1"),
        ]);
        assert!(holds(&m, &split, "kv/m.1"));
        let m = map(vec![entry(0, None, "kv/m.0")]);
        assert!(!holds(&m, &split, "kv/m.1"));
    }
}
/// Releases the grant once committed, failed, or cancelled before any
/// commit. Any other `op` the keeper issued has ended already: `ok`.
fn end_grant<E: Env>(env: &mut E, caller: &str, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let op = op_body(body)?;
    // After the op: an automatic change's outcome, for the stop's line.
    let outcome = {
        let mut r = Reader::new(body);
        let _ = r.u64();
        r.bytes()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_default()
    };
    let Some(mut k) = load(env)? else {
        return Ok(reply(409, "stale: no such change"));
    };
    let current = match k.current {
        Some(seq) => grant_where(env, "seq = ?1", &[i(seq)])?,
        None => None,
    };
    match current {
        Some(g) if g.op == Some(op) => {
            if g.caller != caller {
                return Ok(reply(409, "stale: not the change's source"));
            }
            let committed = g.state == "committed";
            let now = env.now_ms();
            k.current = None;
            k.last_ended = k.last_ended.max(op);
            transaction(env, false, |db| {
                db.exec(
                    "UPDATE wasmkeep_shard_grants SET state = 'ended', ended = ?1 WHERE seq = ?2",
                    &[i(now), i(g.seq)],
                )
                .map_err(sql)?;
                super::auto::on_end(db, op, committed, &outcome, now)?;
                save(db, &k)
            })?;
            flushed(env, reply(200, "ended"))
        }
        _ if op > 0 && op < k.next_op => flushed(env, reply(200, "ended")),
        _ => Ok(reply(409, "stale: the keeper never issued that op")),
    }
}
/// A change as the keeper lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Granted {
    pub op: u64,
    pub source: String,
    pub target: String,
    /// `granted`, `committed`, `failed` or `ended`.
    pub state: String,
    pub begun: u64,
    pub ended: Option<u64>,
}
/// The keeper's `status`: the change in progress and the last changes, with
/// their begin and end times (to choose a restore point, section 9).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KeeperStatus {
    pub current: Option<Granted>,
    pub last_ended: u64,
    pub changes: Vec<Granted>,
}
fn put_granted(w: &mut Writer, g: &Granted) {
    w.u64(g.op)
        .bytes(g.source.as_bytes())
        .bytes(g.target.as_bytes())
        .bytes(g.state.as_bytes())
        .u64(g.begun)
        .u64(g.ended.map_or(0, |e| e + 1));
}
fn get_granted(r: &mut Reader<'_>) -> Result<Granted, Error> {
    let s = |r: &mut Reader<'_>| {
        String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())
    };
    Ok(Granted {
        op: r.u64().ok_or_else(invalid)?,
        source: s(r)?,
        target: s(r)?,
        state: s(r)?,
        begun: r.u64().ok_or_else(invalid)?,
        ended: r.u64().ok_or_else(invalid)?.checked_sub(1),
    })
}
impl KeeperStatus {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        match &self.current {
            None => {
                w.u64(0);
            }
            Some(g) => {
                w.u64(1);
                put_granted(&mut w, g);
            }
        }
        w.u64(self.last_ended);
        w.u64(self.changes.len() as u64);
        for g in &self.changes {
            put_granted(&mut w, g);
        }
        w.finish()
    }
    pub(crate) fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        let current = match r.u64().ok_or_else(invalid)? {
            0 => None,
            _ => Some(get_granted(&mut r)?),
        };
        let last_ended = r.u64().ok_or_else(invalid)?;
        let n = r.u64().ok_or_else(invalid)?;
        let mut changes = Vec::new();
        for _ in 0..n.min(LISTED) {
            changes.push(get_granted(&mut r)?);
        }
        end(&r);
        Ok(Self {
            current,
            last_ended,
            changes,
        })
    }
}
fn status<E: Env>(env: &mut E) -> Result<(u16, Vec<u8>), Error> {
    Ok((200, status_of(env)?.encode()))
}
/// The keeper's status, as `status` answers it.
pub(crate) fn status_of(env: &mut dyn Db) -> Result<KeeperStatus, Error> {
    let k = load(env)?;
    let rows = env
        .query(
            "SELECT op, caller, target, state, begun, ended, seq FROM wasmkeep_shard_grants WHERE op IS NOT NULL ORDER BY op DESC LIMIT ?1",
            &[i(LISTED)],
        )
        .map_err(sql)?;
    let mut current = None;
    let mut changes = Vec::new();
    for r in &rows {
        let g = Granted {
            op: int(r.first()).ok_or_else(corrupt)?,
            source: text(r.get(1)).unwrap_or_default(),
            target: text(r.get(2)).unwrap_or_default(),
            state: text(r.get(3)).unwrap_or_default(),
            begun: int(r.get(4)).unwrap_or(0),
            ended: int(r.get(5)),
        };
        if k.as_ref()
            .and_then(|k| k.current)
            .is_some_and(|c| Some(c) == int(r.get(6)))
        {
            current = Some(g.clone());
        }
        changes.push(g);
    }
    Ok(KeeperStatus {
        current,
        last_ended: k.map_or(0, |k| k.last_ended),
        changes,
    })
}
