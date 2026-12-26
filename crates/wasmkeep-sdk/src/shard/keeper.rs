//! The keeper (ADR 0049, sections 1 and 5): it owns the directory's map, so
//! it is the only actor that changes it, and it grants one change per map at
//! a time. A request is its shard's own counter: the keeper answers the
//! last request of each shard as it first did, refusals included, and
//! refuses any older one, so a `begin` that runs late never takes the lock.
use super::change::{Ask, Kind, end};
use super::node::{Db, Dir, Env, blob, corrupt, flush, i, int, sql, text, transaction};
use super::node::{Note, Open};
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
pub(super) fn decode_change(b: &[u8]) -> Result<directory::Change, Error> {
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
    (caller, from): (&str, &Incarnations),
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
    // One that was put back, or whose directory was, answers for
    // nothing until a repair has confirmed it.
    if matches!(op, "begin" | "commit" | "end" | "named" | "fate") {
        match doubts(env, dir) {
            Ok(None) => {}
            Ok(Some(why)) => return Some(reply(503, why)),
            Err(e) => return Some(reply(500, &e.to_string())),
        }
    }
    // Not answered at all before that is settled: the source would act on it.
    if let Err(e) = hears(env, dir, (&local, from)) {
        return Some(reply(503, &e.to_string()));
    }
    let result = match op {
        "setup" => setup(env, dir, &names, body),
        "begin" => begin(env, dir, &names, (&local, from), body),
        "commit" => commit(env, dir, &local, body),
        "end" => end_grant(env, dir, &local, body),
        "named" => named(env, dir, &local, body),
        "fate" => fate(env, dir, body),
        // All of it only to a caller that asks for it: one from before 0.16 refuses
        // any byte after the fields that it knows.
        "status" => status_with(env, dir).map(|s| {
            let mut asks = Reader::new(body);
            let body = match (asks.u64(), asks.u64()) {
                (Some(STATUS_MORE), None) => s.encode(),
                (Some(STATUS_MORE), _) => s.encode_with_accepted(),
                _ => s.encode_v1(),
            };
            (200, body)
        }),
        "raise" => held(env, &map).and_then(|()| raise(env, dir, body)),
        "abandon" => held(env, &map).and_then(|()| abandon(env, dir, body)),
        // `accept` is that of 0.19, which did not say which rows: not known here,
        // so that it is asked for again.
        "accept-exactly" => held(env, &map).and_then(|()| accept(env, body)),
        "auto" => super::auto::auto(env, dir, body),
        "policy" => super::auto::policy(env),
        _ => return None,
    };
    // A3: a policy `on` never stays without an alarm.
    let result = result.and_then(|r| super::auto::wake(env).map(|()| r));
    Some(match result {
        Ok(r) => r,
        Err(Error::Forbidden(m)) => reply(403, &m),
        Err(Error::Conflict(m)) => reply(409, &m),
        Err(Error::Invalid(m)) => reply(400, &m),
        Err(Error::Refused(m)) => reply(409, &format!("refused: {m}")),
        Err(e) => reply(500, &e.to_string()),
    })
}
/// Whether this keeper may answer for the map, as the directory gives it now.
pub(crate) fn trusted<E: Env, D: Dir>(env: &mut E, dir: &mut D) -> Result<bool, Error> {
    Ok(doubts(env, dir)?.is_none())
}
/// What an unconfirmed keeper answers. A shard that ends its change goes on without an
/// answer then, and not where the directory is only slow.
pub(crate) const UNCONFIRMED: &str = "not confirmed: hold the map and repair it";
/// Why it may not, if so.
fn doubts<E: Env, D: Dir>(env: &mut E, dir: &mut D) -> Result<Option<&'static str>, Error> {
    let confirmed = match load(env)?.map(|k| known(dir, &k.directory)) {
        None => super::life::confirmed(env, 0, None)?,
        Some(Err(_)) => return Ok(Some("the directory did not answer")),
        Some(Ok((map, _, life))) => {
            super::life::confirmed(env, map.version, life.as_ref().map(|l| l.as_deref()))?
        }
    };
    Ok((!confirmed).then_some(UNCONFIRMED))
}
/// The map, and the incarnation of the directory that gives it: `None` from one
/// before the question.
#[allow(clippy::type_complexity, reason = "one answer")]
fn known<D: Dir>(
    dir: &mut D,
    directory: &str,
) -> Result<(Map, Note, Option<Option<String>>), directory::Error> {
    match dir.named(directory) {
        Err(directory::Error::NotFound(_)) => Ok((dir.entries(directory)?, Note::Older, None)),
        r => r.map(|(map, note, life)| (map, note, Some(life))),
    }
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
fn raise<E: Env, D: Dir>(env: &mut E, dir: &mut D, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let raise = super::repair::Raise::decode(body).ok_or_else(invalid)?;
    let Some(mut k) = load(env)? else {
        return Ok(reply(409, "refused: the map is not set up"));
    };
    // The directory first, each call one that may be made again.
    let confirmed = match &raise.read {
        // From before the confirmation: the counters, and nothing else.
        None => None,
        Some(read) => {
            let (map, note, life) = match dir.named(&k.directory) {
                Err(directory::Error::NotFound(_))
                    if matches!(
                        dir.entries(&k.directory),
                        Err(directory::Error::NotFound(_))
                    ) =>
                {
                    return Ok(reply(
                        409,
                        "refused: the directory has no map: set the map up, then repair again",
                    ));
                }
                Err(directory::Error::NotFound(_)) => {
                    return Ok(reply(
                        409,
                        "refused: the directory still runs the version before; repair again once the deploy has reached it",
                    ));
                }
                Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
                Ok(m) => m,
            };
            if read.map != map.version {
                return Ok(reply(409, "refused: the map is not the one that was read"));
            }
            // Put back since the shards were read: the plan was for another map.
            let Some(life) = life else {
                return Ok(reply(503, super::life::NO_WORD));
            };
            if read.keeper.is_some() && read.keeper != env.incarnation() {
                return Ok(reply(
                    409,
                    "refused: the keeper was put back since it was read",
                ));
            }
            if read.directory.as_ref() != Some(&life) {
                return Ok(reply(
                    409,
                    "refused: the directory was put back since it was read",
                ));
            }
            // What a shard is in still runs. Another one has ended, and nobody
            // is left to say so.
            let runs = |op: u64| read.runs.as_ref().filter(|o| o.op == op);
            let said = match &note {
                Note::Open(o) if runs(o.op).is_none() => settle(dir, &k.directory, o.op),
                // No shard is in a change of another owner.
                Note::Unknown { op, name } => dir.note(&k.directory, name, op.and_then(runs)),
                _ => Ok(()),
            };
            if let Err(e) = said {
                return Ok(reply(503, &format!("the directory did not answer: {e}")));
            }
            Some((map.version, life))
        }
    };
    // Past every number that is known, and past the clock: one that was given
    // before can have been put back out of every actor's mind, and come again
    // with a later restore of one of them.
    k.next_op = k.next_op.max(raise.op.saturating_add(1));
    if raise.read.is_some() {
        k.next_op = k.next_op.max(env.now_ms());
    }
    k.next_shard = k.next_shard.max(raise.shard);
    let read = raise.read.as_ref();
    let takes = read.and_then(|r| Some((r.runs.as_ref()?, r.takes.as_deref()?, r.map)));
    let now = env.now_ms();
    transaction(env, false, |db| {
        if let Some((open, life, version)) = takes {
            take(db, &mut k, open, (life, version), now)?;
        }
        save(db, &k)?;
        confirmed.map_or(Ok(()), |(v, d)| super::life::confirm(db, v, &d))
    })?;
    flushed(env, reply(200, "raised"))
}
/// What an operator accepted of a list of newer rows, as the repair has just read
/// them. Nothing here looks at whether it still holds: a list of other rows, or of
/// another incarnation, does not match ([`super::newer::not_accepted`]).
fn accept<E: Env>(env: &mut E, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let new = super::newer::get(&mut Reader::new(body)).ok_or_else(invalid)?;
    let mut all = accepted(env)?;
    all.retain(|a| !new.iter().any(|n| super::newer::touches(n, a)));
    all.extend(new);
    let from = all.len().saturating_sub(200);
    let mut w = Writer::default();
    super::newer::put(&mut w, &all[from..]);
    env.exec(
        "INSERT OR REPLACE INTO wasmkeep_shard_accepted (id, list) VALUES (1, ?1)",
        &[Value::Blob(w.finish())],
    )
    .map_err(sql)?;
    flushed(env, reply(200, "accepted"))
}
fn accepted(db: &mut dyn Db) -> Result<Vec<super::newer::Newer>, Error> {
    let rows = db
        .query("SELECT list FROM wasmkeep_shard_accepted WHERE id = 1", &[])
        .map_err(sql)?;
    let list = rows.first().and_then(|r| super::node::blob(r.first()));
    Ok(list
        .and_then(|b| super::newer::get(&mut Reader::new(&b)))
        .unwrap_or_default())
}
/// A repair's step: ends the grant whose source has no change (the source
/// was put back before it), as its `end` would.
/// The state of a change that a repair had this keeper take over ([`take`]), as its
/// `status` says it.
pub(crate) const TAKEN: &str = "taken";
/// A keeper that was put back takes a change for its own that the map holds and a source
/// still drives: every other one is `busy` until that ends, as it was before. Not if it
/// is in another: a repair ends that first, and raises again.
fn take(
    db: &mut dyn Db,
    k: &mut Keeper,
    open: &Open,
    (life, version): (&str, u64),
    now: u64,
) -> Result<(), Error> {
    if k.current.is_some() {
        return Ok(());
    }
    if let Some(g) = grant_where(db, "op = ?1", &[i(open.op)])? {
        // It ended here, by a repair that did not end it at its source.
        if g.caller == open.source && g.target.as_ref() == Some(&open.target) {
            db.exec(
                "UPDATE wasmkeep_shard_grants SET state = 'committed', version = ?1, ended = NULL WHERE seq = ?2",
                &[i(version), i(g.seq)],
            )
            .map_err(sql)?;
            k.current = Some(g.seq);
        }
        return Ok(());
    }
    // A request that no shard makes, so that none gets this as its answer. No change of
    // the map: it is made.
    let request = i64::try_from(open.op).map_or(i64::MIN, |op| -op);
    db.exec(
        "INSERT INTO wasmkeep_shard_grants (request, caller, args, status, answer, op, state, target, version, begun) VALUES (?1, ?2, x'', 409, x'', ?3, 'committed', ?4, ?5, ?6)",
        &[
            Value::Integer(request),
            Value::Text(open.source.clone()),
            i(open.op),
            Value::Text(open.target.clone()),
            i(version),
            i(now),
        ],
    )
    .map_err(sql)?;
    let g = grant_where(db, "op = ?1", &[i(open.op)])?.ok_or_else(corrupt)?;
    k.current = Some(g.seq);
    if !life.is_empty() {
        let q = "INSERT OR REPLACE INTO wasmkeep_shard_grant_life (op, life) VALUES (?1, ?2)";
        let life = Value::Text(life.into());
        db.exec(q, &[i(open.op), life]).map_err(sql)?;
    }
    Ok(())
}
fn abandon<E: Env, D: Dir>(env: &mut E, dir: &mut D, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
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
            // As in [`hears`]: a call for its commit can still come. One to a
            // directory from before 0.19 does not under the hold: it would be older
            // than the 31 s that an operator waits. The map may hold the change
            // already (a source put back past its commit): then its note goes, or
            // the map would say for ever that it runs.
            let settled = if g.state == "committed" {
                Ok(())
            } else {
                match fence(env, dir, &k.directory, &g) {
                    Err(directory::Error::NotFound(_)) => Ok(()),
                    r => r.map(drop),
                }
            };
            let settled = settled.and_then(|()| settle(dir, &k.directory, op));
            if let Err(e) = settled {
                return Ok(reply(503, &format!("the directory did not answer: {e}")));
            }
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
/// The answer to a `setup` over a map that looks new, by a keeper that has none:
/// nothing is stored yet.
pub(crate) const ASK_FIRST_SHARD: &str = "ask the first shard whether the map has lived, then set up again with its answer: an SDK from 0.19 does so by itself";
/// Creates the map naming shard `0` (repeated, it changes nothing) and
/// records the directory's class; answers the entry count.
fn setup<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    names: &Names,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let (n, directory_class, lived) = decode_setup(body)?;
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
        Err(directory::Error::Conflict(_)) => {
            return Err(Error::Conflict(
                "conflict: the map belongs to another actor".into(),
            ));
        }
        Err(e) => return Err(e.into()),
    };
    if load(env)?.is_none() {
        // Version 1 with one entry is also a map in which every change was
        // cancelled, and one set up again after its directory was deleted. The
        // first shard knows better, and whoever sets the map up asks it: in its
        // first event that shard asks this keeper, and the two would wait for
        // each other.
        let new = map.version == 1 && map.entries.len() == 1;
        let virgin = match lived {
            _ if !new => false,
            None => return Ok(reply(409, ASK_FIRST_SHARD)),
            Some(lived) => !lived,
        };
        // Unconfirmed first, then the keeper itself: the two are two commits, and
        // an upload can fall between them. One that died there, the other way
        // round, would come back set up and trusted, and count from 1.
        let doubt = !virgin;
        if doubt {
            super::life::unconfirm(env)?;
        }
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
    (caller, from): (&str, &Incarnations),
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
        return Err(Error::Forbidden("forbidden".into()));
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
    if let Err(e) = dir.named(&k.directory) {
        return Ok(reply(
            503,
            &format!("the directory cannot note a change: {e}"),
        ));
    }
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
        // Durable with the grant, or a later life would pass for this one.
        if let Some(life) = from.caller.as_ref().map(ToString::to_string) {
            let q = "INSERT OR REPLACE INTO wasmkeep_shard_grant_life (op, life) VALUES (?1, ?2)";
            db.exec(q, &[i(op), Value::Text(life)]).map_err(sql)?;
        }
        super::auto::on_begin(db, caller, mark, Some(op), now)?;
        save(db, &k)
    })?;
    flushed(env, (200, answer))
}
/// `setup`'s request: the shard count, the directory's class, and, if it was
/// asked for, whether the first shard says that the map has lived.
pub(crate) fn decode_setup(body: &[u8]) -> Result<(u64, String, Option<bool>), Error> {
    let mut r = Reader::new(body);
    let n = r.u64().ok_or_else(invalid)?;
    let directory_class =
        String::from_utf8(r.bytes().ok_or_else(invalid)?.to_vec()).map_err(|_| invalid())?;
    // From 0.19. Anything else after the class is nothing that is known here.
    let lived = match r.u64() {
        Some(0) => Some(false),
        Some(1) => Some(true),
        _ => None,
    };
    end(&r);
    Ok((n, directory_class, lived))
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
    if k.current != Some(g.seq) {
        return Ok(reply(409, "stale: not the change in progress"));
    }
    let Some(change) = g.change else {
        // Taken over ([`take`]): the map holds it.
        return match answered {
            Some(answer) => flushed(env, answer),
            None => Ok(reply(409, "stale: no change of the map")),
        };
    };
    // Answered before: the same, as long as the map holds the change. A
    // directory put back since has forgotten it, and the target would serve
    // what the map gives to the source: made again (0.19).
    if let Some(answer) = answered {
        let target = g.target.as_deref().unwrap_or_default();
        match dir.entries(&k.directory) {
            Ok(map) if !holds(&map, &change, target) => {}
            Ok(_) => return flushed(env, answer),
            Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
        }
    }
    // The version alone does not say that this is the map the change was made
    // for: put back, a map comes to the same number again by other changes.
    // Not made yet, it is made only if the map gives the source, now, the very
    // entry that it asked for, and a merge the same neighbour.
    let map = match dir.entries(&k.directory) {
        Ok(map) => map,
        Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
    };
    let target = g.target.clone().unwrap_or_default();
    if !holds(&map, &change, &target) {
        let names = Names::new(&env.me().class, &env.me().name);
        let ask = Ask::decode(&mut Reader::new(&g.args))?;
        let same = plan(&names, &map, caller, &ask, 0)
            .is_ok_and(|p| matches!(ask.kind, Kind::Split { .. }) || p.1 == target);
        if !same {
            env.exec(
                "UPDATE wasmkeep_shard_grants SET state = 'failed' WHERE seq = ?1",
                &[i(g.seq)],
            )
            .map_err(sql)?;
            return flushed(env, reply(409, "failed"));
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
    // The version that it made is one it has seen, and in the
    // bucket before the source hears of it: a target opens only after that,
    // so a directory put back behind it is always found out.
    if let Some(version) = version {
        super::life::saw(env, version)?;
    }
    flushed(env, answer)
}
/// Which shards the map names for a range, now (0.19): the map's version,
/// then each entry over the range, cut to it. A source asks
/// before it gives its range up, or deletes it: a map put back can name it
/// again. Reads only, but for a source that serves the range again on this word: it names
/// the change that it ends, which is shut out at the directory first, or was made.
fn named<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    caller: &str,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let (lo, hi, ends) = Named::ask_of(body).ok_or_else(invalid)?;
    let Some(k) = load(env)? else {
        return Ok(reply(409, "no: this keeper has no map"));
    };
    let current = match (ends, k.current) {
        (Some(_), Some(seq)) => grant_where(env, "seq = ?1", &[i(seq)])?,
        _ => None,
    };
    // Committed too: made again after its directory was put back, that call can be late.
    let runs = |g: &Grant| matches!(g.state.as_str(), "granted" | "committed");
    let current =
        current.filter(|g| (g.op == ends || ends == Some(0)) && g.caller == caller && runs(g));
    if let Some(g) = current.filter(|g| g.change.is_some()) {
        match fence(env, dir, &k.directory, &g) {
            // It never is now, and the source is told so if it asks for its commit.
            Ok(false) => {
                env.exec(
                    "UPDATE wasmkeep_shard_grants SET state = 'failed' WHERE seq = ?1",
                    &[i(g.seq)],
                )
                .map_err(sql)?;
            }
            // Made: the map says so below. Or a directory from before 0.19, which cannot:
            // no repair confirms a keeper over one.
            Ok(true) | Err(directory::Error::NotFound(_)) => {}
            Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
        }
    }
    let (map, note) = match asked(env, dir, &k) {
        Ok(m) => m,
        Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
    };
    let pending = match note {
        Note::Ended => Pending::Ended,
        Note::Open(o) => Pending::Open(o.op, o.lo, o.hi),
        Note::Unknown { .. } | Note::Older => Pending::Unknown,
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
    let named = Named {
        version,
        entries,
        pending,
    };
    // What `hears` ended may be only here: a shard gives its change up on this
    // word, and a keeper that lost it would hold a grant that nobody drives.
    flushed(env, (200, named.encode()))
}
/// What `named` says of the map's last change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Pending {
    Ended,
    Open(u64, u64, Option<u64>),
    /// Not known. A shard keeps closed, as if one ran.
    Unknown,
}
/// Has the directory shut out the change of a grant that ends without it: whether it
/// was made before. A move of a `repair` changes no map: there is nothing that could
/// come late, and nothing to ask.
fn fence<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    directory: &str,
    g: &Grant,
) -> Result<bool, directory::Error> {
    let (Some(op), Some(change)) = (g.op, &g.change) else {
        return Ok(false);
    };
    let (directory::Change::Split { expect, .. } | directory::Change::Merge { expect, .. }) =
        change;
    let (made, version) = dir.fence(directory, op, *expect)?;
    super::life::saw(env, version).map_err(|e| directory::Error::Call(e.to_string()))?;
    Ok(made)
}
/// Takes the note of an ended change out. A directory from before the note has
/// none, and says that it does not know the question.
fn settle<D: Dir>(dir: &mut D, directory: &str, op: u64) -> Result<(), directory::Error> {
    match dir.settle(directory, op) {
        Err(directory::Error::NotFound(_)) => Ok(()),
        r => r,
    }
}
/// The map and its note, and what this keeper can add to it. It granted every
/// change; one that was put back is not asked before a repair has confirmed it,
/// and none is confirmed at a directory from before the note ([`raise`]).
fn asked<D: Dir>(
    db: &mut dyn Db,
    dir: &mut D,
    k: &Keeper,
) -> Result<(Map, Note), directory::Error> {
    let call = |e: Error| directory::Error::Call(e.to_string());
    let mine = |db: &mut dyn Db, map: &Map| -> Result<Option<(Open, bool)>, Error> {
        let Some(seq) = k.current else {
            return Ok(None);
        };
        let g = grant_where(db, "seq = ?1", &[i(seq)])?;
        Ok(g.and_then(|g| {
            let (op, change, target) = (g.op?, g.change?, g.target?);
            let made = g.state == "committed" || holds(map, &change, &target);
            let (lo, hi) = gave(map, &change);
            let source = g.caller;
            Some((
                Open {
                    op,
                    lo,
                    hi,
                    source,
                    target,
                },
                made,
            ))
        }))
    };
    let (map, note) = match dir.named(&k.directory) {
        Err(directory::Error::NotFound(_)) => {
            let map = dir.entries(&k.directory)?;
            // No change begins there; one that ran before is the keeper's to
            // tell, by the map.
            let open = mine(db, &map).map_err(call)?.filter(|m| m.1);
            return Ok((map, open.map_or(Note::Ended, |(o, _)| Note::Open(o))));
        }
        r => r.map(|(map, note, _)| (map, note))?,
    };
    match note {
        // Not a number: no change that a keeper gave. Whether it has ended is for a
        // repair to say, which reads every shard.
        Note::Unknown { op: None, .. } => Ok((map, note)),
        Note::Unknown { op, name } => {
            let op = op.unwrap_or(0);
            let open = mine(db, &map)
                .map_err(call)?
                .map(|m| m.0)
                .filter(|o| o.op == op);
            if open.is_none() && op > k.last_ended {
                return Ok((map, Note::Unknown { op: Some(op), name }));
            }
            dir.note(&k.directory, &name, open.as_ref())?;
            Ok((map, open.map_or(Note::Ended, Note::Open)))
        }
        // It ended, as this keeper knows: a map of this very version, put back
        // to before the end was noted.
        Note::Open(o) if o.op <= k.last_ended => {
            settle(dir, &k.directory, o.op)?;
            Ok((map, Note::Ended))
        }
        n => Ok((map, n)),
    }
}
fn runs(note: &Note, op: u64) -> bool {
    matches!(note, Note::Open(o) if o.op == op)
}
fn gave(map: &Map, change: &directory::Change) -> (u64, Option<u64>) {
    match change {
        directory::Change::Split { at, .. } => (*at, map.lookup(*at).and_then(|e| e.hi)),
        directory::Change::Merge {
            lo,
            keep: directory::Keep::Left,
            ..
        } => (*lo, map.lookup(*lo).and_then(|e| e.hi)),
        directory::Change::Merge { lo, .. } => (map.lookup(*lo).map_or(0, |e| e.lo), Some(*lo)),
    }
}
/// A call from the source of the grant in progress, in another life
/// than the one that asked for it: it was put back, and is in no change. Not
/// committed, the grant ends, since the map never changed. Committed, the
/// target is told that it is alone with it ([`fate`]).
fn hears<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    (caller, from): (&str, &Incarnations),
) -> Result<(), Error> {
    let Some(life) = from.caller.as_ref().map(ToString::to_string) else {
        return Ok(());
    };
    let Some(mut k) = load(env)? else {
        return Ok(());
    };
    let Some(g) = k.current.map(|seq| grant_where(env, "seq = ?1", &[i(seq)])) else {
        return Ok(());
    };
    let Some(g) = g? else {
        return Ok(());
    };
    let Some(op) = g.op.filter(|_| g.caller == caller) else {
        return Ok(());
    };
    let q = "SELECT life FROM wasmkeep_shard_grant_life WHERE op = ?1";
    let rows = env.query(q, &[i(op)]).map_err(sql)?;
    let Some(began) = rows.first().and_then(|r| text(r.first())) else {
        env.exec(
            "INSERT OR REPLACE INTO wasmkeep_shard_grant_life (op, life) VALUES (?1, ?2)",
            &[i(op), Value::Text(life)],
        )
        .map_err(sql)?;
        return Ok(());
    };
    if began == life {
        return Ok(());
    }
    // Not committed as this keeper knows: but its own call to the directory can
    // still be on its way, from an event that died with its node, and would make
    // the change after the source serves again. So the grant ends only once the
    // directory has shut that change out. One from before 0.19 cannot: nothing
    // ends, and the source hears nothing, until a repair under the hold.
    let made = g.state == "committed"
        || fence(env, dir, &k.directory, &g).map_err(|e| Error::Call(e.to_string()))?;
    if made {
        env.exec(
            "UPDATE wasmkeep_shard_grant_life SET gone = 1 WHERE op = ?1",
            &[i(op)],
        )
        .map_err(sql)?;
        return Ok(());
    }
    let now = env.now_ms();
    k.current = None;
    k.last_ended = k.last_ended.max(op);
    transaction(env, false, |db| {
        db.exec(
            "UPDATE wasmkeep_shard_grants SET state = 'ended', ended = ?1 WHERE seq = ?2",
            &[i(now), i(g.seq)],
        )
        .map_err(sql)?;
        super::auto::on_end(db, op, false, "its source was put back", now)?;
        save(db, &k)
    })
}
fn gone(db: &mut dyn Db, op: u64) -> Result<bool, Error> {
    let q = "SELECT gone FROM wasmkeep_shard_grant_life WHERE op = ?1";
    let rows = db.query(q, &[i(op)]).map_err(sql)?;
    Ok(int(rows.first().and_then(|r| r.first())) == Some(1))
}
/// What became of a change: 0 it has ended, 1 granted, 2 committed,
/// 3 committed and its source put back since.
fn fate<E: Env, D: Dir>(env: &mut E, dir: &mut D, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let op = op_body(body)?;
    let Some(k) = load(env)? else {
        return Ok(reply(409, "no: this keeper has no map"));
    };
    let current = match k.current {
        Some(seq) => grant_where(env, "seq = ?1", &[i(seq)])?,
        None => None,
    };
    let there = match asked(env, dir, &k) {
        Ok((_, note)) => runs(&note, op),
        Err(e) => return Ok(reply(503, &format!("the directory did not answer: {e}"))),
    };
    let fate = match current {
        _ if there => 2 + u64::from(gone(env, op)?),
        Some(g) if g.op == Some(op) => match g.state.as_str() {
            "committed" if gone(env, op)? => 3,
            "committed" => 2,
            _ => 1,
        },
        _ if op > 0 && op < k.next_op => 0,
        _ => return Ok(reply(409, "stale: the keeper never issued that op")),
    };
    let mut w = Writer::default();
    w.u64(fate);
    flushed(env, (200, w.finish()))
}
/// `named`'s answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Named {
    pub version: u64,
    pub entries: Vec<(u64, Option<u64>, String)>,
    /// A change that the map holds and that has not ended.
    pub pending: Pending,
}
impl Named {
    /// The question: a range, its end `0` for the last point.
    pub(crate) fn ask(lo: u64, hi: Option<u64>) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(lo).u64(hi.unwrap_or(0));
        w.finish()
    }
    /// And the change that the caller, its source, ends with the answer; 0: it is in none,
    /// whatever the keeper grants it. A keeper before
    /// 0.20.2 does not read it.
    pub(crate) fn ask_ending(lo: u64, hi: Option<u64>, op: Option<u64>) -> Vec<u8> {
        let mut body = Self::ask(lo, hi);
        body.extend(op.into_iter().flat_map(u64::to_be_bytes));
        body
    }
    fn ask_of(body: &[u8]) -> Option<(u64, Option<u64>, Option<u64>)> {
        let mut r = Reader::new(body);
        let (lo, hi) = (r.u64()?, r.u64()?);
        let hi = (hi > 0).then_some(hi);
        hi.is_none_or(|h| lo < h).then_some((lo, hi, r.u64()))
    }
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.version).u64(self.entries.len() as u64);
        for (lo, hi, target) in &self.entries {
            w.u64(*lo).u64(hi.unwrap_or(0)).bytes(target.as_bytes());
        }
        match self.pending {
            Pending::Ended => w.u64(1),
            Pending::Open(op, lo, hi) => w.u64(2).u64(op).u64(lo).u64(hi.unwrap_or(0)),
            Pending::Unknown => w.u64(3),
        };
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
        // An answer that says nothing of it does not say that none runs.
        let pending = match r.u64() {
            Some(1) => Pending::Ended,
            Some(2) => {
                let (op, lo, hi) = (r.u64()?, r.u64()?, r.u64()?);
                Pending::Open(op, lo, (hi > 0).then_some(hi))
            }
            _ => Pending::Unknown,
        };
        Some(Self {
            version,
            entries,
            pending,
        })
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
/// Whether a source says that its change ended without having moved the range, also
/// after its commit: the directory was put back, and gave the range to it again. One that
/// moved it says `done` and more; one from before 0.17 says nothing.
fn undone(outcome: &str) -> bool {
    !outcome.is_empty() && !outcome.starts_with("done")
}
#[cfg(test)]
#[test]
fn only_a_change_that_moved_its_range_counts_as_made() {
    for (outcome, is) in [
        ("", false),
        ("done", false),
        ("done: gave way, its own range set aside", false),
        ("cancelled", true),
        ("the map gave the range back", true),
    ] {
        assert_eq!(undone(outcome), is, "{outcome}");
    }
}
/// Releases the grant once committed, failed, or cancelled before any
/// commit. Any other `op` the keeper issued has ended already: `ok`.
fn end_grant<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    caller: &str,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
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
            let alone = g.target.as_deref() == Some(caller) && gone(env, op)?;
            if g.caller != caller && !alone {
                return Ok(reply(409, "stale: not the change's source"));
            }
            if let Err(e) = settle(dir, &k.directory, op) {
                return Ok(reply(503, &format!("the directory did not answer: {e}")));
            }
            let committed = g.state == "committed" && !undone(&outcome);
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
        _ if op > 0 && op < k.next_op => {
            // One that this keeper forgot: the map may know it.
            if let Err(e) = settle(dir, &k.directory, op) {
                return Ok(reply(503, &format!("the directory did not answer: {e}")));
            }
            flushed(env, reply(200, "ended"))
        }
        _ => Ok(reply(409, "stale: the keeper never issued that op")),
    }
}
/// A change as the keeper lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Granted {
    pub op: u64,
    pub source: String,
    pub target: String,
    /// `granted`, `committed`, `failed` or `ended`; `taken`: a repair had a keeper that
    /// was put back take over a change that was running.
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
    /// The incarnation of the directory, which `raise` names again.
    pub directory: Option<String>,
    /// The keeper's own.
    pub incarnation: Option<String>,
    /// The lists of newer rows that an operator has accepted. Empty from a keeper
    /// before 0.20.
    pub accepted: Vec<super::newer::Newer>,
    /// The release of its SDK, as [`super::restore::ShardView::sdk`].
    pub sdk: u64,
    /// Put back, or its directory was: a repair confirms it.
    pub unconfirmed: bool,
    /// What the map notes of its last change.
    pub note: Note,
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
/// The body of a `status` that asks a keeper for all that 0.19 says. One before it
/// reads no body there.
pub(crate) const STATUS_MORE: u64 = 19;
/// The body of one that asks for what 0.20 says too: a keeper of 0.19 reads the
/// first number alone.
pub(crate) fn asks_all() -> Vec<u8> {
    [STATUS_MORE, 20].map(u64::to_be_bytes).concat()
}
impl KeeperStatus {
    /// Whether a keeper of 0.19 goes by a directory that knows no note.
    pub(crate) fn old_directory(&self) -> bool {
        self.incarnation.is_some() && self.note == Note::Older
    }
    /// Whether this keeper of 0.19 has no map: nobody has set it up, or it was put back
    /// to before that, or deleted since.
    pub(crate) fn no_map(&self) -> bool {
        self.incarnation.is_some()
            && self.directory.is_none()
            && self.note == Note::Ended
            && self.last_ended == 0
            && self.changes.is_empty()
    }
    /// Whether this keeper asked its directory, and had no answer.
    pub(crate) fn no_directory(&self) -> bool {
        self.unconfirmed
            && self.incarnation.is_some()
            && self.directory.is_none()
            && matches!(self.note, Note::Unknown { op: None, .. })
    }
    /// As every SDK reads it (`wire-vectors.txt`).
    pub(crate) fn encode_v1(&self) -> Vec<u8> {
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
    /// And what a keeper of 0.19 says besides (`wire-019-vectors.txt`).
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(u64::from(self.unconfirmed));
        match &self.note {
            Note::Ended => w.u64(1),
            Note::Open(o) => o.put(w.u64(2)),
            Note::Unknown { op, .. } => w.u64(3).u64(op.unwrap_or(0)),
            Note::Older => w.u64(4),
        };
        w.bytes(self.directory.as_deref().unwrap_or_default().as_bytes());
        w.bytes(self.incarnation.as_deref().unwrap_or_default().as_bytes());
        // Here a keeper of 0.19 says what was accepted, but not of which rows.
        w.u64(0);
        [self.encode_v1(), w.finish()].concat()
    }
    /// And what one of 0.20 says besides, if it is asked.
    pub(crate) fn encode_with_accepted(&self) -> Vec<u8> {
        let mut w = Writer::default();
        super::newer::put(&mut w, &self.accepted);
        w.u64(self.sdk);
        [self.encode(), w.finish()].concat()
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
        Ok(Self {
            current,
            last_ended,
            changes,
            unconfirmed: r.u64() == Some(1),
            note: match r.u64() {
                Some(1) => Note::Ended,
                Some(2) => Note::Open(Open::get(&mut r).ok_or_else(invalid)?),
                Some(3) => Note::Unknown {
                    op: Some(r.u64().ok_or_else(invalid)?).filter(|op| *op > 0),
                    name: String::new(),
                },
                // A keeper from before it says nothing of a note.
                _ => Note::Older,
            },
            directory: r
                .bytes()
                .and_then(|b| String::from_utf8(b.to_vec()).ok())
                .filter(|d| !d.is_empty()),
            incarnation: r
                .bytes()
                .and_then(|b| String::from_utf8(b.to_vec()).ok())
                .filter(|d| !d.is_empty()),
            accepted: super::newer::skip_0_19(&mut r)
                .and_then(|()| super::newer::get(&mut r))
                .unwrap_or_default(),
            sdk: r.u64().unwrap_or(0),
        })
    }
}
impl Open {
    pub(crate) fn put<'w>(&self, w: &'w mut Writer) -> &'w mut Writer {
        w.u64(self.op).u64(self.lo).u64(self.hi.unwrap_or(0));
        w.bytes(self.source.as_bytes())
            .bytes(self.target.as_bytes())
    }
    pub(crate) fn get(r: &mut Reader<'_>) -> Option<Self> {
        let (op, lo, hi) = (r.u64()?, r.u64()?, r.u64()?);
        let name = |r: &mut Reader<'_>| String::from_utf8(r.bytes()?.to_vec()).ok();
        Some(Self {
            op,
            lo,
            hi: (hi > 0).then_some(hi),
            source: name(r)?,
            target: name(r)?,
        })
    }
}
/// [`status_of`], with what the map notes and whether this keeper is confirmed:
/// for `check`, and for the policy's own.
pub(crate) fn status_with<E: Env, D: Dir>(env: &mut E, dir: &mut D) -> Result<KeeperStatus, Error> {
    let mut s = status_of(env)?;
    s.incarnation = env.incarnation();
    s.sdk = super::restore::sdk();
    let Some(k) = load(env)? else {
        // No map here ([`KeeperStatus::no_map`]). One that was put back to before
        // it had one is not confirmed; a new one has nothing to confirm.
        s.unconfirmed = !super::life::confirmed(env, 0, None)?;
        s.note = Note::Ended;
        return Ok(s);
    };
    s.accepted = accepted(env)?;
    // As for every other question to this keeper ([`trusted`]): without the
    // directory's word it is not confirmed. One that was put back answers nobody
    // for a while, and may again by the time that `check` asks it for the map.
    s.unconfirmed = true;
    s.note = Note::Unknown {
        op: None,
        name: String::new(),
    };
    if let Ok((map, note, life)) = known(dir, &k.directory) {
        let says = life.as_ref().map(|l| l.as_deref());
        s.unconfirmed = !super::life::confirmed(env, map.version, says)?;
        s.directory = life.flatten();
        s.note = match note {
            // One that a keeper of before ended: it could not take the note
            // out. The next question to this keeper does.
            Note::Open(o) if !s.unconfirmed && o.op <= k.last_ended => Note::Ended,
            note => note,
        };
    }
    Ok(s)
}
/// The keeper's status, as `status` answers it.
pub(crate) fn status_of(env: &mut dyn Db) -> Result<KeeperStatus, Error> {
    let k = load(env)?;
    let rows = env
        .query(
            "SELECT op, caller, target, CASE WHEN request < 0 AND ended IS NULL THEN 'taken' ELSE state END, begun, ended, seq FROM wasmkeep_shard_grants WHERE op IS NOT NULL ORDER BY op DESC LIMIT ?1",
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
        unconfirmed: false,
        directory: None,
        incarnation: None,
        accepted: Vec::new(),
        sdk: 0,
        note: Note::Older,
    })
}
