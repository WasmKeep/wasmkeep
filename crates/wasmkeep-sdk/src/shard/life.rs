//! A restore brings back rows, not the right to act (ADR 0058, sections 3 and
//! 4). A member of a map stores the incarnation it last ran as, and compares it
//! with the host's in every event before anything else. If they differ, a
//! restore put it back, and it leaves everything. Whoever asks what a shard may
//! serve goes through here ([`settled`]).
use super::change::{self, Side, Step};
use super::node::{Db, Env, i, int, pt, ranges_in, sql, text, transaction};
use super::serve::{Born, Says, To, ask_ending, lay};
use super::*;
use crate::Value;

/// Said by every shard and keeper on a node that does not give an actor its
/// incarnation: it may have been put back, and could not know it.
pub(crate) const NO_WORD: &str = "this node runs a version of WasmKeep before 0.19, which a sharded map needs on every node: upgrade the nodes, or deploy the version before";
/// Apart from the shard's own form, which an SDK before 0.19 opens after a
/// rollback, and leaves this as it is.
pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
    name: "shard.life",
    version: 1,
    tables: &[
        crate::schema::Table {
            name: "wasmkeep_shard_life",
            ddl: TABLE,
            columns: &[
                ("id", "INTEGER"),
                ("own", "TEXT"),
                ("confirmed", "INTEGER"),
                ("map", "INTEGER"),
                ("directory", "TEXT"),
                ("back", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_grant_life",
            ddl: GRANTS,
            columns: &[("op", "INTEGER"), ("life", "TEXT"), ("gone", "INTEGER")],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_accepted",
            ddl: ACCEPTED,
            columns: &[("id", "INTEGER"), ("list", "BLOB")],
        },
    ],
};
const TABLE: &str = "CREATE TABLE IF NOT EXISTS wasmkeep_shard_life (id INTEGER PRIMARY KEY CHECK (id = 1), own TEXT, confirmed INTEGER NOT NULL DEFAULT 1, map INTEGER NOT NULL DEFAULT 0, directory TEXT, back INTEGER NOT NULL DEFAULT 0)";
/// The incarnation of the source of each grant, and whether it was put back.
const GRANTS: &str = "CREATE TABLE IF NOT EXISTS wasmkeep_shard_grant_life (op INTEGER PRIMARY KEY, life TEXT, gone INTEGER NOT NULL DEFAULT 0)";
/// The lists of newer rows that an operator has accepted ([`super::newer`]).
const ACCEPTED: &str = "CREATE TABLE IF NOT EXISTS wasmkeep_shard_accepted (id INTEGER PRIMARY KEY CHECK (id = 1), list BLOB NOT NULL)";
/// Creates the tables: in `on-init`, where a host does not say yet who the actor
/// is.
pub(crate) fn init<E: Env>(env: &mut E) -> Result<(), Error> {
    crate::schema::ensure(&mut crate::schema::ShardDb(env), &PATTERN).map_err(sql)?;
    for t in PATTERN.tables {
        env.exec(t.ddl, &[]).map_err(sql)?;
    }
    Ok(())
}

struct Life {
    own: Option<String>,
    confirmed: bool,
    /// The highest version of the map that this keeper has seen.
    map: u64,
    /// The incarnation of the directory that it goes by.
    directory: Option<String>,
    /// This shard was put back, and has not told the keeper yet.
    back: bool,
}
fn load(db: &mut dyn Db) -> Result<Life, Error> {
    let q = "SELECT own, confirmed, map, directory, back FROM wasmkeep_shard_life WHERE id = 1";
    let rows = db.query(q, &[]).map_err(sql)?;
    let r = rows.first();
    Ok(Life {
        own: r.and_then(|r| text(r.first())),
        confirmed: int(r.and_then(|r| r.get(1))) != Some(0),
        map: int(r.and_then(|r| r.get(2))).unwrap_or(0),
        directory: r.and_then(|r| text(r.get(3))),
        back: int(r.and_then(|r| r.get(4))) == Some(1),
    })
}
fn save(db: &mut dyn Db, l: &Life) -> Result<(), Error> {
    db.exec(
        "INSERT OR REPLACE INTO wasmkeep_shard_life (id, own, confirmed, map, directory, back) VALUES (1, ?1, ?2, ?3, ?4, ?5)",
        &[
            l.own.clone().map_or(Value::Null, Value::Text),
            i(u64::from(l.confirmed)),
            i(l.map),
            l.directory.clone().map_or(Value::Null, Value::Text),
            i(u64::from(l.back)),
        ],
    )
    .map_err(sql)?;
    Ok(())
}
/// Compares, and leaves if they differ: every range out of `serving`, the
/// change row dropped with no call, the new value stored, in one transaction.
/// A range whose rows are whole, as of the restore's moment, is closed: it may
/// come back ([`rejoin`]). One that is not is set aside.
pub(crate) fn present<E: Env>(env: &mut E) -> Result<(), Error> {
    let Some(now) = env.incarnation() else {
        return Err(Error::Refused(NO_WORD.into()));
    };
    let life = load(env)?;
    if life.own.as_deref() == Some(&now) {
        return Ok(());
    }
    // Never stored: a new actor, or one from before this rule. The host's
    // count tells the second's restores; with none, it is where it was.
    let first = life.own.is_none() && now.ends_with(".0");
    let keeper = matches!(Role::parse(&env.me().name)?, Role::Keeper { .. });
    // Nothing stored, and restored at some time: before this rule came, or
    // since, to before it came. It leaves if the keeper can say whom the map
    // names. An older keeper cannot: the deploy is on its way, and the rules
    // of before hold until it is there.
    if !first && life.own.is_none() && !keeper {
        let to = change::names_of(env)?.0.keeper();
        match env.call(&to, "named", super::keeper::Named::ask(0, None)) {
            Ok((404, _)) => return Ok(()),
            Ok(_) => {}
            Err(e) => return Err(Error::Call(e)),
        }
    }
    let clock = env.now_ms();
    transaction(env, false, |db| {
        let mut life = life;
        life.own = Some(now);
        if keeper {
            life.confirmed &= first;
            return save(db, &life);
        }
        life.back = !first;
        save(db, &life)?;
        if first {
            return Ok(());
        }
        past_the_clock(db, clock)?;
        let row = change::load(db)?;
        // Its source has deleted some of it already.
        let part = |r: &Range| {
            row.as_ref()
                .is_some_and(|c| c.side == Side::Source && c.step == Step::Cleaning && r.lo == c.lo)
        };
        for r in ranges_in(db)?.0 {
            let to = match r.state {
                State::Serving => State::Closed,
                State::Closed if !part(&r) => State::Closed,
                State::Closed | State::Incoming | State::Aside => State::Aside,
            };
            db.exec(
                "UPDATE wasmkeep_shard_ranges SET state = ?1, held = 0 WHERE lo = ?2",
                &[Value::Text(to.as_str().into()), pt(r.lo)],
            )
            .map_err(sql)?;
        }
        // The copy that it had opened is still open in its rows: it goes on
        // saying so to its source, which deletes on it.
        if !row
            .as_ref()
            .is_some_and(|c| c.side == Side::Target && c.step == Step::Open)
        {
            change::delete_row(db)?;
        }
        // A copy that it had begun has not been seen: once what is left of it
        // is cleared, that change may bring it again, from its first page.
        if let Some(op) = row
            .as_ref()
            .filter(|c| c.side == Side::Target && c.step == Step::Incoming)
            .and_then(|c| c.op)
        {
            db.exec(
                "UPDATE wasmkeep_shard_meta SET seen = max(ended, ?1) WHERE id = 1",
                &[i(op.saturating_sub(1))],
            )
            .map_err(sql)?;
        }
        db.exec("DELETE FROM wasmkeep_shard_delta", &[])
            .map_err(sql)?;
        Ok(())
    })?;
    if !keeper {
        let now = env.now_ms();
        env.set_alarm(Some(now));
    }
    Ok(())
}
/// The way back in: a closed range that no change holds serves what the map,
/// asked now, names this shard for, and the rest goes aside. `false` while the
/// keeper does not say.
pub(crate) fn rejoin<E: Env>(env: &mut E) -> Result<bool, Error> {
    let (ranges, _) = ranges_in(env)?;
    let life = load(env)?;
    // As in nearly every event: nothing was put back, nothing is closed.
    if !life.back && !ranges.iter().any(|r| r.state == State::Closed) {
        return Ok(true);
    }
    let row = change::load(env)?;
    let of_change = |r: &Range| {
        row.as_ref()
            .filter(|c| c.step != Step::Open)
            .is_some_and(|c| c.lo < r.hi.unwrap_or(u64::MAX) && c.hi.is_none_or(|h| r.lo < h))
    };
    let out = |r: &Range| r.state == State::Closed && !of_change(r);
    // It does not answer that, so it says nothing of a range either.
    if life.back && !says_back(env, life)? {
        return Ok(false);
    }
    let mut all = true;
    let mut left: Vec<Range> = ranges.into_iter().filter(out).collect();
    // Never opened: shard 0 as born ([`super::node::init_with`]).
    if let [r] = &left[..]
        && r.version == 0
    {
        let (lo, hi) = (r.lo, r.hi);
        return match super::serve::born(env)? {
            Born::Whole(by) => {
                transaction(env, false, |db| {
                    lay(
                        db,
                        lo,
                        hi,
                        To::Served {
                            by: &by,
                            held: false,
                        },
                        1,
                    )
                })?;
                Ok(true)
            }
            // The map has lived: this shard's rows are gone, and it is not
            // for it to serve none.
            Born::Late => {
                env.exec("DELETE FROM wasmkeep_shard_ranges WHERE version = 0", &[])
                    .map_err(sql)?;
                Ok(true)
            }
            Born::Unknown => Ok(false),
        };
    }
    while let Some(r) = left.pop() {
        // In no change any more: one that the keeper still grants it is shut out first.
        let none = change::load(env)?.is_none();
        let says = ask_ending(env, (r.lo, r.hi), none.then_some(0))?;
        // The part whose name comes from a change that has not ended: closed,
        // or, given to this shard, older than what its source holds: aside.
        if let Says::Pending { lo, hi, mine, .. } = says {
            let to = if mine { To::Aside } else { To::Closed };
            transaction(env, false, |db| lay(db, lo, hi, to, 0))?;
            all &= mine;
            if r.lo < lo {
                left.push(Range {
                    hi: Some(lo),
                    ..r.clone()
                });
            }
            if let Some(from) = hi.filter(|h| r.hi.is_none_or(|e| *h < e)) {
                left.push(Range { lo: from, ..r });
            }
            continue;
        }
        transaction(env, false, |db| match &says {
            Says::Mine(by) => lay(db, r.lo, r.hi, To::Served { by, held: false }, 0),
            Says::Part(s) | Says::Others(s) => lay(db, r.lo, r.hi, To::Shared(s), 0),
            Says::Unknown | Says::Pending { .. } => Ok(()),
        })?;
        all &= !matches!(says, Says::Unknown);
    }
    Ok(all)
}

/// Tells the keeper once that this shard was put back: any question does, since
/// the host says who asks. `false` while the keeper does not answer.
fn says_back<E: Env>(env: &mut E, mut life: Life) -> Result<bool, Error> {
    let keeper = change::names_of(env)?.0.keeper();
    let ask = super::keeper::Named::ask(0, None);
    if !matches!(env.call(&keeper, "named", ask), Ok((200, _))) {
        return Ok(false);
    }
    life.back = false;
    save(env, &life)?;
    Ok(true)
}
/// Before anything reads what this shard may serve: who it is, and what the map
/// names it for if it was put back.
///
/// # Errors
/// It does not know yet: nothing of it is served, and the caller asks again.
///
/// Answers the ranges and the map's version. For a shard that was not put back
/// it reads no more often than [`ranges_in`]: this runs for each key's request.
pub(crate) fn settled<E: Env>(env: &mut E) -> Result<(Vec<Range>, u64), Error> {
    if let Some(now) = env.incarnation() {
        let same = "SELECT m.version FROM wasmkeep_shard_meta m JOIN wasmkeep_shard_life l ON l.id = 1 \
                    WHERE m.id = 1 AND l.own = ?1 AND l.back = 0";
        let rows = env.query(same, &[Value::Text(now)]).map_err(sql)?;
        if let Some(version) = int(rows.first().and_then(|r| r.first())) {
            let ranges = super::node::ranges_alone(env)?;
            if !ranges.iter().any(|r| r.state == State::Closed) {
                return Ok((ranges, version));
            }
        }
    }
    // Asked a moment ago, and nobody could say: this request is not another
    // question to the keeper, and one more from it to the directory. The shard's
    // own alarm goes on asking.
    let who = env.me().name;
    let now = env.now_ms();
    let lately = UNANSWERED.with_borrow(|u| {
        let of = u.as_ref().filter(|(name, _)| *name == who);
        of.is_some_and(|(_, at)| (*at..at.saturating_add(ASK_AGAIN_MS)).contains(&now))
    });
    let left = load(env)?.own == env.incarnation();
    if lately && left {
        return ranges_in(env);
    }
    if lately {
        return Err(Error::Call("the keeper does not answer yet".into()));
    }
    let said = present(env).and_then(|()| rejoin(env));
    let unanswered = !matches!(said, Ok(true));
    UNANSWERED.set(unanswered.then_some((who, now)));
    said?;
    ranges_in(env)
}
/// How long the requests of a shard that waits for the keeper's word go without
/// asking it again.
const ASK_AGAIN_MS: u64 = 1_000;
thread_local! {
    /// The shard whose last question had no answer, and when. In memory only: stored,
    /// a shard that waits would write, and upload, once a second to say so. An
    /// instance is one actor, and one that is gone asks once more; a class that has
    /// an instance for each event (WASI 0.3) asks at each request, as if there were
    /// no such limit.
    static UNANSWERED: std::cell::RefCell<Option<(String, u64)>> =
        const { std::cell::RefCell::new(None) };
}

/// Whether this keeper may answer for the map: it was not put back since a
/// repair confirmed it, nor was the directory: that one is not behind what it
/// has seen, and runs as the incarnation that it goes by. A version alone does
/// not tell: put back a second time, to a later moment, the map goes forward.
/// `directory`: `None`, one from before the question; `Some(None)`, its host
/// does not say.
pub(crate) fn confirmed<E: Env>(
    env: &mut E,
    map: u64,
    directory: Option<Option<&str>>,
) -> Result<bool, Error> {
    let mut life = load(env)?;
    if !life.confirmed || map < life.map {
        return Ok(false);
    }
    match directory {
        None => {}
        Some(None) => return Ok(false),
        // The first that it hears of: as for the keeper's own, one that was
        // never put back.
        Some(Some(now)) if life.directory.is_none() => {
            if !now.ends_with(".0") {
                return Ok(false);
            }
            life.directory = Some(now.to_owned());
            save(env, &life)?;
        }
        Some(Some(now)) if life.directory.as_deref() != Some(now) => return Ok(false),
        Some(Some(_)) => {}
    }
    if map > life.map {
        life.map = map;
        save(env, &life)?;
    }
    Ok(true)
}
/// The keeper made the map this version.
pub(crate) fn saw<E: Env>(env: &mut E, map: u64) -> Result<(), Error> {
    confirmed(env, map, None).map(|_| ())
}
/// Whether this shard, the first of its map, has a past: it was in a change, even
/// a cancelled one, or was put back, or holds something else than a whole new
/// space. Read before anything else, and no call: a keeper asks it.
pub(crate) fn lived<E: Env>(env: &mut E) -> Result<bool, Error> {
    let there = "SELECT 1 FROM sqlite_master WHERE name = 'wasmkeep_shard_meta'";
    if env.query(there, &[]).map_err(sql)?.is_empty() {
        return Ok(false);
    }
    let back = env.incarnation().is_some_and(|i| !i.ends_with(".0"));
    let (seen, ended) = change::meta(env)?;
    let (ranges, _) = ranges_in(env)?;
    let whole = |r: &Range| r.lo == 0 && r.hi.is_none() && r.state != State::Aside;
    Ok(back || seen > 0 || ended > 0 || !ranges.is_empty() && !ranges.iter().any(whole))
}
/// This keeper has just been set up over a map that has changed before: another
/// one granted those changes, and only a repair knows how far it had counted.
pub(crate) fn unconfirm(env: &mut dyn Db) -> Result<(), Error> {
    let mut life = load(env)?;
    life.confirmed = false;
    save(env, &life)
}
/// A repair has read every shard and raised the counters: this keeper and
/// this map are the ones from here on.
pub(crate) fn confirm(env: &mut dyn Db, map: u64, directory: &str) -> Result<(), Error> {
    let own = load(env)?.own;
    save(
        env,
        &Life {
            own,
            confirmed: true,
            map,
            directory: Some(directory.to_owned()),
            back: false,
        },
    )
}
/// A shard that has rows from before again, by a restore or as an operator reopens them:
/// it has given versions since that it no longer knows of. Its counter goes past the
/// clock, which no counter reaches by counting. Nothing if its store is another one.
pub(crate) fn past_the_clock(db: &mut dyn Db, now: u64) -> Result<(), Error> {
    let q = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'wasmkeep_shard_kv_meta'";
    if db.query(q, &[]).map_err(sql)?.is_empty() {
        return Ok(());
    }
    at_least(db, crate::life::clock(now))
}
pub(crate) fn at_least(db: &mut dyn Db, version: u64) -> Result<(), Error> {
    db.exec(
        "UPDATE wasmkeep_shard_kv_meta SET seq = max(seq, ?1) WHERE id = 1",
        &[i(version)],
    )
    .map_err(sql)?;
    Ok(())
}
