//! Who may serve (ADR 0049, amendment of 2026-12-22, "who may serve").
//!
//! One rule: **a shard starts to serve a range, or serves it again, only if
//! the map, asked of the keeper in that same event, names it for the whole of
//! what it opens.** No answer given before, no clock, no other shard and no
//! report stands in for that question. Without an answer the range stays as it
//! is, and the shard asks again.
//!
//! Every such start goes through [`lay`], the one place that writes
//! `serving`, and it takes a [`Word`] or [`Shares`]: only [`ask`] and
//! [`operator`] make them.
use super::keeper::{Named, Pending, UNCONFIRMED};
use super::node::{Db, Env, corrupt, i, opt_pt, pt, ranges_in, sql};
use super::restore::ShardView;
use super::*;
use crate::Value;

/// The map names this shard for all of `[lo, hi)`, or an operator does.
pub(crate) struct Word {
    lo: u64,
    hi: Option<u64>,
    pub version: u64,
}
/// The map names this shard for a part of a range, or for none of it.
pub(crate) struct Shares {
    lo: u64,
    hi: Option<u64>,
    me: String,
    map: Named,
}
impl Shares {
    pub(super) fn version(&self) -> u64 {
        self.map.version
    }
}
/// What the keeper says of a range.
pub(crate) enum Says {
    Mine(Word),
    /// Of some of it only.
    Part(Shares),
    /// All of it is given to others.
    Others(Shares),
    /// No answer, or one that cannot be read. A keeper before 0.19 does not
    /// know the question: it is no answer either.
    Unknown,
    /// Some of it was given by a change that has not ended, and
    /// this shard is not the one that opens its copy: `[lo, hi)` of it stays
    /// closed. `mine`: it was given to this shard. `change`: its number, and the map's
    /// version now.
    Pending {
        lo: u64,
        hi: Option<u64>,
        mine: bool,
        change: (u64, u64),
    },
}
/// What the first shard is born to.
pub(crate) enum Born {
    /// There is no map, or one that never changed: all of the space.
    Whole(Word),
    /// The map has changed since: nothing.
    Late,
    Unknown,
}
pub(crate) fn born<E: Env>(env: &mut E) -> Result<Born, Error> {
    let (names, me) = change::names_of(env)?;
    let whole = Word {
        lo: 0,
        hi: None,
        version: 1,
    };
    Ok(
        match env.call(&names.keeper(), "named", Named::ask(0, None)) {
            // No map, or a keeper from before the question.
            Ok((404 | 409, _)) => Born::Whole(whole),
            Ok((200, body)) => match Named::decode(&body) {
                Some(m) if m.version <= 1 && m.entries == [(0, None, me)] => Born::Whole(whole),
                Some(_) => Born::Late,
                None => Born::Unknown,
            },
            _ => Born::Unknown,
        },
    )
}
/// Asks the keeper whom the map names for `[lo, hi)`, now.
pub(crate) fn ask<E: Env>(env: &mut E, lo: u64, hi: Option<u64>) -> Result<Says, Error> {
    Ok(says(env, lo, hi, Named::ask(lo, hi))?.0)
}
/// The same, by the source of change `op` that serves the range again if it is its own:
/// the keeper has the directory shut that change out before it answers. Its commit can be
/// on its way still, and would give the range away once this shard has taken writes for it.
pub(crate) fn ask_ending<E: Env>(
    env: &mut E,
    range: (u64, Option<u64>),
    op: Option<u64>,
) -> Result<Says, Error> {
    Ok(ask_for_repair(env, range, op)?.0)
}
/// The same, and whether it is the keeper that nobody has confirmed yet, which answers for
/// nothing. It or its directory was put back then, and waited longer before it ran again
/// than a call from before can take: no commit is on its way.
pub(crate) fn ask_for_repair<E: Env>(
    env: &mut E,
    (lo, hi): (u64, Option<u64>),
    op: Option<u64>,
) -> Result<(Says, bool), Error> {
    says(env, lo, hi, Named::ask_ending(lo, hi, op))
}
fn says<E: Env>(
    env: &mut E,
    lo: u64,
    hi: Option<u64>,
    body: Vec<u8>,
) -> Result<(Says, bool), Error> {
    let (names, me) = change::names_of(env)?;
    let body = match env.call(&names.keeper(), "named", body) {
        Ok((200, body)) => body,
        Ok((_, why)) => return Ok((Says::Unknown, why.starts_with(UNCONFIRMED.as_bytes()))),
        Err(_) => return Ok((Says::Unknown, false)),
    };
    Ok((read(env, (&names, &me), (lo, hi), &body)?, false))
}
fn read<E: Env>(
    env: &mut E,
    (names, me): (&Names, &str),
    (lo, hi): (u64, Option<u64>),
    body: &[u8],
) -> Result<Says, Error> {
    let known = |m: &Named| {
        let ours = |e: &(u64, Option<u64>, String)| names.shard_number(&e.2).is_some();
        !m.entries.is_empty() && m.entries.iter().all(ours) && covers(&m.entries, lo, hi)
    };
    let Some(map) = Named::decode(body).filter(known) else {
        return Ok(Says::Unknown);
    };
    // Not known whether a change runs: closed, as if one did.
    let open = match &map.pending {
        Pending::Ended => None,
        Pending::Open(op, from, to) => Some((*op, *from, *to)),
        Pending::Unknown => return Ok(Says::Unknown),
    };
    if let Some((op, from, to)) = open
        && to.is_none_or(|t| lo < t)
        && hi.is_none_or(|h| from < h)
        && !change::has_opened(env, op)?
    {
        let own = |e: &(u64, Option<u64>, String)| {
            e.2 == me && to.is_none_or(|t| e.0 < t) && e.1.is_none_or(|h| from < h)
        };
        let (lo, hi) = (
            lo.max(from),
            match (hi, to) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
        );
        let mine = map.entries.iter().any(own);
        return Ok(Says::Pending {
            lo,
            hi,
            mine,
            change: (op, map.version),
        });
    }
    let mine = map.entries.iter().filter(|e| e.2 == me).count();
    if mine == map.entries.len() {
        let version = map.version;
        return Ok(Says::Mine(Word { lo, hi, version }));
    }
    let shares = Shares {
        lo,
        hi,
        me: me.to_owned(),
        map,
    };
    Ok(if mine == 0 {
        Says::Others(shares)
    } else {
        Says::Part(shares)
    })
}
/// Whether the entries lie end to end over all of `[lo, hi)`.
fn covers(entries: &[(u64, Option<u64>, String)], lo: u64, hi: Option<u64>) -> bool {
    let mut at = Some(lo);
    for (from, to, _) in entries {
        if at != Some(*from) {
            return false;
        }
        at = *to;
    }
    at == hi
}
/// The operator's word, where the map does not name this shard: a range
/// reopened by `clear_aside` for lack of a complete copy elsewhere. It holds
/// only if no other shard, up to `highest`, serves any of it, asked of each
/// one now. `Err` says why not; `None`: one did not answer.
pub(crate) fn operator<E: Env>(
    env: &mut E,
    lo: u64,
    hi: Option<u64>,
    highest: u64,
) -> Result<Option<Result<Word, String>>, Error> {
    let (names, me) = change::names_of(env)?;
    for shard in (0..=highest).map(|n| names.shard(n)).filter(|s| *s != me) {
        let Ok((200, body)) = env.call(&shard, "inspect", Vec::new()) else {
            return Ok(None);
        };
        let Ok(view) = ShardView::decode(&body) else {
            return Ok(None);
        };
        let over = |r: &restore::RangeView| {
            r.state == State::Serving && r.hi.is_none_or(|h| lo < h) && hi.is_none_or(|h| r.lo < h)
        };
        if view.ranges.iter().any(over) {
            return Ok(Some(Err(format!("{shard} serves some of that range"))));
        }
    }
    let version = 0;
    Ok(Some(Ok(Word { lo, hi, version })))
}

/// What becomes of a range.
#[derive(Clone, Copy)]
pub(crate) enum To<'a> {
    /// Served. `held`: only once the bucket has this, and the map has said it
    /// again (`release` in `change.rs`).
    Served {
        by: &'a Word,
        held: bool,
    },
    /// Each part as the map says: served here, or set aside.
    Shared(&'a Shares),
    /// Set aside, never served again but by an operator's word.
    Aside,
    Closed,
}
/// Lays `[lo, hi)` down in its new state, inside the caller's transaction,
/// whatever rows held it before: what they had beyond it stays as it was.
/// `version`: at least this one.
pub(crate) fn lay(
    db: &mut dyn Db,
    lo: u64,
    hi: Option<u64>,
    to: To<'_>,
    version: u64,
) -> Result<(), Error> {
    let end = |h: Option<u64>| h.map_or(u128::from(u64::MAX) + 1, u128::from);
    let mut pieces: Vec<Range> = Vec::new();
    let mut had = 0;
    for r in ranges_in(db)?.0 {
        if u128::from(r.lo) >= end(hi) || u128::from(lo) >= end(r.hi) {
            continue;
        }
        db.exec(
            "DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1",
            &[pt(r.lo)],
        )
        .map_err(sql)?;
        had = had.max(r.version);
        if r.lo < lo {
            let hi = Some(lo);
            pieces.push(Range { hi, ..r.clone() });
        }
        if let Some(from) = hi.filter(|_| end(hi) < end(r.hi)) {
            pieces.push(Range { lo: from, ..r });
        }
    }
    let version = had.max(version).max(1);
    let mut piece = |lo, hi, state, held| {
        pieces.push(Range {
            lo,
            hi,
            state,
            version,
            held,
        });
    };
    match to {
        To::Served { by, held } => {
            if (by.lo, by.hi) != (lo, hi) {
                return Err(corrupt());
            }
            piece(lo, hi, State::Serving, held);
        }
        To::Shared(s) => {
            if (s.lo, s.hi) != (lo, hi) {
                return Err(corrupt());
            }
            for (from, to, whose) in &s.map.entries {
                let mine = *whose == s.me;
                let state = if mine { State::Serving } else { State::Aside };
                piece(*from, *to, state, false);
            }
        }
        To::Aside => piece(lo, hi, State::Aside, false),
        To::Closed => piece(lo, hi, State::Closed, false),
    }
    for r in pieces {
        let row = [
            pt(r.lo),
            opt_pt(r.hi),
            Value::Text(r.state.as_str().into()),
            i(r.version),
            i(u64::from(r.held)),
        ];
        db.exec(
            "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version, held) VALUES (?1, ?2, ?3, ?4, ?5)",
            &row,
        )
        .map_err(sql)?;
    }
    Ok(())
}
