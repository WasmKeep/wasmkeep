//! The rows that the map leaves behind (ADR 0058, section 5): before its first
//! step, `repair` compares, for each range, the shard that the map names with
//! every other that has rows there, and stops if one has rows that the named one
//! lacks, or has under a lower number, or under the same number with other
//! contents. It goes on only with that very list in hand.
use super::node::{Env, Row, Store};
use super::repair::{Adopt, RepairStep};
use super::restore::{ChangeView, Line, Report};
use super::*;
use crate::wire::{Reader, Writer};

/// How a key differs, on the shard that the list names and on the one that the map
/// names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum How {
    /// The map's shard has no such key: never had it, or a client deleted it there.
    /// Nothing tells the two apart.
    Gone,
    /// It has the key under a lower version.
    Older,
    /// Under the very same version, with another value: two histories.
    Other,
}
/// One key of a list, for an operator to judge by. A row has no time of its write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Key {
    pub key: Vec<u8>,
    pub how: How,
    /// Its version on the shard that has it.
    pub here: u64,
    /// Its version on the shard that the map names.
    pub there: Option<u64>,
}
/// Rows on a shard that the map does not name for them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Newer {
    pub shard: u64,
    /// The incarnation that was read: put back since, it has other rows.
    pub of: Option<String>,
    pub lo: u64,
    pub hi: Option<u64>,
    /// How many the named shard does not have at all: deleted there, or never there.
    pub gone: u64,
    /// How many it has under a lower number.
    pub older: u64,
    /// The highest number among them.
    pub latest: u64,
    /// How many it has under the very same number with other contents: two
    /// histories gave that number, and nothing says which write came last.
    pub other: u64,
    /// The first of them, [`KEYS`] at most, those that are not merely gone first.
    pub keys: Vec<Key>,
    /// The shard that the map names, and its incarnation.
    pub named: u64,
    pub named_of: Option<String>,
    /// Over every key that differs, with both versions, listed in `keys` or not:
    /// another set of them has another number. `None` from a shard of 0.19.
    pub digest: Option<(u64, u64)>,
    /// The map's version as it was read with it. A repair's own steps move it, so what
    /// was accepted does not depend on it.
    pub map: u64,
    /// The incarnations of the keeper and of the directory.
    pub keeper_of: Option<String>,
    pub directory_of: Option<String>,
    /// The moment for which a row counted as expired or not, in ms since the epoch.
    /// What was accepted is compared for the same moment again: a session that has
    /// expired since makes no other list.
    pub at: u64,
    /// The shard serves this range, by another map than the one that is there now, and
    /// the keeper is not confirmed yet: the repair takes the range from it, also if no
    /// row differs. Mostly the directory was put back.
    pub serves: bool,
}
impl Newer {
    /// As a line of a report: what there is, and nothing to accept. `None`: no key.
    pub(crate) fn line(&self) -> Option<Line> {
        let keys = self.gone + self.older + self.other;
        (keys > 0).then_some(Line::LeftBehind {
            shard: self.shard,
            named: self.named,
            lo: self.lo,
            hi: self.hi,
            keys,
        })
    }
}
impl std::fmt::Display for Newer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let hi = self.hi.map_or("max".into(), |h| format!("{h:x}"));
        if self.serves {
            write!(
                f,
                "shard {} serves {:x}-{hi} now, and the map names shard {} for it: a repair takes \
                 it from the one that serves. ",
                self.shard, self.lo, self.named
            )?;
            if self.of.is_none() {
                return f.write_str("Their rows cannot be compared");
            }
        }
        write!(
            f,
            "shard {} beside shard {}, which the map names for {:x}-{hi}: {} keys with an older version \
             there, {} with the same version and another value, {} that are not there (a key that a \
             client deleted looks like this); newest version {}",
            self.shard, self.named, self.lo, self.older, self.other, self.gone, self.latest
        )
    }
}
/// How many keys a list shows of each range; the counts are of all.
pub const KEYS: usize = 100;
const PAGE: usize = 200;
const BYTES: usize = 256 * 1024;
/// One key's part of [`Newer::digest`]. The parts are added up, so that neither the
/// pages nor the ranges that a comparison is cut into change the sum.
fn mark(key: &[u8], how: u64, here: u64, there: u64) -> (u64, u64) {
    let lane = |basis: u64| {
        let numbers = [how, here, there].into_iter().flat_map(u64::to_be_bytes);
        let mut h = numbers.chain(key.iter().copied()).fold(basis, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
        });
        h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^ (h >> 31)
    };
    (lane(0xcbf2_9ce4_8422_2325), lane(0x9e37_79b9_7f4a_7c15))
}
fn add(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    (a.0.wrapping_add(b.0), a.1.wrapping_add(b.1))
}
fn bad() -> Error {
    Error::Invalid("a malformed comparison".into())
}
/// `have`: for each `key version content`, what this shard has: 0 the same, 1 the
/// same number and other contents, 2 a lower number, 3 a higher one, 4 nothing; and
/// the number.
///
/// After them the highest number that the caller has given, of any key (0.19.3). This
/// shard gives none of those from now on: it serves these keys, and a client can hold
/// one of the caller's, also of a row that is the same here, or is gone.
pub(crate) fn have<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let n = r.u64().ok_or_else(bad)?;
    let mut w = Writer::default();
    for _ in 0..n {
        let key = r.bytes().ok_or_else(bad)?.to_vec();
        let version = r.u64().ok_or_else(bad)?;
        let theirs = r.bytes().ok_or_else(bad)?.to_vec();
        let row = store.row(env, &key)?;
        let there = row.as_ref().and_then(|r| store.version(r));
        w.u64(match (&row, there) {
            (None, _) => 4,
            (Some(row), _) if store.content(row) == theirs => 0,
            (_, Some(v)) if v < version => 2,
            (_, Some(v)) if v > version => 3,
            _ => 1,
        })
        .u64(there.unwrap_or(0));
    }
    if let Some(version) = r.u64() {
        store.count_from(env, version)?;
        if !super::node::flush(env)? {
            return Ok((503, b"not durable: still uploading\n".to_vec()));
        }
    }
    Ok((200, w.finish()))
}
/// `beside`: compares a page of this shard's rows in a range, key by key, with
/// the shard that the map names for it. A key that this one lacks counts, though
/// a client may have deleted it: a shard put back earlier, that has taken writes
/// since, lacks keys below its newest number too, and nothing tells the two apart.
pub(crate) fn beside<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let (lo, hi) = (r.u64().ok_or_else(bad)?, r.u64().ok_or_else(bad)?);
    let hi = (hi > 0).then_some(hi);
    let named = String::from_utf8(r.bytes().ok_or_else(bad)?.to_vec()).map_err(|_| bad())?;
    let after = match r.bytes() {
        Some(k) if !k.is_empty() => Some((r.u64().ok_or_else(bad)?, k.to_vec())),
        _ => None,
    };
    // From 0.20: the moment that is asked for.
    let at = r.u64();
    let from = after.as_ref().map(|(p, k)| (*p, k.as_slice()));
    let (rows, more) = store.rows_after(env, lo, hi, from, PAGE, BYTES)?;
    let last = rows.last().map(|l| (l.key.clone(), l.point));
    let now = at.unwrap_or_else(|| env.now_ms());
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|r| !store.expired(r, now))
        .collect();
    let mut ask = Writer::default();
    ask.u64(rows.len() as u64);
    let version = |r: &Row| store.version(r).unwrap_or(0);
    for r in &rows {
        ask.bytes(&r.key).u64(version(r)).bytes(&store.content(r));
    }
    if let Some(given) = store.counted(env)? {
        ask.u64(given);
    }
    let Ok((200, said)) = env.call(&named, "have", ask.finish()) else {
        return Ok((503, format!("{named} did not answer\n").into_bytes()));
    };
    let mut said = Reader::new(&said);
    let (mut counts, mut latest, mut keys) = ([0u64; 3], 0u64, Vec::new());
    let mut digest = (0, 0);
    for r in &rows {
        let here = version(r);
        let (how, there) = (said.u64().ok_or_else(bad)?, said.u64().ok_or_else(bad)?);
        let how = match how {
            4 => 0,
            2 => 1,
            1 => 2,
            _ => continue,
        };
        counts[how as usize] += 1;
        latest = latest.max(here);
        digest = add(digest, mark(&r.key, how, here, there));
        keys.push((r.key.as_slice(), how, here, there));
    }
    // Those that a client's delete cannot explain first.
    keys.sort_by_key(|k| k.1 == 0);
    keys.truncate(KEYS);
    let mut w = Writer::default();
    w.u64(counts[0]).u64(counts[1]).u64(counts[2]).u64(latest);
    w.u64(keys.len() as u64);
    for (key, how, here, there) in keys {
        w.bytes(key).u64(how).u64(here).u64(there);
    }
    w.u64(u64::from(more));
    if let Some((key, point)) = last.filter(|_| more) {
        w.bytes(&key).u64(point);
    }
    // From 0.20. A reader of 0.19 stops before it.
    w.u64(digest.0).u64(digest.1);
    Ok((200, w.finish()))
}
fn meet(a: (u64, Option<u64>), b: (u64, Option<u64>)) -> Option<(u64, Option<u64>)> {
    let lo = a.0.max(b.0);
    let hi = match (a.1, b.1) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    };
    hi.is_none_or(|h| lo < h).then_some((lo, hi))
}
/// Calls a shard: its address, an op and a body.
type Call<'a> = &'a mut dyn FnMut(&str, &str, Vec<u8>) -> Result<Vec<u8>, Error>;
/// A range in which a shard has rows, and the map names another shard.
struct Pair {
    shard: u64,
    named: u64,
    lo: u64,
    hi: Option<u64>,
    serves: bool,
}
/// Every such range but those whose rows the plan brings to the named shard, or a
/// running change does. `None`: every one. Before the keeper is confirmed nothing
/// brings rows, whatever a change or a plan says: what will become of it is not known,
/// and under the hold no row moves until then.
fn pairs(names: &Names, report: &Report, steps: Option<&[RepairStep]>) -> Vec<Pair> {
    let mut out = Vec::new();
    let Some(map) = &report.map else {
        return out;
    };
    let view = |n: u64| report.shards.get(n as usize).and_then(Option::as_ref);
    for e in &map.entries {
        let Some(named) = names.shard_number(&e.target) else {
            continue;
        };
        let Some(nv) = view(named) else { continue };
        for (n, v) in (0u64..).zip(&report.shards) {
            let Some(v) = v.as_ref().filter(|_| n != named) else {
                continue;
            };
            let stopped = |shard: u64| {
                steps.is_none_or(|all| {
                    all.iter().any(|s| {
                        matches!(s, RepairStep::Aside { shard: n, .. } if *n == shard)
                            || matches!(s, RepairStep::Adopt { shard: n, how, .. }
                            if *n == shard && !matches!(how, Adopt::Commit))
                    })
                })
            };
            // The map's shard is sending them this very copy: they came from it.
            // Put back since, it would be in no change. A copy that the plan stops is
            // compared: its source can have been put back to before some of it.
            let receives = v.change.as_ref().is_some_and(|t| {
                let sends = |c: &ChangeView| c.source && c.op == t.op && c.peer == names.shard(n);
                !t.source && t.step == "incoming" && nv.change.as_ref().is_some_and(sends)
            });
            if receives && !stopped(n) && !stopped(named) {
                continue;
            }
            // On their way there, unless the plan stops them.
            let stops = stopped(n);
            let brings = |c: &ChangeView| {
                let step = matches!(&*c.step, "closed" | "sealed" | "committed" | "cleaning");
                let copies = c.kind == "move" && c.step == "copying";
                c.source && c.peer == e.target && (step || copies) && !stops
            };
            let serves =
                |r: &super::restore::RangeView| steps.is_none() && r.state == State::Serving;
            // Without a row it is on no list, but has given versions there: `have` hears of
            // them.
            for r in v
                .ranges
                .iter()
                .filter(|r| r.rows != Some(0) || steps.is_none())
            {
                let Some(part) = meet((r.lo, r.hi), (e.lo, e.hi)) else {
                    continue;
                };
                let travels = v
                    .change
                    .as_ref()
                    .is_some_and(|c| brings(c) && meet((c.lo, c.hi), part).is_some())
                    || steps.unwrap_or_default().iter().any(|s| {
                        matches!(s, RepairStep::Move { shard, lo, hi }
                            if *shard == n && meet((*lo, *hi), part).is_some())
                    });
                if travels {
                    continue;
                }
                out.push(Pair {
                    shard: n,
                    named,
                    lo: part.0,
                    hi: part.1,
                    serves: serves(r),
                });
            }
        }
    }
    out
}
#[cfg(test)]
pub(crate) fn pairs_text(names: &Names, report: &Report, steps: Option<&[RepairStep]>) -> String {
    let hi = |h: Option<u64>| h.map_or("max".into(), |h| format!("{h:x}"));
    let text = |p: Pair| format!("{} {:x}-{} {}", p.shard, p.lo, hi(p.hi), p.named);
    let all = pairs(names, report, steps).into_iter().map(text);
    all.collect::<Vec<_>>().join(";")
}
/// Whether both sides of a pair can be asked: an SDK before 0.19 knows no
/// `beside`, and no `have`.
fn asked(report: &Report, p: &Pair) -> bool {
    [p.shard, p.named].iter().all(|n| {
        let v = report.shards.get(*n as usize).and_then(Option::as_ref);
        v.is_some_and(|v| v.marks)
    })
}
/// What the list cannot say: the ranges that it did not compare, since an SDK
/// before 0.19 runs one of the two shards. Not said, a short list would read as
/// "nothing newer".
pub(crate) fn not_compared(names: &Names, report: &Report) -> Vec<String> {
    let pairs = pairs(names, report, Some(&[]));
    let not = pairs.iter().filter(|p| !asked(report, p));
    not.map(|p| {
        let hi = p.hi.map_or("max".into(), |h| format!("{h:x}"));
        let old = |n: &&u64| {
            let v = report.shards.get(**n as usize).and_then(Option::as_ref);
            v.is_some_and(|v| !v.marks)
        };
        let old: Vec<_> = [p.shard, p.named]
            .iter()
            .filter(old)
            .map(|n| names.shard(*n))
            .collect();
        format!(
            "Not compared: the rows of {} in {:x}-{hi}, which the map gives {}. An SDK before 0.19 \
             runs {}, and cannot say whether a row is newer than the one that is served. Export \
             that range of both and compare before you delete any of it.",
            names.shard(p.shard),
            p.lo,
            names.shard(p.named),
            old.join(" and ")
        )
    })
    .collect()
}
/// The same, as lines of the report that a repair ends with; each range if the
/// comparison found no answer (`compared`).
pub(crate) fn lines_not_compared(names: &Names, report: &Report, compared: bool) -> Vec<Line> {
    let pairs = pairs(names, report, Some(&[])).into_iter();
    let line = |p: Pair| Line::NotCompared {
        shard: p.shard,
        named: p.named,
        lo: p.lo,
        hi: p.hi,
    };
    pairs
        .filter(|p| !compared || !asked(report, p))
        .map(line)
        .collect()
}
/// The list, by the calls of `call` (a shard, an op, a body). Rows that the plan
/// brings to the named shard, or that a running change does, are not on it, nor
/// are those of a shard that an older SDK runs ([`not_compared`]).
///
/// Each range is compared for the moment of what `known` has accepted of it, or for
/// `now`.
pub(crate) fn list(
    names: &Names,
    report: &Report,
    steps: Option<&[RepairStep]>,
    (known, now): (&[Newer], u64),
    call: Call<'_>,
) -> Result<Vec<Newer>, Error> {
    let mut out = Vec::new();
    for p in pairs(names, report, steps) {
        let compares = asked(report, &p);
        if !compares && !p.serves {
            continue;
        }
        let mut found = nothing(report, &p, now);
        if !compares {
            (found.of, found.named_of, found.digest) = (None, None, None);
            out.push(found);
            continue;
        }
        found.at = known
            .iter()
            .find(|a| within(a, &found))
            .map_or(now, |a| a.at);
        compare(names, &mut found, &mut *call)?;
        if found.gone + found.older + found.other > 0 || found.serves {
            out.push(found);
        }
    }
    Ok(out)
}
/// What two shards have in one range, whatever a plan or a change says of it: what
/// `shard` has that `named` lacks or has otherwise. `None`: one of them cannot say.
pub(crate) fn between(
    names: &Names,
    report: &Report,
    (shard, named): (u64, u64),
    (lo, hi): (u64, Option<u64>),
    now: u64,
    call: Call<'_>,
) -> Result<Option<Newer>, Error> {
    let p = Pair {
        shard,
        named,
        lo,
        hi,
        serves: false,
    };
    if !asked(report, &p) {
        return Ok(None);
    }
    let mut found = nothing(report, &p, now);
    compare(names, &mut found, call)?;
    Ok(Some(found))
}
/// A comparison that has not begun.
fn nothing(report: &Report, p: &Pair, now: u64) -> Newer {
    let of = |n: u64| {
        let v = report.shards.get(n as usize).and_then(Option::as_ref);
        v.and_then(|v| v.incarnation.clone())
    };
    Newer {
        shard: p.shard,
        of: of(p.shard),
        lo: p.lo,
        hi: p.hi,
        gone: 0,
        older: 0,
        latest: 0,
        other: 0,
        keys: Vec::new(),
        named: p.named,
        named_of: of(p.named),
        digest: Some((0, 0)),
        map: report.map.as_ref().map_or(0, |m| m.version),
        keeper_of: report.keeper.as_ref().and_then(|k| k.incarnation.clone()),
        directory_of: report.keeper.as_ref().and_then(|k| k.directory.clone()),
        at: now,
        serves: p.serves,
    }
}
/// Every page of it.
fn compare(names: &Names, found: &mut Newer, call: Call<'_>) -> Result<(), Error> {
    let (lo, hi) = (found.lo, found.hi);
    let mut after: Option<(Vec<u8>, u64)> = None;
    loop {
        let mut w = Writer::default();
        w.u64(lo)
            .u64(hi.unwrap_or(0))
            .bytes(names.shard(found.named).as_bytes());
        match &after {
            Some((k, p)) => w.bytes(k).u64(*p),
            None => w.bytes(b""),
        };
        w.u64(found.at);
        let answer = call(&names.shard(found.shard), "beside", w.finish())?;
        let mut a = Reader::new(&answer);
        let next = |a: &mut Reader<'_>| a.u64().ok_or_else(bad);
        found.gone += next(&mut a)?;
        found.older += next(&mut a)?;
        found.other += next(&mut a)?;
        found.latest = found.latest.max(next(&mut a)?);
        for _ in 0..next(&mut a)? {
            let key = a.bytes().ok_or_else(bad)?.to_vec();
            let how = next(&mut a)?;
            let (here, there) = (next(&mut a)?, next(&mut a)?);
            found.keys.push(Key {
                key,
                how: match how {
                    0 => How::Gone,
                    1 => How::Older,
                    _ => How::Other,
                },
                here,
                there: (how > 0).then_some(there),
            });
        }
        found.keys.sort_by_key(|k| k.how == How::Gone);
        found.keys.truncate(KEYS);
        after = if next(&mut a)? == 0 {
            None
        } else {
            let k = a.bytes().ok_or_else(bad)?.to_vec();
            Some((k, a.u64().ok_or_else(bad)?))
        };
        let part = a.u64().zip(a.u64());
        found.digest = found.digest.zip(part).map(|(sum, part)| add(sum, part));
        if after.is_none() {
            break;
        }
    }
    Ok(())
}
/// Whether `n` is a part of what `a` says: the same two shards, under the same keeper
/// and directory.
fn within(a: &Newer, n: &Newer) -> bool {
    let same = (a.shard, &a.of, a.named, &a.named_of) == (n.shard, &n.of, n.named, &n.named_of)
        && (&a.keeper_of, &a.directory_of) == (&n.keeper_of, &n.directory_of);
    same && a.lo <= n.lo && a.hi.is_none_or(|h| n.hi.is_some_and(|x| x <= h))
}
/// What of a fresh comparison nobody has accepted: neither the operator of this call,
/// nor one before, as the keeper has it. What was accepted holds for exactly those
/// rows, on the same two shards. A row written since, by a client between two holds,
/// makes it another list.
///
/// A repair can cut a range in two, so what is there now is summed up over the range
/// that was accepted. A shard of 0.19 gives no digest, and judges by its own clock which
/// rows have expired: there the two shards and the range count, as in 0.19, or a session
/// that expires while the operator reads would ask for ever.
///
/// That a shard serves the range is accepted with it: a list from when it did not says
/// nothing of that.
pub(crate) fn not_accepted(fresh: &[Newer], accepted: &[Newer], kept: &[Newer]) -> Vec<Newer> {
    let holds = |a: &Newer| {
        let Some(digest) = a.digest else {
            return true;
        };
        let mut now = (0, 0, 0, 0);
        let mut sum = Some((0, 0));
        for n in fresh.iter().filter(|n| within(a, n)) {
            now = (
                now.0 + n.gone,
                now.1 + n.older,
                now.2 + n.other,
                n.latest.max(now.3),
            );
            sum = sum.zip(n.digest).map(|(a, b)| add(a, b));
        }
        now == (a.gone, a.older, a.other, a.latest) && sum == Some(digest)
    };
    let kept = kept.iter().filter(|a| a.digest.is_some());
    let good: Vec<_> = accepted.iter().chain(kept).filter(|a| holds(a)).collect();
    let new = |n: &&Newer| {
        let speaks = |a: &&Newer| {
            // What was not compared then, and is now, is another list.
            let compared = a.digest.is_some() || n.digest.is_none();
            within(a, n) && compared && (a.serves || !n.serves)
        };
        !good.iter().copied().any(|a| speaks(&a))
    };
    fresh.iter().filter(new).cloned().collect()
}
/// Whether two lists speak of the same rows, wholly or in part.
pub(crate) fn touches(a: &Newer, b: &Newer) -> bool {
    (a.shard, a.named) == (b.shard, b.named) && meet((a.lo, a.hi), (b.lo, b.hi)).is_some()
}
/// The tag of a list as 0.20 writes it. A keeper of 0.19 wrote one without, which
/// says of which shards but not of which rows: nobody reads it any more.
const TAG: &[u8] = b"wk-accepted:2";
/// What an operator accepted, as the keeper stores it and `status` gives it: the
/// next `repair` does not stop for the same rows of the same shards again. Without
/// the keys, which the digest speaks for; what has none is not kept.
pub(crate) fn put(w: &mut Writer, all: &[Newer]) {
    let all: Vec<_> = all.iter().filter(|n| n.digest.is_some()).collect();
    w.bytes(TAG).u64(all.len() as u64);
    for n in all {
        put_one(w, n);
    }
}
fn put_one(w: &mut Writer, n: &Newer) {
    let text = |t: &Option<String>| t.clone().unwrap_or_default();
    let digest = n.digest.unwrap_or_default();
    w.u64(n.shard).bytes(text(&n.of).as_bytes());
    w.u64(n.lo).u64(n.hi.unwrap_or(0)).u64(n.named);
    w.bytes(text(&n.named_of).as_bytes());
    w.u64(n.gone).u64(n.older).u64(n.other).u64(n.latest);
    w.u64(digest.0).u64(digest.1).u64(n.map);
    w.bytes(text(&n.keeper_of).as_bytes());
    w.bytes(text(&n.directory_of).as_bytes()).u64(n.at);
    w.u64(u64::from(n.serves));
}
pub(crate) fn get(r: &mut Reader<'_>) -> Option<Vec<Newer>> {
    r.bytes().filter(|tag| *tag == TAG)?;
    let n = r.u64()?;
    (0..n.min(1_000)).map(|_| get_one(r)).collect()
}
fn get_one(r: &mut Reader<'_>) -> Option<Newer> {
    let text = |r: &mut Reader<'_>| {
        let t = String::from_utf8(r.bytes()?.to_vec()).ok()?;
        Some(Some(t).filter(|t| !t.is_empty()))
    };
    Some(Newer {
        shard: r.u64()?,
        of: text(r)?,
        lo: r.u64()?,
        hi: r.u64().map(|h| (h > 0).then_some(h))?,
        named: r.u64()?,
        named_of: text(r)?,
        gone: r.u64()?,
        older: r.u64()?,
        other: r.u64()?,
        latest: r.u64()?,
        digest: Some((r.u64()?, r.u64()?)),
        map: r.u64()?,
        keeper_of: text(r)?,
        directory_of: text(r)?,
        at: r.u64()?,
        serves: r.u64()? == 1,
        keys: Vec::new(),
    })
}
/// The whole list as one value, which an operator hands back. Without the keys: the
/// digest speaks for them, or, from a shard that gives none, the range.
pub(crate) fn to_value(all: &[Newer]) -> Vec<u8> {
    let mut w = Writer::default();
    w.bytes(TAG);
    for n in all {
        put_one(w.u64(1), n);
        w.u64(u64::from(n.digest.is_some()));
    }
    w.finish()
}
pub(crate) fn from_value(value: &[u8]) -> Option<Vec<Newer>> {
    let mut all = Vec::new();
    if value.is_empty() {
        return Some(all);
    }
    let mut r = Reader::new(value);
    r.bytes().filter(|tag| *tag == TAG)?;
    while !r.is_empty() {
        r.u64().filter(|one| *one == 1)?;
        let mut n = get_one(&mut r)?;
        if r.u64()? == 0 {
            n.digest = None;
        }
        all.push(n);
    }
    Some(all)
}
/// The list as a keeper of 0.19 gives it, read over.
pub(crate) fn skip_0_19(r: &mut Reader<'_>) -> Option<()> {
    for _ in 0..r.u64()?.min(1_000) {
        r.u64()?;
        r.bytes()?;
        r.u64().zip(r.u64()).zip(r.u64())?;
        r.bytes()?;
    }
    Some(())
}
