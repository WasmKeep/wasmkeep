//! The rows that the map leaves behind (ADR 0058, section 5): before its first
//! step, `repair` compares, for each range, the shard that the map names with
//! every other that has rows there, and stops if one has rows that the named one
//! lacks, or has under a lower number, or under the same number with other
//! contents. It goes on only with that very list in hand.
use super::node::{Env, Row, Store};
use super::repair::{Adopt, RepairStep};
use super::restore::{ChangeView, Report};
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
}
impl std::fmt::Display for Newer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let hi = self.hi.map_or("max".into(), |h| format!("{h:x}"));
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
    let from = after.as_ref().map(|(p, k)| (*p, k.as_slice()));
    let (rows, more) = store.rows_after(env, lo, hi, from, PAGE, BYTES)?;
    let last = rows.last().map(|l| (l.key.clone(), l.point));
    let now = env.now_ms();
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
}
/// Every such range but those whose rows the plan brings to the named shard, or a
/// running change does.
///
/// `empty`: those without a row too. They are on no list, but their shard has given
/// versions there, and `have` hears of them.
fn pairs(names: &Names, report: &Report, steps: &[RepairStep], empty: bool) -> Vec<Pair> {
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
                steps.iter().any(|s| {
                    matches!(s, RepairStep::Aside { shard: n, .. } if *n == shard)
                        || matches!(s, RepairStep::Adopt { shard: n, how, .. }
                            if *n == shard && !matches!(how, Adopt::Commit))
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
            for r in v.ranges.iter().filter(|r| empty || r.rows != Some(0)) {
                let Some(part) = meet((r.lo, r.hi), (e.lo, e.hi)) else {
                    continue;
                };
                let travels = v
                    .change
                    .as_ref()
                    .is_some_and(|c| brings(c) && meet((c.lo, c.hi), part).is_some())
                    || steps.iter().any(|s| {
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
                });
            }
        }
    }
    out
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
    let pairs = pairs(names, report, &[], false);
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
/// The list, by the calls of `call` (a shard, an op, a body). Rows that the plan
/// brings to the named shard, or that a running change does, are not on it, nor
/// are those of a shard that an older SDK runs ([`not_compared`]).
pub(crate) fn list(
    names: &Names,
    report: &Report,
    steps: &[RepairStep],
    call: Call<'_>,
) -> Result<Vec<Newer>, Error> {
    let of = |n: u64| {
        let v = report.shards.get(n as usize).and_then(Option::as_ref);
        v.and_then(|v| v.incarnation.clone())
    };
    let mut out = Vec::new();
    let unconfirmed = report.keeper.as_ref().is_some_and(|k| k.unconfirmed);
    for p in pairs(names, report, steps, unconfirmed) {
        if !asked(report, &p) {
            continue;
        }
        let (lo, hi) = (p.lo, p.hi);
        let mut found = Newer {
            shard: p.shard,
            of: of(p.shard),
            lo,
            hi,
            gone: 0,
            older: 0,
            latest: 0,
            other: 0,
            keys: Vec::new(),
            named: p.named,
            named_of: of(p.named),
        };
        let mut after: Option<(Vec<u8>, u64)> = None;
        loop {
            let mut w = Writer::default();
            w.u64(lo)
                .u64(hi.unwrap_or(0))
                .bytes(names.shard(p.named).as_bytes());
            if let Some((k, p)) = &after {
                w.bytes(k).u64(*p);
            }
            let answer = call(&names.shard(p.shard), "beside", w.finish())?;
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
            if next(&mut a)? == 0 {
                break;
            }
            let k = a.bytes().ok_or_else(bad)?.to_vec();
            after = Some((k, a.u64().ok_or_else(bad)?));
        }
        if found.gone + found.older + found.other > 0 {
            out.push(found);
        }
    }
    Ok(out)
}
/// Whether what was accepted speaks of this too: the same two shards, the same
/// incarnation of both, and all of the range. While neither is put back, the rows
/// that nobody serves stay as they are.
pub(crate) fn covered(accepted: &[Newer], n: &Newer) -> bool {
    accepted.iter().any(|a| {
        a.shard == n.shard
            && a.of == n.of
            && a.named == n.named
            && a.named_of == n.named_of
            && a.lo <= n.lo
            && a.hi.is_none_or(|h| n.hi.is_some_and(|x| x <= h))
    })
}
/// What an operator accepted, as the keeper stores it and `status` gives it: the
/// next `repair` does not stop for the same rows of the same shards again.
pub(crate) fn put(w: &mut Writer, all: &[Newer]) {
    w.u64(all.len() as u64);
    for n in all {
        w.u64(n.shard)
            .bytes(n.of.as_deref().unwrap_or_default().as_bytes());
        w.u64(n.lo).u64(n.hi.unwrap_or(0)).u64(n.named);
        w.bytes(n.named_of.as_deref().unwrap_or_default().as_bytes());
    }
}
pub(crate) fn get(r: &mut Reader<'_>) -> Option<Vec<Newer>> {
    let n = r.u64()?;
    let text = |r: &mut Reader<'_>| {
        let t = String::from_utf8(r.bytes()?.to_vec()).ok()?;
        Some(Some(t).filter(|t| !t.is_empty()))
    };
    let mut all = Vec::new();
    for _ in 0..n.min(1_000) {
        all.push(Newer {
            shard: r.u64()?,
            of: text(r)?,
            lo: r.u64()?,
            hi: r.u64().map(|h| (h > 0).then_some(h))?,
            named: r.u64()?,
            named_of: text(r)?,
            gone: 0,
            older: 0,
            other: 0,
            latest: 0,
            keys: Vec::new(),
        });
    }
    Some(all)
}
