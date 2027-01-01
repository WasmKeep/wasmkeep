//! The model test of ADR 0049, section 9's `repair`: a test per row of the
//! section, and restores of each actor of a map to each earlier step of a
//! split and of a merge. After every event of a repair, at most one shard
//! serves any point; after it, no write is lost (a row deleted is one a
//! serving range holds at a higher version); once it is clean and the hold
//! is lifted, the map and the shards agree.
use super::*;
use crate::shard::repair::{self, RepairIo, RepairStep};
use std::collections::BTreeSet;

/// Everything a restore can put back: each actor's bucket and the
/// directory's state.
#[derive(Clone)]
pub(super) struct Frame {
    /// What clients had deleted by then: a key's highest version.
    pub(super) deletes: BTreeMap<Vec<u8>, u64>,
    /// The versions that they had been told by then.
    pub(super) given: Given,
    pub(super) buckets: BTreeMap<String, Snapshot>,
    /// The host's count of each one's restores, and its scope.
    pub(super) incarnations: BTreeMap<String, (u64, u64)>,
    pub(super) dir: Option<directory::State>,
    pub(super) dir_restores: u64,
    pub(super) now: u64,
}
impl World {
    /// The versions that clients were told, but for those of a write that has not
    /// reached the bucket: a restore from it can lose the two together.
    fn given_in_buckets(&self) -> Given {
        if gated::enabled() {
            // Even a plain write enters given only when its upload lands.
            return self.given.borrow().clone();
        }
        let counted: BTreeMap<_, _> = self
            .actors
            .iter()
            .map(|(n, a)| {
                let q = "SELECT seq FROM wasmkeep_shard_kv_meta WHERE id = 1";
                let bucket = restore(&a.borrow().bucket);
                let seq = bucket.query_row(q, [], |r| r.get::<_, i64>(0));
                (n.clone(), seq.unwrap_or(0) as u64)
            })
            .collect();
        let there = |((key, version), t): (&(Vec<u8>, u64), &Told)| {
            let by = t.lost_with.as_ref();
            let there = by.is_none_or(|(who, _)| counted[who] >= *version);
            let told = Told {
                value: t.value.clone(),
                lost_with: None,
            };
            there.then(|| ((key.clone(), *version), told))
        };
        self.given.borrow().iter().filter_map(there).collect()
    }
    pub(super) fn frame(&self) -> Frame {
        Frame {
            deletes: self.deletes.borrow().clone(),
            given: self.given_in_buckets(),
            buckets: self
                .actors
                .keys()
                .map(|n| (n.clone(), self.bucket_of(n)))
                .collect(),
            incarnations: self
                .actors
                .iter()
                .map(|(n, a)| (n.clone(), (a.borrow().scope, a.borrow().restores)))
                .collect(),
            dir: self.dir.borrow().clone(),
            dir_restores: self.dir_restores.get(),
            now: self.now.get(),
        }
    }
    /// Every row any shard's database holds, whatever its ranges say: its
    /// key, value and version.
    pub(super) fn rows(&self) -> BTreeSet<(Vec<u8>, Vec<u8>, u64)> {
        let mut out = BTreeSet::new();
        for n in 0..SHARDS {
            let rows = self
                .ctx(&shard(n), true)
                .query("SELECT key, value, version FROM wasmkeep_shard_kv", &[])
                .unwrap();
            for r in rows {
                out.insert((
                    node::blob(r.first()).unwrap(),
                    node::blob(r.get(1)).unwrap(),
                    node::int(r.get(2)).unwrap(),
                ));
            }
        }
        out
    }
    /// The highest version of each key that a shard holds in a range it
    /// serves.
    fn served(&self) -> BTreeMap<Vec<u8>, u64> {
        let mut out = BTreeMap::new();
        for n in 0..SHARDS {
            let mut ctx = self.ctx(&shard(n), true);
            let ranges = node::ranges_in(&mut ctx).unwrap().0;
            let rows = ctx
                .query("SELECT key, version FROM wasmkeep_shard_kv", &[])
                .unwrap();
            for r in rows {
                let key = node::blob(r.first()).unwrap();
                let version = node::int(r.get(1)).unwrap();
                let p = directory::point(&key);
                let serving = ranges
                    .iter()
                    .any(|g| g.state == State::Serving && g.lo <= p && g.hi.is_none_or(|h| p < h));
                if serving && out.get(&key).is_none_or(|v| *v < version) {
                    out.insert(key, version);
                }
            }
        }
        out
    }
    /// Fires alarms (no client) until nothing is due or `max` events; the
    /// invariant after each.
    fn settle(&self, c: &Clients, max: usize) {
        for _ in 0..max {
            let Some((t, name)) = self.next_alarm() else {
                return;
            };
            if self.quiescent() && self.hold.borrow().is_none() {
                return;
            }
            self.now.set(self.now.get().max(t) + 7);
            self.fire(&name);
            one_server(self, c, &format!("after {name}'s alarm"));
        }
    }
}
/// A row beside the map: its shard, the one that the map names, the key, and when it
/// expires.
type Beside = (u64, u64, Vec<u8>, Option<u64>);
/// Every shard's ranges, live and in its bucket.
type Ranges = Vec<[Vec<Range>; 2]>;
fn ranges_of(w: &World) -> Ranges {
    (0..SHARDS)
        .map(|n| {
            let live = node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0;
            // A bucket that names another incarnation gives no right: the
            // first event of a failover from it finds that out.
            let bucket = &w.actors[&shard(n)].borrow().bucket;
            let own = w.incarnation(&shard(n)).caller.map(|i| i.to_string());
            if w.lives.get() && life_in(bucket) != own {
                return [live, Vec::new()];
            }
            [live, bucket_ranges(bucket)]
        })
        .collect()
}
/// Whether two shards serve the point, by their live state or their bucket.
fn twice(all: &Ranges, p: u64) -> bool {
    let serves = |r: &Vec<Range>| check(r, 0, p) == Answer::Serve;
    all.iter().filter(|a| a.iter().any(serves)).count() > 1
}
impl World {
    /// Design B's promise, after every event and right after a restore: no
    /// point is served by two shards, live or by a bucket that a failover
    /// would bring back.
    pub(super) fn never_two(&self, context: &str) {
        if self.lives.get() && !self.unaware.get() {
            let all = doubled(self);
            assert!(all.is_empty(), "{all:x?} SERVED BY TWO: {context}");
        }
    }
}
/// The points, at the ends of every range, that two shards serve.
fn doubled(w: &World) -> BTreeSet<u64> {
    let all = ranges_of(w);
    let mut points = BTreeSet::new();
    for r in all.iter().flatten().flatten() {
        points.extend([r.lo, r.lo.wrapping_sub(1)]);
        if let Some(hi) = r.hi {
            points.extend([hi, hi - 1]);
        }
    }
    points.retain(|p| twice(&all, *p));
    points
}
/// A world at `last`, with the actors `back` names put back at their copies
/// of other frames: as a restore leaves a map.
pub(super) fn restored(seed: u64, last: &Frame, back: &[(&str, &Frame)]) -> World {
    restored_with(small(), seed, last, back)
}
/// [`restored`], with the shards' configuration given.
pub(super) fn restored_with(
    config: Config,
    seed: u64,
    last: &Frame,
    back: &[(&str, &Frame)],
) -> World {
    world_at(config, seed, last, back, true)
}
/// As [`restored`], but the actors in `back` do not know it: what restores under
/// a version before ADR 0058 left behind, and a deploy of this one can meet.
pub(super) fn left(seed: u64, last: &Frame, back: &[(&str, &Frame)]) -> World {
    world_at(small(), seed, last, back, false)
}
/// `counted`: whether the host has counted the restores.
fn world_at(
    config: Config,
    seed: u64,
    last: &Frame,
    back: &[(&str, &Frame)],
    counted: bool,
) -> World {
    // A random stream of its own, derived from the history's seed: the
    // restored world does not replay the history's draws.
    let w = World::new(
        config,
        seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x7265_7374,
    );
    // A restore comes later than anything it puts back.
    w.now.set(last.now + 60_000);
    // Not a restore of all: those that are not put back go on as they were.
    let lives = w.lives.replace(false);
    for (name, copy) in &last.buckets {
        let copy = back
            .iter()
            .find(|(n, _)| n == name)
            .map_or(copy, |(_, f)| &f.buckets[name]);
        w.put_back(name, copy);
        // The others are where the map left them: not restored.
        let restored = back.iter().any(|(n, _)| n == name);
        let (scope, restores) = last.incarnations[name];
        let mut a = w.actors[name].borrow_mut();
        a.scope = scope;
        a.restores = restores + u64::from(restored && counted);
        if !restored {
            a.owes.clear();
        }
    }
    let dir = back
        .iter()
        .find(|(n, _)| *n == "directory")
        .map_or(&last.dir, |(_, f)| &f.dir);
    let was = last.dir.as_ref().map_or(0, |d| d.map.version);
    MAPS.with(|m| m.set(m.get().max(was)));
    w.dir_restores.set(last.dir_restores);
    *w.dir.borrow_mut() = dir.clone();
    if back.iter().any(|(n, _)| *n == "directory") {
        w.dir_restores.set(last.dir_restores + u64::from(counted));
    }
    w.lives.set(lives);
    w.unaware.set(!counted);
    if !counted {
        let names = Names::new("kv", "m");
        let numbers = back.iter().filter_map(|(n, _)| names.shard_number(n));
        w.listed.set(numbers.max().unwrap_or(0));
    }
    for name in last.buckets.keys() {
        w.wakes(name);
    }
    *w.deletes.borrow_mut() = last.deletes.clone();
    *w.given.borrow_mut() = last.given.clone();
    w
}

thread_local! {
    /// The steps of the last repair, with the one that a cut kept back.
    /// A shard that is asked to compare has still to upload, for as long as it is asked.
    pub(super) static UPLOADS: Cell<bool> = const { Cell::new(false) };
    /// The keeper is of 0.19: it does not know what an operator has accepted.
    pub(super) static KEEPS_NOTHING: Cell<bool> = const { Cell::new(false) };
    pub(super) static STEPS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}
/// The repair's loop over the model: `check` through the handlers, each
/// step a call, each wait one alarm with the invariant after it.
pub(super) struct Io<'w> {
    w: &'w World,
    waits: usize,
    pub(super) steps: Vec<String>,
    /// How many of them were taken before this call.
    begun: usize,
    /// The ranges after the restore: a repair never has two shards serve a
    /// point that one served then.
    baseline: Ranges,
    /// Alarms of a held move's source in `copying`, checked unpaced.
    moved_pages: usize,
}
impl Io<'_> {
    fn never_more(&self, context: &str) {
        self.w.never_two(context);
        let now = doubled(self.w);
        let new: Vec<_> = now.iter().filter(|p| !twice(&self.baseline, **p)).collect();
        assert!(new.is_empty(), "{new:x?} served by two ({context})");
    }
}
/// A repair, by as many calls as it takes when each has time for `CALL` steps.
fn in_calls(names: &Names, io: &mut Io<'_>, accepted: &[newer::Newer]) -> Result<Report, Error> {
    let mut after = Vec::new();
    // Far more than any repair here has steps: one that goes on for ever fails.
    for _ in 0..200 {
        io.begun = io.steps.len();
        match repair::run_on(names, io, accepted, &after)? {
            repair::End::Done(report) => return Ok(*report),
            repair::End::Again { waits, .. } if CALL.with(Cell::get) == 0 => {
                return Err(Error::NotBuilt(waits));
            }
            repair::End::Again { after: next, .. } => after = next,
        }
        let done = io.steps.len() - io.begun;
        assert!(done <= CALL.with(Cell::get), "a step after its time");
    }
    panic!("a repair in parts never ends: {:?}", io.steps)
}
/// A commit can bring only part of an accepted range to the named
/// shard. Its old count and digest no longer match. Allow another stop
/// only for the exact remainder, with every omitted key accounted for
/// on the named shard. Never infer this from a truncated sample.
pub(super) fn remainder(w: &World, old: &Newer, new: &Newer) -> bool {
    let complete = |n: &Newer| n.keys.len() as u64 == n.gone + n.older + n.other;
    if !complete(old)
        || !complete(new)
        || new.keys.is_empty()
        || new.keys.len() >= old.keys.len()
        || (old.shard, old.named, &old.of, &old.named_of)
            != (new.shard, new.named, &new.of, &new.named_of)
        || old.keeper_of != new.keeper_of
        || old.directory_of != new.directory_of
        || new.serves
        || new.lo < old.lo
        || old.hi.is_some_and(|h| new.hi.is_none_or(|end| end > h))
    {
        return false;
    }
    let here = w.held_by(&shard(old.shard));
    let there = w.held_by(&shard(old.named));
    let mut left = Vec::new();
    for k in &old.keys {
        let Some((v, value)) = here.get(&k.key) else {
            return false;
        };
        if *v != k.here {
            return false;
        }
        let named = there.get(&k.key);
        if named.is_some_and(|(t, theirs)| t > v || theirs == value) {
            continue;
        }
        let p = directory::point(&k.key);
        if named.map(|(t, _)| *t) != k.there || p < new.lo || new.hi.is_some_and(|h| h <= p) {
            return false;
        }
        left.push(k);
    }
    left.len() == new.keys.len() && left.iter().all(|k| new.keys.contains(k))
}

/// An operator who exports what the list names, and goes on with it.
fn accepting(io: &mut Io<'_>) -> Result<Report, Error> {
    let names = Names::new("kv", "m");
    let mut accepted: Vec<newer::Newer> = Vec::new();
    let unconfirmed = |w: &World| {
        let keeper = w.report(Some(w.highest())).keeper;
        keeper.is_some_and(|k| k.unconfirmed)
    };
    let (first, parts) = (unconfirmed(io.w), io.w.incarnations());
    let fenced = io.w.fenced_for_the_map();
    let ahead: Vec<_> = fenced.iter().map(|f| io.w.is_ahead(f)).collect();
    // A part that is put back meanwhile makes another list, for what it is now.
    let (mut left, mut now) = (6, io.w.incarnations());
    while left > 0 {
        left -= 1;
        if now != io.w.incarnations() {
            (left, now) = (6, io.w.incarnations());
        }
        match in_calls(&names, io, &accepted) {
            Err(Error::Newer(list, _)) => {
                // Once the keeper is confirmed, the shards serve what the map gives
                // them: what they stand beside was shown before that.
                let confirmed = first && io.steps.iter().any(|s| s.starts_with("raise"));
                assert!(
                    !confirmed
                        || parts != io.w.incarnations()
                        || list
                            .iter()
                            .all(|n| accepted.iter().any(|a| remainder(io.w, a, n))),
                    "SHOWN AFTER THE KEEPER WAS CONFIRMED: {list:?} after {:?}",
                    io.steps
                );
                // A new clock reading or map version alone is not progress.
                let but_map = |n: &newer::Newer| newer::Newer {
                    map: 0,
                    at: 0,
                    ..n.clone()
                };
                let twice = |n: &&newer::Newer| accepted.iter().any(|a| but_map(a) == but_map(n));
                let twice: Vec<_> = list.iter().filter(twice).collect();
                assert!(twice.is_empty(), "accepted, and shown again: {twice:?}");
                io.w.accepted.borrow_mut().extend(list.clone());
                accepted.extend(list);
            }
            Ok(r) => {
                // A part put back meanwhile has it otherwise.
                if parts == io.w.incarnations()
                    && io.w.lives.get()
                    && !io.w.unaware.get()
                    && io.w.older.borrow().is_empty()
                {
                    let context = format!("{:?}", io.steps);
                    io.w.is_not_left_whole(&r, &fenced, &ahead, &context);
                    io.w.has_a_server(&r, &context);
                }
                // An SDK before 0.19 cannot compare: the advice says so instead.
                if r.clean() && io.w.lives.get() && io.w.older.borrow().is_empty() {
                    let before = r.keeper.as_ref().map(|k| k.accepted.clone());
                    accepted.extend(before.unwrap_or_default());
                    io.w.left_behind(&r, &accepted);
                }
                return Ok(r);
            }
            // It has waited for thousands of alarms by then ([`Io::wait`]).
            Err(Error::NotBuilt(why)) => {
                let same = parts == io.w.incarnations();
                let new = io.w.older.borrow().is_empty() && !io.w.unaware.get();
                let lines = io.w.report(Some(io.w.highest())).lines;
                let lines: Vec<_> = lines.iter().map(ToString::to_string).collect();
                assert!(
                    !(same && new && io.w.lives.get()),
                    "THE REPAIR NEVER ENDS: {why}: {lines:?} after {:?}",
                    io.steps
                );
                return Err(Error::NotBuilt(why));
            }
            r => return r,
        }
    }
    panic!("the list never ends: {accepted:?}")
}
impl World {
    /// Which part has been put back how often.
    fn incarnations(&self) -> Vec<(u64, u64)> {
        let of = |a: &RefCell<Actor>| (a.borrow().scope, a.borrow().restores);
        let dir = (0, self.dir_restores.get());
        self.actors.values().map(of).chain([dir]).collect()
    }
    /// Whether the keeper answers for the map.
    pub(super) fn confirmed(&self) -> bool {
        let dir = &mut MDir { w: self };
        crate::shard::keeper::trusted(&mut self.ctx(KEEPER, true), dir).unwrap_or(false)
    }
    /// The rows of each shard that the map gives another shard, which lacks them, or has
    /// them under no higher number and with another value. From the rows
    /// and the map alone, not as a repair works it out.
    pub(super) fn beside_the_map(&self) -> Vec<Beside> {
        let map = self.map();
        let all: Vec<_> = (0..SHARDS).map(|n| self.held_by(&shard(n))).collect();
        let names = Names::new("kv", "m");
        let mut out = Vec::new();
        for (n, rows) in (0..).zip(&all) {
            for (k, (v, value)) in rows {
                let to = &map.lookup(directory::point(k)).unwrap().target;
                let named = names.shard_number(to).unwrap();
                let there = all[named as usize].get(k);
                let same = there.is_some_and(|(t, theirs)| t > v || theirs == value);
                if named != n && !same {
                    let q = "SELECT expires_at FROM wasmkeep_shard_kv WHERE key = ?1";
                    let row = self
                        .ctx(&shard(n), true)
                        .query(q, &[Value::Blob(k.clone())]);
                    let ends = node::int(row.unwrap().first().and_then(|r| r.first()));
                    out.push((n, named, k.clone(), ends));
                }
            }
        }
        out
    }
    /// At the confirmation: each of those rows is on a list that an operator has
    /// accepted, which counts exactly the ones that are there.
    fn told_before_it_is_confirmed(&self, context: &str) {
        let older = self.older.borrow();
        let beside: Vec<_> = self
            .beside_the_map()
            .into_iter()
            .filter(|(n, to, ..)| !older.contains(&shard(*n)) && !older.contains(&shard(*to)))
            .collect();
        let kept = self.report(Some(self.highest())).keeper;
        let kept = kept.map(|k| k.accepted).unwrap_or_default();
        let accepted = self.accepted.borrow();
        let on = |a: &newer::Newer, (n, to, k, _): &Beside| {
            let p = directory::point(k);
            (a.shard, a.named) == (*n, *to) && a.lo <= p && a.hi.is_none_or(|h| p < h)
        };
        let exact = |a: &&newer::Newer| {
            let lives = |r: &&Beside| r.3.is_none_or(|t| t > a.at);
            let there = beside.iter().filter(lives).filter(|r| on(a, r)).count() as u64;
            there == a.gone + a.older + a.other
        };
        let good: Vec<_> = accepted.iter().chain(&kept).filter(exact).collect();
        let lives = |r: &&Beside| r.3.is_none_or(|t| t > self.now.get());
        let not = beside.iter().filter(lives);
        let not = not.filter(|r| !good.iter().any(|a| on(a, r)));
        let not: Vec<_> = not
            .map(|(n, to, k, _)| format!("{} of {n}, for {to}", String::from_utf8_lossy(k)))
            .collect();
        assert!(
            not.is_empty(),
            "CONFIRMED, AND NOT TOLD: {not:?} ({context}); accepted {accepted:?}"
        );
    }
    /// The ranges that a source holds whole behind its fence, for the shard that the map
    /// names and that has not opened them: from when, to when, the two, and the change.
    fn fenced_for_the_map(&self) -> Vec<(u64, Option<u64>, u64, u64)> {
        let (map, names) = (self.map(), Names::new("kv", "m"));
        let of = |n: u64| {
            let c = self.change_row(&shard(n))?;
            let fenced = matches!(c.step, Step::Closed | Step::Sealed | Step::Committed);
            let to = c.peer.clone()?;
            let over = |e: &&directory::Entry| {
                e.hi.is_none_or(|h| c.lo < h) && c.hi.is_none_or(|h| e.lo < h)
            };
            let named = map.entries.iter().filter(over).all(|e| e.target == to);
            let row = self.change_row(&to);
            let open = row.is_some_and(|t| t.op == c.op && t.step == Step::Open);
            let source = c.side == Side::Source && fenced && named && !open;
            source.then(|| (c.lo, c.hi, n, names.shard_number(&to).unwrap()))
        };
        (0..SHARDS).filter_map(of).collect()
    }
    /// A repair has ended: where a source held a range whole for the shard that the map
    /// names, which had nothing newer, somebody serves it, or a line says what is in the
    /// way. `none` alone is no reason: the rows were there.
    fn is_not_left_whole(
        &self,
        report: &Report,
        fenced: &[(u64, Option<u64>, u64, u64)],
        ahead: &[bool],
        context: &str,
    ) {
        for ((lo, hi, source, target), ahead) in fenced.iter().zip(ahead) {
            let none = report.lines.iter().any(|l| {
                matches!(l, Line::Unserved { lo: a, hi: b }
                    if b.is_none_or(|b| *lo < b) && hi.is_none_or(|h| *a < h))
            });
            let lines: Vec<_> = report.lines.iter().map(ToString::to_string).collect();
            assert!(
                *ahead || !none,
                "SET ASIDE WHOLE: {lo:x}, whole on {source} for {target}: {lines:?} after {context}"
            );
        }
    }
    /// Whether that target has a row that is newer than the source's, or another.
    fn is_ahead(&self, (lo, hi, source, target): &(u64, Option<u64>, u64, u64)) -> bool {
        let theirs = self.held_by(&shard(*source));
        self.held_by(&shard(*target)).iter().any(|(k, (v, value))| {
            let p = directory::point(k);
            let there = theirs.get(k);
            *lo <= p
                && hi.is_none_or(|h| p < h)
                && there.is_some_and(|(t, own)| v >= t && own != value)
        })
    }
    /// A repair has ended. In a copy of this world the hold is lifted and everything runs:
    /// then each range of the map answers a read, or a line of the report over that range
    /// says that it does not, and the advice what to do.
    ///
    /// Asked of every repair that ends, but for four kinds of worlds: one whose hosts do
    /// not count a restore, one with shards of an older SDK, one in which a part was put
    /// back while the repair ran, and one in which the hold was lifted meanwhile. `WASMKEEP_SHARD_KINDS=1` prints what it met.
    fn has_a_server(&self, report: &Report, context: &str) {
        if report.lines.iter().any(|l| matches!(l, Line::NotHeld(_))) {
            return;
        }
        // At its number or above, the target would call the change that waits ended, and
        // its source would set the only good rows aside.
        for l in &report.lines {
            if let Line::Blocked { shard, op } = l {
                let ended = report.shards[*shard as usize].as_ref().unwrap().ended;
                assert!(
                    ended < *op,
                    "ENDED AT THE TARGET: {l}, ended {ended}: {context}"
                );
            }
        }
        let film = FILM.with_borrow_mut(Option::take);
        let calls = CALLS.with_borrow_mut(Option::take);
        let commits = COMMITS.with_borrow_mut(Option::take);
        let w = restored_with(self.config, 7, &self.frame(), &[]);
        let keys: Vec<_> = (0..SHARDS).flat_map(|n| w.held_by(&shard(n))).collect();
        let answers = |p: u64| {
            let named = w.map().lookup(p).unwrap().target.clone();
            let ranges = node::ranges_in(&mut w.ctx(&named, true)).unwrap().0;
            let mut over = ranges.iter().filter(|r| r.state == State::Serving);
            let key = keys.iter().find(|(k, _)| directory::point(k) == p);
            let read = |k: &[u8]| w.client(&named, k, KeyOp::Get);
            over.any(|r| r.lo <= p && r.hi.is_none_or(|h| p < h))
                && key.is_none_or(|(k, _)| matches!(read(k), Ok((200 | 404, _))))
        };
        let mut points: Vec<u64> = keys.iter().map(|(k, _)| directory::point(k)).collect();
        points.extend(w.map().entries.iter().map(|e| e.lo));
        for v in report.shards.iter().flatten() {
            points.extend(v.ranges.iter().map(|r| r.lo));
        }
        points.sort_unstable();
        points.dedup();
        for _ in 0..200 {
            points.retain(|p| !answers(*p));
            let Some((at, name)) = w.next_alarm().filter(|_| !points.is_empty()) else {
                break;
            };
            w.now.set(w.now.get().max(at) + 7);
            w.fire(&name);
        }
        let told = |p: u64| {
            let within = |lo: u64, hi: Option<u64>| lo <= p && hi.is_none_or(|h| p < h);
            let changes = |op: u64| {
                let all = report.shards.iter().flatten();
                all.filter_map(|v| v.change.as_ref())
                    .any(|c| c.op == Some(op) && within(c.lo, c.hi))
            };
            report.lines.iter().filter(|l| l.blocks()).any(|l| match l {
                Line::Two { lo, hi, .. }
                | Line::Unserved { lo, hi }
                | Line::Lost { lo, hi, .. }
                | Line::Stale { lo, hi, .. }
                | Line::Incoming { lo, hi, .. }
                | Line::Unnamed { lo, hi, .. } => within(*lo, *hi),
                Line::Blocked { op, .. }
                | Line::Behind { op, .. }
                | Line::Ungranted { op, .. }
                | Line::Orphan { op, .. } => changes(*op),
                _ => false,
            })
        };
        let advice = crate::shard::advice::advice(&Names::new("kv", "m"), report);
        let lines: Vec<_> = report.lines.iter().map(ToString::to_string).collect();
        if std::env::var("WASMKEEP_SHARD_KINDS").is_ok() {
            eprintln!(
                "ASKED clean {} left {} {lines:?}",
                report.clean(),
                points.len()
            );
        }
        for p in points {
            let say = |what: &str| {
                let text =
                    format!("LEFT WITHOUT A SERVER, {what}: {p:x}: {lines:?} after {context}");
                if std::env::var("WASMKEEP_SHARD_KINDS").is_ok() {
                    eprintln!("{text}");
                } else {
                    panic!("{text}");
                }
            };
            if report.clean() {
                say("and clean");
            } else if !told(p) {
                say("no line");
            } else if advice.is_empty() {
                say("no advice");
            }
        }
        w.serves_what_was_blocked(report, &format!("{lines:?} after {context}"));
        FILM.with_borrow_mut(|f| *f = film);
        CALLS.with_borrow_mut(|c| *c = calls);
        COMMITS.with_borrow_mut(|c| *c = commits);
    }
    /// The hold is lifted while rows aside keep a change out, and each shard asks for
    /// other changes. Then the operator clears those rows as the advice says, and the map
    /// serves that range. If nothing but this is wrong.
    fn serves_what_was_blocked(&self, report: &Report, context: &str) {
        let only = |l: &&Line| !matches!(l, Line::Blocked { .. } | Line::Ungranted { .. });
        if report.clean() || report.lines.iter().filter(|l| l.blocks()).any(|l| only(&l)) {
            return;
        }
        let run = || {
            for _ in 0..80 {
                let Some((at, name)) = self.next_alarm() else {
                    break;
                };
                self.now.set(self.now.get().max(at) + 7);
                self.fire(&name);
            }
        };
        let change = |op: u64| {
            let all = report.shards.iter().flatten();
            let mut all = all.filter_map(|v| v.change.as_ref());
            all.find(|c| c.source && c.op == Some(op)).unwrap()
        };
        // Whatever else was left over: the keeper has it for its own.
        let current = report.keeper.as_ref().and_then(|k| k.current.as_ref());
        let blocked = |l: &Line| matches!(l, Line::Blocked { op, .. } if current.is_some_and(|g| g.op == *op));
        let lines = &report.lines;
        assert!(
            lines.iter().any(blocked),
            "NOT THE KEEPER'S: {current:?}: {context}"
        );
        for e in &self.map().entries {
            let at = e.lo + e.hi.map_or(u64::MAX - e.lo, |h| h - e.lo) / 2;
            let left = Kind::Merge {
                keep: directory::Keep::Left,
            };
            let right = Kind::Merge {
                keep: directory::Keep::Right,
            };
            for kind in [left, right, Kind::Split { at }] {
                let mut b = Writer::default();
                let (lo, hi) = (e.lo, e.hi);
                change::Ask { lo, hi, kind }.encode(&mut b);
                let _ = self.deliver(DRIVER, &e.target, "start", &b.finish());
                run();
            }
        }
        for l in &report.lines {
            let Line::Blocked { shard, op } = l else {
                continue;
            };
            let c = change(*op);
            let over = |lo: u64, hi: Option<u64>| {
                hi.is_none_or(|h| c.lo < h) && c.hi.is_none_or(|h| lo < h)
            };
            self.set_hold(Some("m"));
            for l in &report.lines {
                if let Line::Aside {
                    shard: n, lo, hi, ..
                } = l
                    && n == shard
                    && over(*lo, *hi)
                {
                    drops_aside(self, *n, *lo);
                }
            }
            self.set_hold(None);
            run();
            let named = self.map().lookup(c.lo).unwrap().target.clone();
            let ranges = node::ranges_in(&mut self.ctx(&named, true)).unwrap().0;
            let serves = |r: &Range| {
                r.state == State::Serving && r.lo <= c.lo && r.hi.is_none_or(|h| c.lo < h)
            };
            assert!(
                ranges.iter().any(serves),
                "CLEARED, AND NOT SERVED: {:x}: {context}",
                c.lo
            );
        }
    }
    /// After a repair that ended clean: a row that the map's shard lacks, or has
    /// under a lower number, or the same with another value, is on a shard that a
    /// list has named, or travels in a change; or a client deleted it. Without the hold
    /// there is no list, and a line of the report names it.
    fn left_behind(&self, report: &Report, accepted: &[newer::Newer]) {
        let map = self.map();
        let deletes = self.deletes.borrow();
        for n in 0..SHARDS {
            let moving = self.change_row(&shard(n));
            for (k, (v, value)) in self.held_by(&shard(n)) {
                let p = directory::point(&k);
                let to = &map.lookup(p).unwrap().target;
                let travels = moving
                    .as_ref()
                    .is_some_and(|c| c.lo <= p && c.hi.is_none_or(|h| p < h));
                if *to == shard(n) || travels || deletes.get(&k).is_some_and(|d| *d >= v) {
                    continue;
                }
                let there = self.held_by(to).get(&k).cloned();
                let behind = match &there {
                    None => true,
                    Some((t, theirs)) => *t <= v && *theirs != value,
                };
                let on = |a: &newer::Newer| a.shard == n && a.lo <= p && a.hi.is_none_or(|h| p < h);
                let line = |l: &Line| {
                    matches!(l, Line::LeftBehind { shard, lo, hi, .. }
                        | Line::NotCompared { shard, lo, hi, .. }
                        if *shard == n && *lo <= p && hi.is_none_or(|h| p < h))
                };
                let told = accepted.iter().any(on) || report.lines.iter().any(line);
                assert!(
                    !behind || told,
                    "NOT ON THE LIST: {} of shard {n} at {v}, {to} has {there:?}: {accepted:?}",
                    String::from_utf8_lossy(&k)
                );
            }
        }
    }
}
impl Io<'_> {
    /// Somebody else does something, after each step and while a move goes on.
    fn meanwhile(&self, context: &str) {
        let Some(mut f) = MEANWHILE.with_borrow_mut(Option::take) else {
            return self.never_more(context);
        };
        f(self.w);
        MEANWHILE.with_borrow_mut(|m| *m = Some(f));
        self.w.never_two(&format!("{context}, and meanwhile"));
    }
}
impl Io<'_> {
    fn asks(&self, to: &str, op: &str, body: &[u8]) -> Result<Vec<u8>, Error> {
        if op == "beside" && UPLOADS.with(Cell::get) {
            return Err(Error::Call("503 not uploaded".into()));
        }
        for _ in 0..20 {
            match self.w.deliver(DRIVER, to, op, body) {
                Ok((200, b)) => return Ok(b),
                Ok((503, _)) | Err(_) => {}
                Ok((s, b)) => {
                    let text = String::from_utf8_lossy(&b).into_owned();
                    return Err(Error::Call(format!("{s} {text}")));
                }
            }
        }
        Err(Error::Call(format!("{to} does not answer {op}")))
    }
}
impl RepairIo for Io<'_> {
    fn report(&mut self) -> Result<Report, Error> {
        Ok(self.w.report(Some(
            HIGHEST.with(Cell::get).unwrap_or_else(|| self.w.highest()),
        )))
    }
    fn apply(&mut self, step: &RepairStep, of: Option<&str>) -> Result<(), Error> {
        self.steps.push(step.to_string());
        STEPS.with_borrow_mut(|s| s.push(step.to_string()));
        let cut = CUT.with(Cell::get);
        if cut > 0 && self.steps.len() > cut {
            return Err(Error::Call("the repair was cut off".into()));
        }
        let (to, op, body) = match step {
            RepairStep::Raise { op, shard, read } => {
                let raise = repair::Raise {
                    op: *op,
                    shard: *shard,
                    read: read.clone().filter(|_| !OLDER_REPAIR.with(Cell::get)),
                };
                (KEEPER.to_owned(), "raise", raise.encode())
            }
            RepairStep::Abandon { op } => {
                let mut b = Writer::default();
                b.u64(*op);
                (KEEPER.to_owned(), "abandon", b.finish())
            }
            s => (
                shard(repair::step_shard(s).unwrap()),
                "repair",
                repair::encode_step_of(s, of).unwrap(),
            ),
        };
        let first = op == "raise" && self.w.lives.get() && !self.w.confirmed();
        let r = self
            .w
            .deliver(DRIVER, &to, op, &body)
            .map_err(Error::Call)?;
        if first && self.w.confirmed() {
            self.w
                .told_before_it_is_confirmed(&format!("{:?}", self.steps));
        }
        self.meanwhile(&format!("after {step}"));
        match r.0 {
            200 => Ok(()),
            s => Err(Error::Call(format!(
                "{step}: {s} {}",
                String::from_utf8_lossy(&r.1)
            ))),
        }
    }
    fn accept(&mut self, list: &[newer::Newer]) -> Result<(), Error> {
        if KEEPS_NOTHING.with(Cell::get) {
            return Ok(());
        }
        let mut w = Writer::default();
        newer::put(&mut w, list);
        match self
            .w
            .deliver(DRIVER, KEEPER, "accept-exactly", &w.finish())
        {
            // As the host's: a keeper before 0.20 keeps no list.
            Ok((200 | 404, _)) => Ok(()),
            Err(e) if e == "404" => Ok(()),
            r => Err(Error::Call(format!("accept: {r:?}"))),
        }
    }
    fn newer(
        &mut self,
        report: &Report,
        steps: Option<&[RepairStep]>,
        known: &[newer::Newer],
    ) -> Result<Vec<newer::Newer>, Error> {
        if !self.w.lives.get() {
            return Ok(Vec::new());
        }
        let names = Names::new("kv", "m");
        let known = (known, self.w.now.get());
        newer::list(&names, report, steps, known, &mut |to, op, body| {
            self.asks(to, op, &body)
        })
    }
    fn between(
        &mut self,
        report: &Report,
        shards: (u64, u64),
        range: (u64, Option<u64>),
    ) -> Result<Option<newer::Newer>, Error> {
        if !self.w.lives.get() {
            return Ok(None);
        }
        let (names, now) = (Names::new("kv", "m"), self.w.now.get());
        let ask = &mut |to: &str, op: &str, body: Vec<u8>| self.asks(to, op, &body);
        newer::between(&names, report, shards, range, now, ask)
    }
    fn time(&mut self) -> bool {
        let call = CALL.with(Cell::get);
        call == 0 || self.steps.len() - self.begun < call
    }
    fn wait(&mut self) -> bool {
        self.waits += 1;
        let Some((t, name)) = self.w.next_alarm() else {
            return self.waits < 2_000;
        };
        self.w.now.set(self.w.now.get().max(t) + 3);
        self.w.fire(&name);
        self.meanwhile(&format!("after {name}'s alarm, repairing"));
        // A held shard serves no key: a move's pages never wait for the
        // copy's pace (a retry after a failure, with its backoff, may).
        if let Some(c) = self.w.change_row(&name)
            && c.kind == Some(Kind::Move)
            && c.step == Step::Copying
            && c.backoff == 0
        {
            assert_eq!(c.retry_at, 0, "a held move was paced: {c:?}");
            self.moved_pages += 1;
        }
        self.waits < 20_000
    }
}
/// Holds the map, repairs it, and checks what the record promises: at most
/// one server at every event, and no write lost. A row the repair deletes
/// may go only if, after it, a `serving` range holds its key at a strictly
/// higher version: an older copy, which the protocol takes away (a
/// committed source cleans what its target serves). A deleted row newer
/// than what is served after is a write lost (#830). Returns the last
/// report and the steps taken.
fn repair_held(w: &World, c: &Clients) -> (Report, Vec<String>) {
    match try_repair_held(w, c) {
        Ok(r) => r,
        Err((e, steps)) => panic!("repair: {e:?} after {steps:?}"),
    }
}
/// [`repair_held`], a refusal returned with the steps taken before it.
fn try_repair_held(w: &World, _c: &Clients) -> Result<(Report, Vec<String>), (Error, Vec<String>)> {
    let before = w.rows();
    w.set_hold(Some("m"));
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: Vec::new(),
        begun: 0,
        baseline: ranges_of(w),
    };
    let report = match accepting(&mut io) {
        Ok(r) => r,
        Err(e @ Error::Refused(_)) => return Err((e, io.steps)),
        Err(e) => {
            let rows: Vec<String> = (0..3)
                .map(|n| {
                    format!(
                        "{n}: {:?} {:?}",
                        w.change_row(&shard(n)),
                        node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0
                    )
                })
                .collect();
            panic!(
                "repair: {e:?} after {:?}; {rows:#?}; keeper busy {}",
                io.steps,
                w.keeper_busy()
            );
        }
    };
    if report.clean() {
        assert!(doubled(w).is_empty(), "clean, yet served by two");
    }
    if io.moved_pages > 0 {
        io.steps
            .push(format!("held move alarms unpaced: {}", io.moved_pages));
    }
    no_write_lost(w, &before, &format!("by the repair after {:?}", io.steps));
    Ok((report, io.steps))
}
/// The rows of `before` that no shard has now, nor serves at a higher version.
pub(super) fn gone(
    w: &World,
    before: &BTreeSet<(Vec<u8>, Vec<u8>, u64)>,
) -> BTreeSet<(Vec<u8>, Vec<u8>, u64)> {
    let (after, served) = (w.rows(), w.served());
    let lost = before
        .difference(&after)
        .filter(|(key, _, version)| served.get(key).is_none_or(|v| v <= version))
        .filter(|(key, _, version)| w.deletes.borrow().get(key).is_none_or(|v| v < version));
    lost.cloned().collect()
}
/// The row rule both sweeps share: a row held in `before` and gone now may
/// go only if a `serving` range holds its key at a version strictly higher
/// than its own, or if a client had deleted that very row, or a later one of
/// its key: a restore brought it back, and nothing of it is owed. Any other
/// is a write lost (#830, #835).
fn no_write_lost(w: &World, before: &BTreeSet<(Vec<u8>, Vec<u8>, u64)>, context: &str) {
    let gone = gone(w, before);
    assert!(
        gone.is_empty(),
        "rows deleted {context}, none served after at a higher version: a write lost: {gone:?}"
    );
}
/// The hold lifted: the map settles, and every key is served by the one
/// shard the map names; nothing is left moving.
fn lifted(w: &World, c: &Clients, context: &str) {
    let before = w.rows();
    w.set_hold(None);
    w.settle(c, 20_000);
    assert!(w.quiescent(), "not quiescent ({context})");
    // What the protocol does once the hold is lifted loses no write either
    // (#835: its guard once emptied a target ahead of its source).
    no_write_lost(w, &before, &format!("after the lift ({context})"));
    let map = w.map();
    let mut serving = Vec::new();
    for n in 0..SHARDS {
        for r in node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0 {
            if r.state == State::Serving {
                assert!(!r.held, "{context}");
                for e in &map.entries {
                    if e.lo < r.hi.unwrap_or(u64::MAX) && r.lo < e.hi.unwrap_or(u64::MAX) {
                        assert_eq!(e.target, shard(n), "{context}: {r:?} against {e:?}");
                    }
                }
                serving.push((r.lo, r.hi));
            }
        }
    }
    assert!(covers_once(&serving), "{serving:?} ({context})");
}

/// One repair of the held map, whatever came before.
pub(super) fn repair_once(w: &World) -> Result<Report, Error> {
    w.set_hold(Some("m"));
    STEPS.with_borrow_mut(Vec::clear);
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    };
    accepting(&mut io)
}
/// What a repair says with its list, before anything is accepted.
pub(super) fn list_of(w: &World) -> Option<String> {
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    };
    match repair::run(&Names::new("kv", "m"), &mut io, &[]) {
        Err(Error::Newer(_, text)) => {
            assert!(io.steps.is_empty(), "{:?}", io.steps);
            text
        }
        r => r.map(|_| None).unwrap(),
    }
}
/// How many shards one repair stops for, by its list; then it goes on with it.
pub(super) fn stops_for(w: &World) -> usize {
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    };
    match repair::run(&Names::new("kv", "m"), &mut io, &[]) {
        Err(Error::Newer(list, _)) => {
            w.accepted.borrow_mut().extend(list.clone());
            repair::run(&Names::new("kv", "m"), &mut io, &list).unwrap();
            list.len()
        }
        r => r.map(|_| 0).unwrap(),
    }
}
/// What a repair with that list in hand stops for, if anything.
pub(super) fn listed(w: &World, accepted: &[newer::Newer]) -> Option<Vec<newer::Newer>> {
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    };
    let names = Names::new("kv", "m");
    // Only asked: its steps are not taken.
    let report = io.report().unwrap();
    let steps = repair::plan(&names, &report).unwrap();
    let before = report.keeper.as_ref().unwrap().accepted.clone();
    let known = [accepted, &before].concat();
    let confirmed = !report.keeper.as_ref().unwrap().unconfirmed;
    let list = io
        .newer(&report, confirmed.then_some(&steps), &known)
        .unwrap();
    if newer::not_accepted(&list, accepted, &before).is_empty() {
        return None;
    }
    let Err(Error::Newer(shown, _)) = repair::run(&names, &mut io, accepted) else {
        panic!("it goes on with {list:?}");
    };
    assert!(io.steps.is_empty(), "{:?}", io.steps);
    Some(shown)
}
pub(super) fn repaired_with(w: &World, accepted: &[newer::Newer]) {
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    };
    w.accepted.borrow_mut().extend(accepted.to_vec());
    repair::run(&Names::new("kv", "m"), &mut io, accepted).unwrap();
}
pub(super) fn io_of(w: &World) -> Io<'_> {
    Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    }
}
/// The first plan's steps, once: what a repair does before anything else runs.
pub(super) fn repair_first(w: &World) -> Result<(), Error> {
    w.set_hold(Some("m"));
    let mut io = Io {
        w,
        waits: 0,
        moved_pages: 0,
        steps: vec![],
        begun: 0,
        baseline: ranges_of(w),
    };
    for _ in 0..3 {
        let report = io.report()?;
        let steps = repair::plan(&Names::new("kv", "m"), &report)?;
        // Its list is accepted unread.
        let list = io.newer(&report, None, &[])?;
        w.accepted.borrow_mut().extend(list);
        for s in &steps {
            let n = repair::step_shard(s).map_or(0, |n| n as usize);
            let of = report.shards.get(n).and_then(Option::as_ref);
            io.apply(s, of.and_then(|v| v.incarnation.as_deref()))?;
        }
        if steps.iter().any(|s| matches!(s, RepairStep::Raise { .. })) {
            break;
        }
    }
    Ok(())
}
/// Held, repaired and lifted, until `check` has nothing to say and nothing
/// moves: how many times that took, or what is left.
pub(super) fn repair_and_lift(w: &World) -> String {
    repair_checked(w, true, |_| {})
}
/// [`repair_and_lift`]; `rows`: every row it takes must be served after it at
/// a higher version, which holds where clients deleted nothing.
pub(super) fn repair_checked(w: &World, rows: bool, operator: impl FnOnce(&Report)) -> String {
    // A client took it away, and the source its old copy since.
    let deleted = |k: &Vec<u8>, v: u64| w.deletes.borrow().get(k).is_some_and(|d| *d >= v);
    for round in 0..4 {
        let before = w.rows();
        for _ in 0..2_000 {
            if w.quiescent() {
                break;
            }
            let Some((t, n)) = w.next_alarm() else { break };
            w.now.set(w.now.get().max(t) + 7);
            w.fire(&n);
        }
        let report = w.report(Some(SHARDS - 1));
        let served = w.served();
        let after = w.rows();
        let gone = before
            .difference(&after)
            .filter(|(k, _, v)| served.get(k).is_none_or(|s| s < v) && !deleted(k, *v))
            .count();
        if rows && gone > 0 {
            return format!("LOST {gone} rows after lift {round}");
        }
        if report.clean() && w.quiescent() {
            return format!("ok, {round} repairs");
        }
        w.set_hold(Some("m"));
        let mut io = Io {
            w,
            waits: 19_500,
            moved_pages: 0,
            steps: vec![],
            begun: 0,
            baseline: ranges_of(w),
        };
        let before = w.rows();
        let r = accepting(&mut io);
        let served = w.served();
        let after = w.rows();
        let gone = before
            .difference(&after)
            .filter(|(k, _, v)| served.get(k).is_none_or(|s| s < v) && !deleted(k, *v))
            .count();
        if rows && gone > 0 {
            return format!("LOST {gone} rows in repair {round}");
        }
        match r {
            Ok(r) if r.clean() => w.set_hold(None),
            Ok(r) => {
                operator(&r);
                let kinds: BTreeSet<String> = r
                    .lines
                    .iter()
                    .filter(|l| l.blocks())
                    .map(|l| l.to_string().split(' ').next().unwrap().to_owned())
                    .collect();
                return format!("operator {kinds:?}");
            }
            Err(e) => return format!("{e:?}").chars().take(45).collect(),
        }
    }
    let report = w.report(Some(SHARDS - 1));
    let lines: Vec<String> = report.lines.iter().map(ToString::to_string).collect();
    format!("never clean: quiet {} {lines:?}", w.quiescent())
}

/// A run's frames: the world after every event of one change (and its
/// start), with clients writing.
fn frames(seed: u64, merge: bool) -> (Vec<Frame>, Clients) {
    frames_with(seed, merge, 0)
}
/// [`frames`], the first `lost` `open` calls lost before the target: the
/// frames then hold the target sealed and not yet opened.
pub(super) fn frames_with(seed: u64, merge: bool, lost: u32) -> (Vec<Frame>, Clients) {
    let mut r = if merge {
        two(seed)
    } else {
        Run::new(seed, small())
    };
    if lost > 0 {
        r.w.faults(true);
        r.w.f.borrow_mut().script = Some(Box::new({
            let mut n = 0;
            move |_, _, op, _| {
                if op == "open" && n < lost {
                    n += 1;
                    return Fate::LostBefore;
                }
                Fate::Deliver
            }
        }));
    }
    let mut out = vec![r.w.frame()];
    if merge {
        r.start(
            HALF,
            Kind::Merge {
                keep: directory::Keep::Left,
            },
        )
        .unwrap();
    } else {
        split_half(&mut r);
    }
    out.push(r.w.frame());
    for _ in 0..5_000 {
        let done = r.go(1, 1);
        out.push(r.w.frame());
        if done && r.w.quiescent() {
            break;
        }
    }
    assert!(r.w.quiescent());
    r.w.faults(false);
    (out, r.c)
}
/// A durable put of `value` at `key` through the current map, recorded as
/// the clients' known value; retried after an event while the shard
/// refuses it (a range held until the bucket has it).
pub(super) fn put_known(r: &mut Run, key: &[u8], value: &[u8]) {
    for _ in 0..50 {
        let target =
            r.w.map()
                .lookup(directory::point(key))
                .unwrap()
                .target
                .clone();
        let put = KeyOp::Put {
            value: value.to_vec(),
            options: PutOptions {
                durable: true,
                ..PutOptions::default()
            },
        };
        if let Ok((200, body)) = r.w.client(&target, key, put) {
            let v = Reader::new(&body).u64().unwrap();
            let known = r.c.known.get_mut(key).unwrap();
            known.prune(&r.w);
            known.durable(Some(value.to_vec()), Some(v));
            return;
        }
        let _ = r.go(1, 0);
    }
    panic!("{key:?}: a durable put was never acknowledged");
}
/// The keys of the upper half, which a split moves.
pub(super) fn upper_keys(r: &Run) -> Vec<Vec<u8>> {
    r.c.keys
        .iter()
        .filter(|k| directory::point(k) >= HALF)
        .cloned()
        .collect()
}
/// A split's frames with one reopening (#835): its first last page lost and
/// the clock past the close budget, so the source reopens into a new round;
/// then durable writes to keys of the upper half, which only the new
/// round's pages carry to the target. A source put back to before the
/// reopening, with its target after those pages, is behind a target that
/// holds acknowledged writes it does not.
pub(super) fn frames_reopened(seed: u64) -> (Vec<Frame>, Clients) {
    let mut r = Run::new(seed, small());
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, body| {
            if op == "page" && n < 1 && Page::decode(body).is_ok_and(|p| p.last > 0) {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let mut out = vec![r.w.frame()];
    let s = split_half(&mut r);
    out.push(r.w.frame());
    let (mut past_budget, mut wrote) = (false, false);
    for _ in 0..5_000 {
        let row = r.w.change_row(&s);
        if !past_budget && row.as_ref().is_some_and(|c| c.step == Step::Closed) {
            let budget = r.w.config.close_budget_ms;
            r.w.now.set(r.w.now.get() + budget + 1_000);
            past_budget = true;
        }
        if past_budget
            && !wrote
            && row
                .as_ref()
                .is_some_and(|c| c.round >= 2 && c.step == Step::Copying)
        {
            for (j, k) in upper_keys(&r).iter().take(4).enumerate() {
                put_known(&mut r, k, format!("r{seed}w{j}").as_bytes());
            }
            wrote = true;
            out.push(r.w.frame());
        }
        let done = r.go(1, 1);
        out.push(r.w.frame());
        if done && r.w.quiescent() {
            break;
        }
    }
    assert!(
        wrote,
        "seed {seed}: the source never reopened into a new round"
    );
    assert!(r.w.quiescent());
    r.w.faults(false);
    (out, r.c)
}

/// Section 9: both shards `serving` (the source put back before its fence,
/// the target after its activation). `check` names the range; `repair`
/// leaves one serving, the one the map names, and the other `aside`, with
/// no row deleted.
#[test]
fn both_serving_leaves_one_serving_and_one_aside() {
    let (f, c) = frames(60, false);
    let last = f.last().unwrap();
    let w = left(60, last, &[(&shard(0), &f[0])]);
    w.set_hold(Some("m"));
    assert!(w.report(Some(SHARDS - 1)).lines.contains(&Line::Two {
        lo: HALF,
        hi: None,
        shards: vec![0, 1]
    }));
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(
        report.lines.contains(&Line::Aside {
            shard: 0,
            lo: HALF,
            hi: None,
            rows: report.shards[0].as_ref().unwrap().ranges[1].rows,
        }),
        "{:?}",
        report.lines
    );
    let r0 = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
    assert_eq!(
        r0.iter().map(|r| (r.lo, r.hi, r.state)).collect::<Vec<_>>(),
        [(0, Some(HALF), State::Serving), (HALF, None, State::Aside)]
    );
    lifted(&w, &c, "both serving");
}

/// The operator deletes the rows that shard `n` keeps aside from `lo` on, as
/// `Admin::clear_aside` does it.
pub(super) fn drops_aside(w: &World, n: u64, lo: u64) {
    use crate::shard::auto::{self, AsideHow};
    let names = Names::new("kv", "m");
    for _ in 0..50 {
        let report = w.report(Some(SHARDS - 1));
        let rows = report.lines.iter().find_map(|l| match l {
            Line::Aside {
                shard, lo: a, rows, ..
            } if (*shard, *a) == (n, lo) => *rows,
            _ => None,
        });
        let Some(rows) = rows else { return };
        let of = report.shards[n as usize].as_ref().unwrap();
        let of = of.incarnation.clone().unwrap_or_default();
        let how = AsideHow::Drop { rows, of };
        let (hi, how) = crate::shard::aside_decision(&names, &report, n, lo, how).unwrap();
        let servers = auto::servers(&report, n, lo, hi);
        let body = auto::encode_aside(lo, hi, &how, SHARDS - 1, &servers);
        let (status, answer) = w.deliver(DRIVER, &shard(n), "aside", &body).unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
    }
    panic!("the rows aside are still there");
}
/// The operator's drop of an `aside` range holds to the count they looked
/// at: with more rows by now it is refused and nothing is deleted; with
/// fewer, as a drop that stopped after its first page leaves, the same call
/// finishes it.
#[test]
fn an_aside_range_is_dropped_only_up_to_the_count_the_operator_saw() {
    use crate::shard::auto::{self, AsideHow};
    let (f, c) = frames(60, false);
    let w = left(60, f.last().unwrap(), &[(&shard(0), &f[0])]);
    let (report, _) = repair_held(&w, &c);
    let names = Names::new("kv", "m");
    let count = |report: &Report| {
        report.lines.iter().find_map(|l| match l {
            Line::Aside { shard: 0, rows, .. } => *rows,
            _ => None,
        })
    };
    // What `Admin::clear_aside` does: `check`, the decision, then its call.
    let of = report.shards[0].as_ref().unwrap().incarnation.clone();
    let of = of.unwrap_or_default();
    let send = |seen: u64| {
        let how = AsideHow::Drop {
            rows: seen,
            of: of.clone(),
        };
        let report = w.report(Some(SHARDS - 1));
        let (hi, how) = crate::shard::aside_decision(&names, &report, 0, HALF, how)?;
        let servers = auto::servers(&report, 0, HALF, hi);
        let body = auto::encode_aside(HALF, hi, &how, SHARDS - 1, &servers);
        let (status, answer) = w.deliver(DRIVER, &shard(0), "aside", &body).unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
        Ok::<_, Error>(Reader::new(&answer).u64() == Some(1))
    };
    let seen = count(&report).expect("counted");
    assert!(seen > 4, "more than a page: {seen}");
    // One more row between the look and the call.
    {
        let mut ctx = w.ctx(&shard(0), true);
        let n = ctx
            .exec(
                "INSERT INTO wasmkeep_shard_kv (key, point, value, version, expires_at) \
                 SELECT CAST(key || '+' AS BLOB), point, value, version, expires_at \
                 FROM wasmkeep_shard_kv WHERE point >= ?1 LIMIT 1",
                &[node::pt(HALF)],
            )
            .unwrap();
        assert_eq!(n, 1);
        ctx.flush().unwrap();
    }
    let held = w.rows();
    let refused = send(seen);
    assert!(
        matches!(&refused, Err(Error::Refused(m))
            if m.contains(&format!("holds {} rows", seen + 1))
                && m.contains(&format!("the {seen} given"))
                && m.contains("export them again")),
        "{refused:?}"
    );
    assert_eq!(w.rows(), held, "refused, yet rows are gone");
    // The new count: the first page goes, and its answer is lost.
    assert!(!send(seen + 1).unwrap(), "one page is not all of it");
    let left = count(&w.report(Some(SHARDS - 1))).unwrap();
    assert!(left > 0 && left < seen, "{left} of {seen}");
    // The same call again finds fewer and finishes.
    let mut calls = 0;
    while !send(seen + 1).unwrap() {
        calls += 1;
        assert!(calls < 1_000);
    }
    let after = w.report(Some(SHARDS - 1));
    assert!(
        after.clean() && count(&after).is_none(),
        "{:?}",
        after.lines
    );
    lifted(&w, &c, "after the drop");
}

/// Section 9: rows split between a target ahead of its source (put back
/// sealed, before its activation) and a source that no longer has them
/// (after its cleaning). The incoming range is not dropped: sealed and
/// named by the map, it is opened.
#[test]
fn a_sealed_incoming_range_the_map_names_is_opened() {
    let (f, c) = frames_with(61, false, 3);
    let last = f.last().unwrap();
    let sealed = f
        .iter()
        .rev()
        .find(|fr| {
            let w = restored(61, fr, &[]);
            w.change_row(&shard(1))
                .is_some_and(|r| r.step == Step::Incoming && r.sealed > 0)
        })
        .expect("a frame with the target sealed");
    let w = left(61, last, &[(&shard(1), sealed)]);
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(steps.iter().any(|s| s.starts_with("open 1 ")), "{steps:?}");
    lifted(&w, &c, "sealed incoming");
}

/// #835: a fenced source put back behind a target that took a later round
/// (the source reopened, clients wrote to the range, and the target took
/// those rows in the new round), the keeper and the map at the end. Taken
/// on from its commit, the target refused its `open` as not sealed and the
/// guard emptied the copy, acknowledged writes with it. It is cancelled
/// instead, the copy set aside first: no write is lost, and the range is
/// served by none (neither copy is complete).
#[test]
fn a_source_behind_a_target_of_a_later_round_is_cancelled_not_committed() {
    let config = Config {
        page_rows: 1,
        ..small()
    };
    let mut r = Run::new(77, config);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |_, _, op, body| {
            if op == "page" && n < 1 && Page::decode(body).is_ok_and(|p| p.last > 0) {
                n += 1;
                return Fate::LostBefore;
            }
            Fate::Deliver
        }
    }));
    let s = split_half(&mut r);
    let step = |r: &Run| r.w.change_row(&s).map(|c| (c.step, c.round));
    for _ in 0..200 {
        if step(&r).is_some_and(|(st, _)| st == Step::Closed) {
            break;
        }
        let _ = r.go(1, 0);
    }
    assert_eq!(step(&r).map(|x| x.0), Some(Step::Closed));
    let closed = r.w.frame();
    r.w.now.set(r.w.now.get() + config.close_budget_ms + 1_000);
    for _ in 0..50 {
        if step(&r).is_some_and(|(_, round)| round == 2) {
            break;
        }
        let _ = r.go(1, 0);
    }
    assert_eq!(step(&r), Some((Step::Copying, 2)), "reopened");
    for k in upper_keys(&r).iter().take(4) {
        put_known(&mut r, k, b"NEWER");
    }
    let newer = |w: &World, n: u64| {
        let rows = w
            .ctx(&shard(n), true)
            .query(
                "SELECT count(*) FROM wasmkeep_shard_kv WHERE value = ?1",
                &[Value::Blob(b"NEWER".to_vec())],
            )
            .unwrap();
        node::int(rows[0].first()).unwrap()
    };
    let mut ahead = None;
    for _ in 0..200 {
        let t = r.w.change_row(&shard(1));
        if t.is_some_and(|t| t.step == Step::Incoming && t.round == 2 && t.sealed == 0)
            && newer(&r.w, 1) >= 1
        {
            ahead = Some(r.w.frame());
            break;
        }
        let _ = r.go(1, 0);
    }
    let ahead = ahead.expect("a frame with the target holding newer rows, round 2, not sealed");
    r.finish("reopened");
    let end = r.w.frame();
    let back = [(&*shard(0), &closed), (&*shard(1), &ahead)];
    let w = world_at(config, 77, &end, &back, false);
    let held = newer(&w, 1);
    let (report, steps) = repair_held(&w, &r.c);
    let aside = steps.iter().position(|s| s.starts_with("aside 1 "));
    let cancel = steps
        .iter()
        .position(|s| s.starts_with("adopt 0 ") && s.contains(" forget"));
    assert!(
        cancel.is_some() && cancel < aside,
        "the change forgotten, then the target's copy set aside: {steps:?}"
    );
    assert!(
        !steps.iter().any(|s| s.contains(" committed ")),
        "{steps:?}"
    );
    assert_eq!(newer(&w, 1), held, "the target's newer rows are kept");
    assert!(
        report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unserved { .. })),
        "{:?}",
        report.lines
    );
}

/// #830's case, on [`frames`] of seed 83: the source as it was at its copy's
/// first page, the target as it was later in the copy, past rows that the source
/// has no more, and the rest at the end, the grant ended.
fn left_inside_its_copy(f: &[Frame]) -> World {
    let first = |n: u64, is: &dyn Fn(&change::ChangeRow) -> bool| {
        f.iter()
            .find(|fr| {
                left(83, fr, &[])
                    .change_row(&shard(n))
                    .is_some_and(|c| is(&c))
            })
            .expect("a frame inside the copy")
    };
    let source = first(0, &|c| c.step == Step::Copying && c.pages >= 1);
    let target = first(1, &|c| c.step == Step::Incoming && c.have >= Some(3));
    left(
        83,
        f.last().unwrap(),
        &[(&shard(0), source), (&shard(1), target)],
    )
}
/// The hold arrives as a reopened range waits for the bucket, and a repair ends that
/// change: it leaves no range held. Nothing would release one afterwards in a shard
/// with a store of its own, whose alarm is only what [`node::on_alarm_with`] asks for.
#[test]
fn a_repair_leaves_no_range_held_after_a_reopening() {
    let (f, c) = frames_reopened(81);
    let mut met = 0;
    for frame in &f {
        let w = left(81, frame, &[]);
        let reopened = |c: &ChangeRow| c.step == Step::Copying && c.round >= 2;
        let copy = |c: &ChangeRow| c.step == Step::Incoming;
        if !w.change_row(&shard(0)).is_some_and(|c| reopened(&c))
            || !w.change_row(&shard(1)).is_some_and(|c| copy(&c))
        {
            continue;
        }
        met += 1;
        w.ctx(&shard(0), true)
            .exec(
                "UPDATE wasmkeep_shard_ranges SET held = 1 WHERE lo = ?1",
                &[node::pt(HALF)],
            )
            .unwrap();
        let (report, steps) = repair_held(&w, &c);
        assert!(report.clean(), "{:?} after {steps:?}", report.lines);
        let ranges = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
        assert!(!ranges.iter().any(|r| r.held), "{ranges:?} after {steps:?}");
        lifted(&w, &c, "reopened, and repaired");
    }
    assert!(met > 0);
}
/// A directory that was put back, to an older map or forward again, waits a while and
/// answers nobody. The keeper can ask it just before that ends, and `check` just
/// after: `check` is not clean then, and `repair` does not end as if it had confirmed
/// the map. In every order of the questions that a `status` asks.
#[test]
fn a_directory_that_does_not_answer_the_keeper_leaves_no_check_clean() {
    let (f, _) = frames(83, false);
    let (first, last) = (&f[0], f.last().unwrap());
    let names = Names::new("kv", "m");
    // The whole map before the split with the directory alone put back to that very
    // map, then the directory forward: `check` finds nothing else to say.
    for map in [first, last] {
        let w = restored(83, map, &[("directory", map)]);
        w.set_hold(Some("m"));
        let lines = |r: &Report| r.lines.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(lines(&w.report(Some(SHARDS - 1))), ["unconfirmed"]);
        for question in 1.. {
            NO_ANSWER.with(|n| n.set(question));
            let report = w.report(Some(SHARDS - 1));
            if NO_ANSWER.with(|n| n.replace(0)) > 0 {
                assert!(question > 1, "no question at all");
                break;
            }
            assert!(!report.clean(), "question {question}: {:?}", lines(&report));
            let advice = crate::shard::advice::advice(&names, &report);
            assert!(!advice.iter().any(|a| a.starts_with("Clean")), "{advice:?}");
            NO_ANSWER.with(|n| n.set(question));
            let r = repair_once(&w);
            NO_ANSWER.with(|n| n.set(0));
            let confirmed = w.report(Some(SHARDS - 1)).clean();
            assert!(confirmed || r.is_err(), "question {question}: {r:?}");
            if confirmed {
                break;
            }
        }
        repair_once(&w).unwrap();
        assert_eq!(lines(&w.report(Some(SHARDS - 1))), [""; 0]);
    }
}
/// #835: after #830's directed case both copies are aside, and the map
/// names the target. `clear_aside` refuses to reopen the target's copy,
/// which was never opened (version 0) and lacks what was never sent to it,
/// while the source still holds the range; once the source's range is
/// gone, the target's copy is the only one and reopening it is allowed.
#[test]
fn clear_aside_never_reopens_a_never_opened_copy_while_another_shard_holds_the_range() {
    use crate::shard::auto::AsideHow;
    let (f, c) = frames(83, false);
    let w = left_inside_its_copy(&f);
    let (report, _) = repair_held(&w, &c);
    let names = Names::new("kv", "m");
    let lo = report
        .lines
        .iter()
        .find_map(|l| match l {
            Line::Aside { shard: 1, lo, .. } => Some(*lo),
            _ => None,
        })
        .expect("the target's copy aside");
    let r = crate::shard::aside_decision(&names, &report, 1, lo, AsideHow::Reopen);
    assert!(
        matches!(&r, Err(Error::Refused(m)) if m.contains(&shard(0))),
        "{r:?}"
    );
    // The source's shard not answering must not read as "no other copy":
    // reopened then, the range would check clean once the source is back,
    // and the source's fuller copy could be dropped.
    let mut silent = report.clone();
    silent.shards[0] = None;
    silent
        .lines
        .retain(|l| !matches!(l, Line::Aside { shard: 0, .. }));
    silent.lines.push(Line::Silent(0));
    let r = crate::shard::aside_decision(&names, &silent, 1, lo, AsideHow::Reopen);
    assert!(
        matches!(&r, Err(Error::Refused(m)) if m.contains("not complete")),
        "{r:?}"
    );
    // The runbook's way out: the map put back to name the source, whose
    // range (opened, version 1 or more) reopens though the target's copy
    // is still aside.
    let src = report
        .lines
        .iter()
        .find_map(|l| match l {
            Line::Aside { shard: 0, lo, .. } => Some(*lo),
            _ => None,
        })
        .expect("the source's range aside");
    let mut back = report.clone();
    for e in &mut back.map.as_mut().unwrap().entries {
        e.target = shard(0);
    }
    let r = crate::shard::aside_decision(&names, &back, 0, src, AsideHow::Reopen);
    assert!(matches!(r, Ok((_, AsideHow::Reopen))), "{r:?}");
    // The source's range removed (its rows exported first): the target's
    // copy is the only one left.
    w.ctx(&shard(0), true)
        .exec(
            "DELETE FROM wasmkeep_shard_ranges WHERE state = 'aside'",
            &[],
        )
        .unwrap();
    let report = w.report(Some(SHARDS - 1));
    let r = crate::shard::aside_decision(&names, &report, 1, lo, AsideHow::Reopen);
    assert!(matches!(r, Ok((_, AsideHow::Reopen))), "{r:?}");
}

/// #830: the source put back to its copy's first page and the target to
/// later in the copy, past rows the source's restore took back, the keeper
/// at the end (the grant ended): the change is cancelled, and the target's
/// copy, never opened, is set aside first instead of dropped. The map,
/// past the commit, names the target: the source's range is then set
/// aside too, and the range is served by none (neither copy is complete).
#[test]
fn a_cancelled_changes_target_copy_is_set_aside_not_dropped() {
    let (f, c) = frames(83, false);
    let w = left_inside_its_copy(&f);
    let held = w.rows();
    let (report, steps) = repair_held(&w, &c);
    let aside = steps.iter().position(|s| s.starts_with("aside 1 "));
    let cancel = steps
        .iter()
        .position(|s| s.starts_with("adopt 0 ") && s.contains(" forget"));
    assert!(
        cancel.is_some() && cancel < aside,
        "the change forgotten, then the target's copy set aside: {steps:?}"
    );
    let r1 = node::ranges_in(&mut w.ctx(&shard(1), true)).unwrap().0;
    assert!(r1.iter().any(|r| r.state == State::Aside), "{r1:?}");
    let r0 = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
    assert!(r0.iter().any(|r| r.state == State::Aside), "{r0:?}");
    // No row of either shard is gone.
    assert!(held.is_subset(&w.rows()));
    assert!(
        report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unserved { .. })),
        "{:?}",
        report.lines
    );
}

/// Section 9: an incoming range no change brings and no rule can open (not
/// sealed): kept `aside`, never dropped, with its rows; the range it was
/// to bring is then served by none, which the report says.
#[test]
fn an_unsealed_incoming_range_is_kept_aside() {
    let (f, c) = frames(62, false);
    let last = f.last().unwrap();
    let partial = f
        .iter()
        .find(|fr| {
            let w = restored(62, fr, &[]);
            w.change_row(&shard(1))
                .is_some_and(|r| r.step == Step::Incoming && r.sealed == 0 && r.have > Some(0))
        })
        .expect("a frame with the target copying");
    let w = left(62, last, &[(&shard(1), partial)]);
    let (report, steps) = repair_held(&w, &c);
    assert!(steps.iter().any(|s| s.starts_with("aside 1 ")), "{steps:?}");
    let r1 = node::ranges_in(&mut w.ctx(&shard(1), true)).unwrap().0;
    assert!(r1.iter().any(|r| r.state == State::Aside), "{r1:?}");
    assert!(!report.clean());
    assert!(
        report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unserved { .. })),
        "{:?}",
        report.lines
    );
}

/// Section 9: a shard holding a range the map gives to another, with rows
/// in it (the source put back before the change, the target before its
/// first page): made the source of a move of that range to the shard the
/// map names, by the protocol, under the hold.
#[test]
fn a_range_the_map_gives_another_moves_there() {
    let (f, c) = frames(63, false);
    let last = f.last().unwrap();
    let w = left(63, last, &[(&shard(0), &f[0]), (&shard(1), &f[0])]);
    w.set_hold(Some("m"));
    let lines = w.report(Some(SHARDS - 1)).lines;
    assert!(
        lines
            .iter()
            .any(|l| matches!(l, Line::Unnamed { shard: 0, .. })),
        "{lines:?}"
    );
    let (report, steps) = repair_held(&w, &c);
    let st = ShardStatus::decode(&w.deliver(DRIVER, &shard(0), "status", &[]).unwrap().1).unwrap();
    assert!(report.clean(), "{:?} after {steps:?}; {st:?}", report.lines);
    assert!(steps.iter().any(|s| s.starts_with("move 0 ")), "{steps:?}");
    assert!(
        steps
            .iter()
            .any(|s| s.starts_with("held move alarms unpaced")),
        "{steps:?}"
    );
    // The rows of the upper half are on shard 1 now, served there.
    let rows1 = w
        .ctx(&shard(1), true)
        .query("SELECT count(*) FROM wasmkeep_shard_kv", &[])
        .unwrap();
    assert!(node::int(rows1[0].first()).unwrap() > 0);
    lifted(&w, &c, "moved");
}

/// Section 9: a grant with no source (the source put back before it asked)
/// is ended.
#[test]
fn a_grant_with_no_source_is_ended() {
    let (f, c) = frames(64, false);
    let last = f.last().unwrap();
    let granted = f
        .iter()
        .find(|fr| {
            let w = restored(64, fr, &[]);
            w.keeper_busy()
        })
        .expect("a frame with the grant held");
    let w = restored(64, &f[0], &[(KEEPER, granted)]);
    w.set_hold(Some("m"));
    let lines = w.report(Some(SHARDS - 1)).lines;
    assert!(
        lines.iter().any(|l| matches!(l, Line::Grant { .. })),
        "{lines:?}"
    );
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(!w.keeper_busy());
    lifted(&w, &c, "grant ended");
    let _ = last;
}

/// The last grant the keeper let in: its state, whether it has a map version,
/// and the map's version when it was let in, by the answer it recorded.
fn last_grant(w: &World) -> (String, bool, u64) {
    let rows = w
        .ctx(KEEPER, true)
        .query(
            "SELECT state, version IS NOT NULL, answer FROM wasmkeep_shard_grants WHERE op IS NOT NULL ORDER BY op DESC LIMIT 1",
            &[],
        )
        .unwrap();
    let answer = node::blob(rows[0].get(2)).unwrap();
    let mut r = Reader::new(&answer);
    r.u64().unwrap();
    r.bytes().unwrap();
    let Some(Value::Text(state)) = rows[0].first() else {
        panic!("{rows:?}")
    };
    (
        state.clone(),
        node::int(rows[0].get(1)).unwrap() != 0,
        r.u64().unwrap(),
    )
}

/// A keeper stopped after the directory took a split and before it wrote so,
/// its source put back to before it asked: `repair` ends the grant, and the
/// keeper's row then looks as one of a cancelled split, with no map version,
/// though the other shard serves the range. What tells them apart is the
/// version of the map, which a cancelled change leaves as the grant's answer
/// says it was. `actor restore` relies on it.
#[test]
fn an_abandoned_grant_the_map_took_is_told_from_a_cancelled_one_by_the_maps_version() {
    let (f, c) = frames(66, false);
    let last = f.last().unwrap();
    let granted = f
        .iter()
        .find(|fr| restored(66, fr, &[]).keeper_busy())
        .expect("a frame with the grant held");
    let w = left(66, last, &[(&shard(0), &f[0]), (KEEPER, granted)]);
    let (report, steps) = repair_held(&w, &c);
    assert!(report.clean(), "{:?} after {steps:?}", report.lines);
    assert!(steps.iter().any(|s| s.starts_with("abandon ")), "{steps:?}");
    let (state, has_version, before) = last_grant(&w);
    assert_eq!((state.as_str(), has_version), ("ended", false));
    assert!(w.map().version > before, "the map took it");
    let named = w.map().lookup(HALF).unwrap().target.clone();
    assert_eq!(named, shard(1), "and the other shard has the range");
    lifted(&w, &c, "abandoned after the commit");

    // Cancelled: the same row, and the map as it was.
    let mut r = Run::new(67, small());
    let s = split_half(&mut r);
    assert!(!r.go(3, 0));
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("cancelled");
    let (state, has_version, before) = last_grant(&r.w);
    assert_eq!((state.as_str(), has_version), ("ended", false));
    assert_eq!(r.w.map().version, before, "the map did not");
}

/// Section 9's guard: a target put back behind the copy (after the source
/// removed `delta` keys for pages it had answered) is emptied and the copy
/// starts again; no acknowledged write is lost.
#[test]
fn a_target_put_back_behind_the_copy_is_copied_again() {
    for seed in 70..76 {
        let mut r = Run::new(seed, small());
        let s = split_half(&mut r);
        let mut early = None;
        let mut put_back = false;
        for _ in 0..5_000 {
            let row = r.w.change_row(&s);
            if early.is_none() && row.as_ref().is_some_and(|c| c.pages >= 1) {
                early = Some(r.w.bucket_of(&shard(1)));
            }
            if !put_back
                && let (Some(copy), Some(c)) = (&early, &row)
                && ((c.cursor == WALKED && c.pages >= 4) || c.step == Step::Committed)
            {
                r.w.left_as(&shard(1), copy);
                put_back = true;
            }
            if r.go(1, 2) && r.w.quiescent() {
                break;
            }
        }
        assert!(put_back, "seed {seed}: the copy never reached its delta");
        r.finish(&format!("a target put back (seed {seed})"));
    }
}

/// Section 9's guard, the case it exists for: a key deleted while the copy
/// ran, its absence sent in a delta page and its `delta` entry removed, then
/// the target put back to before that page (holding the key). Without the
/// guard the key would come back; with it the target is emptied and copied
/// again.
#[test]
fn a_key_deleted_during_the_copy_stays_deleted_when_the_target_is_put_back() {
    let mut r = Run::new(90, small());
    let upper: Vec<Vec<u8>> =
        r.c.keys
            .iter()
            .filter(|k| directory::point(k) >= HALF)
            .cloned()
            .collect();
    assert!(upper.len() >= 6, "{}", upper.len());
    for k in &upper {
        let put = KeyOp::Put {
            value: b"here".to_vec(),
            options: PutOptions::default(),
        };
        assert_eq!(r.w.client(&shard(0), k, put).unwrap().0, 200);
    }
    let s = split_half(&mut r);
    let fire = |r: &mut Run| {
        r.w.now.set(r.w.now.get() + 10);
        r.w.fire(&s);
    };
    for _ in 0..200 {
        if r.w.change_row(&s).is_some_and(|c| c.cursor == WALKED) {
            break;
        }
        fire(&mut r);
    }
    // The target holds every key; then they are deleted at the source,
    // more than a page of them, so that a page of `delta` goes alone.
    let copy = r.w.bucket_of(&shard(1));
    for k in &upper {
        let delete = KeyOp::Delete {
            expect: Expect::Any,
            durable: true,
        };
        assert_eq!(r.w.client(&shard(0), k, delete).unwrap().0, 200);
    }
    let delta = |r: &Run| {
        let n =
            r.w.ctx(&s, true)
                .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
                .unwrap();
        node::int(n[0].first()).unwrap()
    };
    let before = delta(&r);
    fire(&mut r);
    assert!(delta(&r) < before, "a page of delta went");
    assert_eq!(r.w.change_row(&s).unwrap().step, Step::Copying);
    r.w.put_back(&shard(1), &copy);
    for _ in 0..5_000 {
        if r.w.quiescent() {
            break;
        }
        let Some((t, name)) = r.w.next_alarm() else {
            break;
        };
        r.w.now.set(r.w.now.get().max(t) + 3);
        r.w.fire(&name);
    }
    assert!(r.w.quiescent());
    for k in &upper {
        let target =
            r.w.map()
                .lookup(directory::point(k))
                .unwrap()
                .target
                .clone();
        let got = mapped::key_request(&mut r.w.ctx(&target, true), k, KeyOp::Get).unwrap();
        assert_eq!(got.0, 404, "{k:?}, deleted, came back on {target}");
    }
}

/// Restores of each actor (the source, the target, the keeper and the
/// directory) to each earlier step of a split, of a merge and of a split
/// with one reopening, the others left at the end: held, repaired, at most
/// one server at every event, no write lost (see [`repair_held`]), and
/// none lost once the hold is lifted either; once clean and lifted, the
/// map and the shards agree. What no rule can choose is left in the
/// report. A range
/// `check` reads as `lost` or `stale` at the restore (#786) is the
/// operator's: repair refuses it whole, before any step, and names it.
/// One history of each by default; `WASMKEEP_SHARD_SEEDS` runs more, as
/// the TypeScript sweep does (N seeds: N / 60 + 1 histories of each); in
/// release, since a debug run of 420 outlasts nextest's timeout.
#[test]
fn restores_of_each_actor_to_each_earlier_step() {
    let histories = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|n| *n > 0)
        .map_or(1, |n| n / 60 + 1);
    let mut outcomes: BTreeMap<String, u64> = BTreeMap::new();
    let mut some = Cases::new();
    // Three kinds of history: a split, a merge, and a split with one
    // reopening (#835).
    for (h, kind) in (0..histories).flat_map(|h| [(h, "split"), (h, "merge"), (h, "reopen")]) {
        let merge = kind == "merge";
        let seed = if merge { 80 } else { 81 } + 2 * h;
        let (f, c) = if kind == "reopen" {
            frames_reopened(seed)
        } else {
            frames(seed, merge)
        };
        let end = f.len() - 1;
        let actors = [
            shard(0),
            shard(1),
            KEEPER.to_owned(),
            "directory".to_owned(),
        ];
        // Each actor alone put back to each earlier step, the others at the
        // end or in the middle of the change (`last`); then the source and
        // the target together at every pair of steps.
        let mut cases: Vec<(usize, Vec<(String, usize)>)> = Vec::new();
        for last in 1..=end {
            for who in &actors {
                cases.extend((0..last).map(|t| (last, vec![(who.clone(), t)])));
            }
        }
        for a in 0..f.len() {
            for b in 0..f.len() {
                cases.push((end, vec![(shard(0), a), (shard(1), b)]));
            }
        }
        for (last, case) in cases.into_iter().filter(|_| some.take()) {
            {
                let context = format!("seed={seed} {kind} last={last} {case:?}");
                let back: Vec<(&str, &Frame)> =
                    case.iter().map(|(n, t)| (n.as_str(), &f[*t])).collect();
                let w = left(seed, &f[last], &back);
                w.set_hold(Some("m"));
                let gone: Vec<String> = w
                    .report(Some(SHARDS - 1))
                    .lines
                    .iter()
                    .filter(|l| matches!(l, Line::Lost { .. } | Line::Stale { .. }))
                    .map(ToString::to_string)
                    .collect();
                let at_restore = w.rows();
                let (report, steps) = match try_repair_held(&w, &c) {
                    Ok(r) => r,
                    Err((Error::Refused(m), steps))
                        if gone
                            .first()
                            .is_some_and(|g| m.starts_with(&format!("{g}: "))) =>
                    {
                        assert!(steps.is_empty(), "{context}: {steps:?} before the refusal");
                        assert!(
                            w.rows() == at_restore,
                            "{context}: rows changed before the refusal"
                        );
                        let kind = gone[0].split(' ').next().unwrap().to_owned();
                        *outcomes.entry(kind).or_default() += 1;
                        continue;
                    }
                    // The map is the operator's word once the directory was put
                    // back, and they have accepted the list of what it leaves
                    // behind: the target's copy is aside, with every row.
                    Err((Error::Refused(m), _))
                        if m.starts_with("lost ") && back.iter().any(|b| b.0 == "directory") =>
                    {
                        assert!(at_restore.is_subset(&w.rows()), "{context}: rows are gone");
                        *outcomes.entry("lost, all aside".into()).or_default() += 1;
                        continue;
                    }
                    Err((e, steps)) => panic!("{context}: repair: {e:?} after {steps:?}"),
                };
                assert!(gone.is_empty(), "{context}: repaired past {gone:?}");
                if report.clean() {
                    lifted(&w, &c, &context);
                    *outcomes.entry("clean".into()).or_default() += 1;
                } else {
                    for l in report.lines.iter().filter(|l| l.blocks()) {
                        let kind = l.to_string();
                        let kind = kind.split(' ').next().unwrap().to_owned();
                        // `blocked`: the rows set aside wait for the operator.
                        assert!(
                            matches!(kind.as_str(), "none" | "blocked"),
                            "{context}: {l} left after {steps:?}; {:?}; keeper {:?}",
                            report
                                .shards
                                .iter()
                                .map(|v| v.as_ref().map(|v| (&v.ranges, &v.change)))
                                .collect::<Vec<_>>(),
                            report.keeper.as_ref().map(|k| &k.current)
                        );
                        *outcomes.entry(kind).or_default() += 1;
                    }
                }
            }
        }
    }
    assert!(
        outcomes.get("clean").copied().unwrap_or(0) > 0,
        "{outcomes:?}"
    );
    eprintln!("restores ({histories} of each history): {outcomes:?}");
}

/// A split, then the merge back, whose source is at its last step: it has
/// deleted its rows, holds no range any more, and waits for `done`. Its target
/// is put back to before the split, alone or with the keeper, and serves the
/// rows of that point. The merged map has no boundary where the range began, and
/// `check` says `stale` all the same: it was clean, and with the keeper put back
/// `repair` never ended. What `stale` says to do ends: the target put back to
/// after it opened the range.
#[test]
fn a_target_put_back_beside_a_source_at_its_last_step_is_told() {
    let seed = 81;
    let mut r = Run::new(seed, small());
    let before = r.w.frame();
    split_half(&mut r);
    assert!(r.go(5_000, 1));
    r.w.faults(true);
    r.w.f.borrow_mut().p = Probs::default();
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| match op {
        "done" => Fate::LostBefore,
        _ => Fate::Deliver,
    }));
    let keep = directory::Keep::Left;
    r.start(HALF, Kind::Merge { keep }).unwrap();
    let (target, source) = (shard(0), shard(1));
    let step = |w: &World, n: &str| w.change_row(n).map(|c| c.step);
    let mut opened = None;
    for _ in 0..5_000 {
        r.go(1, 1);
        if opened.is_none() && step(&r.w, &target) == Some(change::Step::Open) {
            opened = Some(r.w.frame());
        }
        if step(&r.w, &source) == Some(change::Step::Finishing) {
            break;
        }
    }
    let (opened, last) = (opened.unwrap(), r.w.frame());
    let live = restored(seed, &last, &[]);
    assert_eq!(step(&live, &source), Some(change::Step::Finishing));
    assert_eq!(live.map().entries.len(), 1);
    let names = Names::new("kv", "m");
    let repair = |w: &World| {
        w.set_hold(Some("m"));
        let mut io = Io {
            w,
            waits: 0,
            moved_pages: 0,
            steps: Vec::new(),
            begun: 0,
            baseline: ranges_of(w),
        };
        repair::run(&names, &mut io, &[]).map(|r| (r.clean(), io.steps))
    };
    for keeper in [None, Some((KEEPER, &before))] {
        let mut back = vec![(target.as_str(), &before)];
        back.extend(keeper);
        let w = left(seed, &last, &back);
        let report = w.report(Some(SHARDS - 1));
        assert!(!report.clean(), "{:?}", report.lines);
        let stale = format!("stale 1 2 {HALF:x}-max");
        assert!(report.lines.iter().any(|l| l.to_string() == stale));
        let rows = w.rows();
        match repair(&w) {
            Err(Error::Refused(m)) => assert!(m.starts_with(&stale), "{m}"),
            r => panic!("{r:?}"),
        }
        assert_eq!(w.rows(), rows, "nothing was touched");

        // As it says: the target to after it opened the range.
        let mut back = vec![(target.as_str(), &opened)];
        back.extend(keeper);
        let w = left(seed, &last, &back);
        let (clean, steps) = repair(&w).unwrap();
        assert!(clean, "{steps:?}");
        lifted(&w, &r.c, "after the remedy");
        assert!(w.report(Some(SHARDS - 1)).clean());
    }
}

/// A keeper that was deleted (an idle limit did so before 0.18.3) and set up
/// again would count from the start, and give numbers of changes and of shards
/// that the map has had. It finds that the map has lived, lets nothing begin, and
/// a repair counts it past every number there was (ADR 0058, section 4). No write
/// is lost, no range has two servers, and every change after that is made.
#[test]
fn a_keeper_made_again_under_a_living_map_loses_no_write() {
    let seeds: u64 = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(sized(60) as u64);
    let (mut without, mut made, mut again) = (0, 0, 0);
    for seed in 0..seeds {
        let mut r = Run::new(20_000 + seed, small());
        let new = r.w.frame().buckets[&shard(SHARDS - 1)].clone();
        let mut rng = Rng::new(seed);
        // `splits`: how many more may be asked for, since the model has so many
        // shards.
        let mut change = |r: &mut Run, splits: &mut u64, context: &str| {
            let map = r.w.map();
            let merge = map.entries.len() > 1 && (*splits == 0 || rng.chance(0.5));
            let (lo, kind) = if merge {
                let i = 1 + rng.below(map.entries.len() as u64 - 1) as usize;
                if rng.chance(0.5) {
                    let keep = directory::Keep::Left;
                    (map.entries[i].lo, Kind::Merge { keep })
                } else {
                    let keep = directory::Keep::Right;
                    (map.entries[i - 1].lo, Kind::Merge { keep })
                }
            } else {
                *splits -= 1;
                let (lo, at) = widest_cut(&map).unwrap();
                (lo, Kind::Split { at })
            };
            let _ = r.start(lo, kind);
            r.finish(context);
            let after = r.w.map();
            (after.version > map.version, after)
        };
        let mut had = BTreeSet::new();
        let mut splits = 2;
        for n in 0..1 + seed % 4 {
            if splits == 0 && r.w.map().entries.len() == 1 {
                break;
            }
            let (done, map) = change(&mut r, &mut splits, &format!("seed {seed}, before, {n}"));
            assert!(done, "seed {seed}: a change before");
            had.extend(map.entries.iter().map(|e| e.target.clone()));
        }
        r.w.put_back(KEEPER, &new);
        r.w.set_up().unwrap();
        // The map has lived: this keeper lets nothing begin before a repair has
        // told it how far the one before had counted.
        let mut ask = Writer::default();
        ask.u64(0).u64(0);
        let named = r.w.deliver(&shard(0), KEEPER, "named", &ask.finish());
        assert_eq!(named.unwrap().0, 503, "seed {seed}");
        let report = repair_once(&r.w).unwrap();
        assert!(report.clean(), "seed {seed}: {:?}", report.lines);
        r.w.set_hold(None);
        let mut splits = 3;
        while splits > 0 || r.w.map().entries.len() > 1 {
            let named: BTreeSet<_> = r.w.map().entries.into_iter().map(|e| e.target).collect();
            let (done, map) = change(&mut r, &mut splits, &format!("seed {seed}, after"));
            if done {
                made += 1;
                let now = map.entries.iter().map(|e| &e.target);
                again += now
                    .filter(|t| had.contains(*t) && !named.contains(*t))
                    .count();
            } else {
                without += 1;
            }
        }
    }
    // The schedules reach what they are for.
    assert_eq!(without, 0, "a number that the map has had was given again");
    assert!(made >= seeds, "{made} made");
    assert_eq!(again, 0, "a shard of before was given a range as a new one");
}

/// The incarnation that a copy of a member's database last ran as.
pub(super) fn life_in(copy: &Snapshot) -> Option<String> {
    let mut tables = copy.iter().filter_map(|(_, data)| data.as_ref());
    let (_, rows) = tables.find(|(name, _)| name == "wasmkeep_shard_life")?;
    match rows.first()?.get(1)? {
        Sv::Text(own) => Some(own.clone()),
        _ => None,
    }
}

fn slow_frames(seed: u64, merge: bool, second: u8) -> Vec<Frame> {
    let mut r = if merge {
        two(seed)
    } else {
        Run::new(seed, small())
    };
    r.w.faults(true);
    r.w.f.borrow_mut().p = Probs::default();
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = BTreeMap::<String, u32>::new();
        move |_, _, op, _| {
            let n = n.entry(op.to_owned()).or_default();
            *n += 1;
            if *n % 2 == 1 {
                Fate::LostBefore
            } else {
                Fate::Deliver
            }
        }
    }));
    let mut out = vec![r.w.frame()];
    if merge {
        while r
            .start(
                HALF,
                Kind::Merge {
                    keep: directory::Keep::Left,
                },
            )
            .is_err()
        {}
    } else {
        split_half(&mut r);
    }
    for _ in 0..5_000 {
        out.push(r.w.frame());
        if r.go(1, 1) && r.w.quiescent() {
            break;
        }
    }
    if second > 0 {
        let keep = directory::Keep::Left;
        let (lo, kind) = match second {
            1 => (HALF, Kind::Merge { keep }),
            3 => (
                0,
                Kind::Merge {
                    keep: directory::Keep::Right,
                },
            ),
            _ => (
                HALF,
                Kind::Split {
                    at: HALF + HALF / 2,
                },
            ),
        };
        while r.start(lo, kind).is_err() {}
        for _ in 0..5_000 {
            out.push(r.w.frame());
            if r.go(1, 1) && r.w.quiescent() {
                break;
            }
        }
    }
    out.push(r.w.frame());
    out
}

/// Every shard's rows: key, and version.
fn versions(w: &World, n: u64) -> BTreeMap<Vec<u8>, u64> {
    let q = "SELECT key, version FROM wasmkeep_shard_kv";
    let rows = w.ctx(&shard(n), true).query(q, &[]).unwrap_or_default();
    rows.iter()
        .map(|r| (node::blob(r.first()).unwrap(), node::int(r.get(1)).unwrap()))
        .collect()
}
/// The served rows that another shard holds newer, or that only another holds.
fn old_rows(w: &World) -> usize {
    let map = w.map();
    let all: Vec<_> = (0..4).map(|n| versions(w, n)).collect();
    let mut old = BTreeSet::new();
    for (n, rows) in all.iter().enumerate() {
        for (k, v) in rows {
            let t = map.lookup(directory::point(k)).unwrap().target.clone();
            let s = (0..4).find(|n| shard(*n) == t).unwrap();
            let gone = w.deletes.borrow().get(k).is_some_and(|d| d >= v);
            if s as usize != n && !gone && all[s as usize].get(k).is_none_or(|m| m < v) {
                old.insert(k.clone());
            }
        }
    }
    old.len()
}
///
/// At this size it catches: a shard put back stays in its change.
#[test]
fn several_actors_put_back_are_repaired() {
    let (parts, part) = part_of(397);
    let live = set("LIVE");
    let which: usize = num("KIND", 2);
    let (seed, merge, second, name) = [
        (81, false, 0, "split"),
        (80, true, 0, "merge"),
        (81, false, 1, "split, merged back"),
        (81, false, 2, "two splits"),
        (81, false, 3, "split, merged to the right"),
    ][which];
    let f = slow_frames(seed, merge, second);
    let last = f.len() - 1;
    let kind = |i: usize, n: &str| {
        let w = restored(seed, &f[i], &[]);
        if n == KEEPER {
            let k = w.report(Some(SHARDS - 1)).keeper;
            return format!(
                "{:?}",
                k.map(|k| (k.current.map(|g| (g.op, g.state)), k.last_ended))
            );
        }
        let r: Vec<_> = node::ranges_in(&mut w.ctx(n, true))
            .unwrap()
            .0
            .into_iter()
            .map(|r| (r.lo, r.hi, r.state))
            .collect();
        format!(
            "{:?} {r:?}",
            w.change_row(n)
                .map(|c| (c.side, c.op, c.step, c.round, c.sealed))
        )
    };
    let pick = |n: &str| {
        let mut s = BTreeSet::new();
        (0..=last)
            .filter(|i| s.insert(kind(*i, n)))
            .collect::<Vec<_>>()
    };
    let names = [
        shard(0),
        shard(1),
        shard(2),
        KEEPER.to_owned(),
        "directory".to_owned(),
    ];
    let mut dirs = BTreeSet::new();
    let kinds: Vec<Vec<usize>> = vec![
        pick(&names[0]),
        pick(&names[1]),
        pick(&names[2]),
        pick(KEEPER),
        (0..=last)
            .filter(|i| dirs.insert(format!("{:?}", f[*i].dir)))
            .collect(),
    ];
    // What runs on (`base`), and what is put back.
    let mut cases: Vec<(usize, Vec<(usize, usize)>)> = Vec::new();
    if live {
        // One or two put back, beside a change at any of its steps.
        let mut seen = BTreeSet::new();
        for base in 0..=last {
            if !seen.insert((0..4).map(|a| kind(base, &names[a])).collect::<Vec<_>>()) {
                continue;
            }
            for (a, of_a) in kinds.iter().enumerate() {
                for x in of_a.iter().filter(|x| **x < base) {
                    cases.push((base, vec![(a, *x)]));
                    for (b, of_b) in kinds.iter().enumerate().skip(a + 1) {
                        for y in of_b.iter().filter(|y| **y < base) {
                            cases.push((base, vec![(a, *x), (b, *y)]));
                        }
                    }
                }
            }
        }
    } else {
        let mut all: Vec<Vec<(usize, usize)>> = vec![vec![]];
        for (a, of_a) in kinds.iter().enumerate() {
            if a == 2 && second != 2 {
                continue;
            }
            all = all
                .iter()
                .flat_map(|c| {
                    of_a.iter().map(move |x| {
                        let mut c = c.clone();
                        c.push((a, *x));
                        c
                    })
                })
                .collect();
        }
        cases.extend(all.into_iter().map(|c| (last, c)));
    }
    let total = cases.len();
    let mut out = BTreeMap::<String, (u64, String)>::new();
    let mut n = 0;
    for (base, case) in cases.into_iter().skip(part).step_by(parts) {
        n += 1;
        let back: Vec<_> = case
            .iter()
            .map(|(a, x)| (names[*a].as_str(), &f[*x]))
            .collect();
        // `STOP`: that actor dies at its n-th call or statement, once.
        let off = case.len() as u64 % 3;
        let stops: Vec<Option<(String, u64)>> = if set("STOP") {
            let who = [shard(0), shard(1), shard(2), KEEPER.to_owned()];
            who.iter()
                .flat_map(|a| (1..=60).step_by(3).map(move |n| Some((a.clone(), n + off))))
                .collect()
        } else {
            vec![None]
        };
        for stop in stops {
            let w = restored(seed, &f[base], &back);
            if let Some(stop) = &stop {
                let mut f = w.f.borrow_mut();
                f.on = true;
                f.p = Probs::default();
                f.ops.clear();
                f.kill_at = Some(stop.clone());
            }
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // Without a hold and a repair first, what does check say?
                w.set_hold(Some("m"));
                let at_once = w.report(Some(SHARDS - 1));
                let first = if at_once.clean()
                    && at_once.lines.iter().all(|l| matches!(l, Line::NotHeld(_)))
                    && old_rows(&w) > 0
                {
                    "CLEAN AT ONCE, OLD ROWS; "
                } else {
                    ""
                };
                let mut again = 0;
                let r = loop {
                    let mut io = Io {
                        w: &w,
                        waits: 15_000,
                        moved_pages: 0,
                        steps: vec![],
                        begun: 0,
                        baseline: ranges_of(&w),
                    };
                    match accepting(&mut io) {
                        Err(Error::NotBuilt(_)) if again < 3 => again += 1,
                        Err(Error::NotBuilt(_)) => {
                            let l: BTreeSet<_> = w
                                .report(Some(SHARDS - 1))
                                .lines
                                .iter()
                                .filter(|l| !matches!(l, Line::NotHeld(_)))
                                .map(|l| {
                                    let t = l.to_string();
                                    let mut p = t.split(" ");
                                    let a = p.next().unwrap().to_owned();
                                    let z = t.rsplit(" ").next().unwrap();
                                    if a == "change" {
                                        format!("change {z}")
                                    } else {
                                        a
                                    }
                                })
                                .collect();
                            w.set_hold(None);
                            for _ in 0..900 {
                                if w.quiescent() {
                                    break;
                                }
                                let Some((t, n)) = w.next_alarm() else { break };
                                w.now.set(w.now.get().max(t) + 7);
                                w.fire(&n);
                            }
                            let r = w.report(Some(SHARDS - 1));
                            let aside = r.lines.iter().any(|l| matches!(l, Line::Aside { .. }));
                            return format!(
                                "{first}NEVER ENDS {l:?}; lifted: quiet {}, clean {}, old rows {}, aside {aside}",
                                w.quiescent(),
                                r.clean(),
                                old_rows(&w)
                            );
                        }
                        // The one that died answers again.
                        Err(Error::Call(_)) if stop.is_some() && again < 3 => again += 1,
                        Err(Error::Refused(m))
                            if stop.is_some() && again < 3 && m.contains("not complete") =>
                        {
                            again += 1
                        }
                        Err(e) => {
                            return format!(
                                "{first}refused {}",
                                e.to_string().split(['"', ' ']).nth(1).unwrap_or("")
                            );
                        }
                        Ok(r) => break r,
                    }
                };
                if !r.clean() {
                    return format!("{first}the operator's");
                }
                let aside = r.lines.iter().any(|l| matches!(l, Line::Aside { .. }));
                w.set_hold(None);
                for _ in 0..600 {
                    if w.quiescent() {
                        break;
                    }
                    let Some((t, n)) = w.next_alarm() else { break };
                    w.now.set(w.now.get().max(t) + 7);
                    w.fire(&n);
                }
                let deaths = w.f.borrow().kills;
                let mut after = w.report(Some(SHARDS - 1));
                // That check killed one: it comes back from its bucket, the map
                // goes on, and a check says what became of it.
                if w.f.borrow().kills > deaths {
                    for _ in 0..600 {
                        let Some((t, n)) = w.next_alarm() else { break };
                        w.now.set(w.now.get().max(t) + 7);
                        w.fire(&n);
                    }
                    after = w.report(Some(SHARDS - 1));
                }
                let asides = aside || after.lines.iter().any(|l| matches!(l, Line::Aside { .. }));
                let old = old_rows(&w);
                format!(
                    "{first}clean, after the lift clean {}, {}{}",
                    after.clean(),
                    if old == 0 {
                        "no old rows"
                    } else if asides {
                        "newer rows aside, told"
                    } else {
                        "OLD ROWS, NOT TOLD"
                    },
                    if w.quiescent() {
                        ""
                    } else {
                        ", STILL CHANGING"
                    }
                )
            }));
            let k = r.unwrap_or_else(|e| {
                format!(
                    "panic {}",
                    e.downcast_ref::<String>().map_or("?".into(), |t| t
                        .chars()
                        .filter(|c| !c.is_ascii_hexdigit() || c.is_alphabetic())
                        .take(40)
                        .collect::<String>())
                )
            });
            if stop.is_some() && w.f.borrow().kills == 0 {
                continue;
            }
            out.entry(k)
                .or_insert((0, format!("base {base} of {last}: {case:?} {stop:?}")))
                .0 += 1;
        }
    }
    eprintln!("CLASS {name} live {live} part {part}/{parts}: {n} of {total}");
    let bad = |k: &String| {
        ["NEVER", "NOT TOLD", "panic", "STILL"]
            .iter()
            .any(|b| k.contains(b))
    };
    let any = out.keys().any(bad);
    for (k, (n, first)) in out {
        eprintln!("CLASS+ {n} x {k} (first {first})");
    }
    assert!(!any);
}

also_gated!(
    both_serving_leaves_one_serving_and_one_aside,
    an_aside_range_is_dropped_only_up_to_the_count_the_operator_saw,
    a_sealed_incoming_range_the_map_names_is_opened,
    a_source_behind_a_target_of_a_later_round_is_cancelled_not_committed,
    a_repair_leaves_no_range_held_after_a_reopening,
    a_directory_that_does_not_answer_the_keeper_leaves_no_check_clean,
    clear_aside_never_reopens_a_never_opened_copy_while_another_shard_holds_the_range,
    a_cancelled_changes_target_copy_is_set_aside_not_dropped,
    an_unsealed_incoming_range_is_kept_aside,
    a_range_the_map_gives_another_moves_there,
    a_grant_with_no_source_is_ended,
    an_abandoned_grant_the_map_took_is_told_from_a_cancelled_one_by_the_maps_version,
    a_target_put_back_behind_the_copy_is_copied_again,
    a_key_deleted_during_the_copy_stays_deleted_when_the_target_is_put_back,
    restores_of_each_actor_to_each_earlier_step,
    a_target_put_back_beside_a_source_at_its_last_step_is_told,
    a_keeper_made_again_under_a_living_map_loses_no_write,
    several_actors_put_back_are_repaired,
);
