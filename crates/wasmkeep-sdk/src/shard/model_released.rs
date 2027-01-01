//! A released SDK beside this one (scripts/released-sdk.sh TAG): a deploy reaches one actor
//! after another. Each actor of the model runs the code of one or the other.
use super::*;
use crate::kv::{Expect, PutOptions};
use old::shard::node as old_node;
use wasmkeep_sdk_released as old;

// Which actors run the released code.
thread_local! {
    pub(super) static RELEASED: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
}
pub(super) fn released(name: &str) -> bool {
    RELEASED.with_borrow(|r| r.contains(name))
}
/// One actor takes this code, or goes back: before its next event the host runs
/// `on-init` of the version that it takes.
fn takes(w: &World, name: &str, new: bool) {
    RELEASED.with_borrow_mut(|r| {
        if new {
            r.remove(name)
        } else {
            r.insert(name.to_owned())
        }
    });
    let mut ctx = w.ctx(name, true);
    if new {
        mapped::init_with(&mut ctx).unwrap();
    } else {
        init(&mut ctx);
    }
}
/// All of them.
fn all_take(w: &World, new: bool) {
    for name in (0..SHARDS).map(shard).chain([KEEPER.to_owned()]) {
        takes(w, &name, new);
    }
}
/// Whether the released code is from before 0.19: its keeper asks for no note and gives
/// no word, its directory has neither, and its shards do not know a restore.
const BEFORE: bool = !cfg!(wasmkeep_released_019);
/// The directory runs the released code.
fn old_dir(yes: bool) {
    OLD_DIR.with(|o| o.set(yes && BEFORE));
}
/// Every shard and the keeper, or none.
pub(super) fn all_released(yes: bool) {
    let all = (0..SHARDS).map(shard).chain([KEEPER.to_owned()]);
    RELEASED.with_borrow_mut(|r| *r = if yes { all.collect() } else { BTreeSet::new() });
}
fn to_old(v: &Value) -> old::Value {
    match v {
        Value::Null => old::Value::Null,
        Value::Integer(n) => old::Value::Integer(*n),
        Value::Real(f) => old::Value::Real(*f),
        Value::Text(t) => old::Value::Text(t.clone()),
        Value::Blob(b) => old::Value::Blob(b.clone()),
    }
}
fn to_new(v: &old::Value) -> Value {
    match v {
        old::Value::Null => Value::Null,
        old::Value::Integer(n) => Value::Integer(*n),
        old::Value::Real(f) => Value::Real(*f),
        old::Value::Text(t) => Value::Text(t.clone()),
        old::Value::Blob(b) => Value::Blob(b.clone()),
    }
}
struct OldCtx<'a, 'w>(&'a mut Ctx<'w>);
impl old_node::Db for OldCtx<'_, '_> {
    fn exec(&mut self, sql: &str, p: &[old::Value]) -> Result<u64, String> {
        self.0.exec(sql, &p.iter().map(to_new).collect::<Vec<_>>())
    }
    fn exec_durable(&mut self, sql: &str, p: &[old::Value]) -> Result<u64, String> {
        self.0
            .exec_durable(sql, &p.iter().map(to_new).collect::<Vec<_>>())
    }
    fn query(&mut self, sql: &str, p: &[old::Value]) -> Result<Vec<Vec<old::Value>>, String> {
        let rows = self
            .0
            .query(sql, &p.iter().map(to_new).collect::<Vec<_>>())?;
        Ok(rows
            .iter()
            .map(|r| r.iter().map(to_old).collect())
            .collect())
    }
    fn flush(&mut self) -> Result<(), String> {
        self.0.flush()
    }
}
impl old_node::Env for OldCtx<'_, '_> {
    fn now_ms(&mut self) -> u64 {
        self.0.now_ms()
    }
    fn random(&mut self) -> [u8; 16] {
        self.0.random()
    }
    fn alarm(&mut self) -> Option<u64> {
        self.0.alarm()
    }
    fn set_alarm(&mut self, at: Option<u64>) {
        self.0.set_alarm(at);
    }
    fn me(&self) -> old_node::Me {
        let me = self.0.me();
        old_node::Me {
            tenant: me.tenant,
            class: me.class,
            name: me.name,
        }
    }
    fn call(&mut self, to: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), String> {
        self.0.call(to, op, body)
    }
    fn var(&mut self, name: &str) -> Option<String> {
        self.0.var(name)
    }
    #[cfg(wasmkeep_released_019)]
    fn incarnation(&mut self) -> Option<String> {
        self.0.incarnation()
    }
}
/// What the host says of a caller, as the released code has it.
#[cfg(wasmkeep_released_019)]
fn from_host(from: &Incarnations) -> old::shard::Incarnations {
    let own = from.caller.as_ref().map(ToString::to_string);
    old::shard::Incarnations::of_caller(own.as_deref())
}
#[cfg(wasmkeep_released_019)]
fn old_open(o: &node::Open) -> old_node::Open {
    old_node::Open {
        op: o.op,
        lo: o.lo,
        hi: o.hi,
        source: o.source.clone(),
        target: o.target.clone(),
    }
}
struct OldDir<'a, 'w>(&'a mut MDir<'w>);
fn old_map(m: &Map) -> old::directory::Map {
    let entries = m.entries.iter().map(|e| old::directory::Entry {
        lo: e.lo,
        hi: e.hi,
        target: e.target.clone(),
        version: e.version,
        meta: e.meta.clone(),
    });
    old::directory::Map {
        version: m.version,
        entries: entries.collect(),
    }
}
fn old_error(e: directory::Error) -> old::directory::Error {
    match e {
        // From 0.20 both say what the directory answered.
        #[cfg(wasmkeep_released_020)]
        directory::Error::NotFound(m) => old::directory::Error::NotFound(m),
        #[cfg(wasmkeep_released_020)]
        directory::Error::Forbidden(m) => old::directory::Error::Forbidden(m),
        #[cfg(not(wasmkeep_released_020))]
        directory::Error::NotFound(_) => old::directory::Error::NotFound,
        #[cfg(not(wasmkeep_released_020))]
        directory::Error::Forbidden(_) => old::directory::Error::Forbidden,
        directory::Error::Conflict(v) => old::directory::Error::Conflict(v),
        e => old::directory::Error::Call(e.to_string()),
    }
}
impl old_node::Dir for OldDir<'_, '_> {
    fn create(&mut self, d: &str, t: &str) -> Result<old::directory::Map, old::directory::Error> {
        self.0.create(d, t).map(|m| old_map(&m)).map_err(old_error)
    }
    fn entries(&mut self, d: &str) -> Result<old::directory::Map, old::directory::Error> {
        self.0.entries(d).map(|m| old_map(&m)).map_err(old_error)
    }
    fn change(
        &mut self,
        d: &str,
        c: &old::directory::Change,
    ) -> Result<old::directory::Map, old::directory::Error> {
        let c = match c.clone() {
            old::directory::Change::Split {
                lo,
                at,
                target,
                meta,
                expect,
                op,
            } => directory::Change::Split {
                lo,
                at,
                target,
                meta,
                expect,
                op,
            },
            old::directory::Change::Merge {
                lo,
                keep,
                expect,
                op,
            } => directory::Change::Merge {
                lo,
                keep: match keep {
                    old::directory::Keep::Left => directory::Keep::Left,
                    old::directory::Keep::Right => directory::Keep::Right,
                },
                expect,
                op,
            },
        };
        self.0.change(d, &c).map(|m| old_map(&m)).map_err(old_error)
    }
    #[cfg(wasmkeep_released_019)]
    #[allow(clippy::type_complexity, reason = "the released trait's")]
    fn named(
        &mut self,
        d: &str,
    ) -> Result<(old::directory::Map, old_node::Note, Option<String>), old::directory::Error> {
        let note = |n: node::Note| match n {
            node::Note::Ended => old_node::Note::Ended,
            node::Note::Open(o) => old_node::Note::Open(old_open(&o)),
            node::Note::Unknown { op, name } => old_node::Note::Unknown { op, name },
            node::Note::Older => old_node::Note::Older,
        };
        let said = self.0.named(d).map_err(old_error)?;
        Ok((old_map(&said.0), note(said.1), said.2))
    }
    #[cfg(wasmkeep_released_019)]
    fn note(
        &mut self,
        d: &str,
        op: &str,
        open: Option<&old_node::Open>,
    ) -> Result<(), old::directory::Error> {
        let open = open.map(|o| node::Open {
            op: o.op,
            lo: o.lo,
            hi: o.hi,
            source: o.source.clone(),
            target: o.target.clone(),
        });
        self.0.note(d, op, open.as_ref()).map_err(old_error)
    }
    #[cfg(wasmkeep_released_019)]
    fn settle(&mut self, d: &str, op: u64) -> Result<(), old::directory::Error> {
        self.0.settle(d, op).map_err(old_error)
    }
    #[cfg(wasmkeep_released_019)]
    fn fence(
        &mut self,
        d: &str,
        op: u64,
        expect: u64,
    ) -> Result<(bool, u64), old::directory::Error> {
        self.0.fence(d, op, expect).map_err(old_error)
    }
}
fn config(c: &Config) -> old_node::Config {
    old_node::Config {
        close_budget_ms: c.close_budget_ms,
        stall_after_ms: c.stall_after_ms,
        give_up_after_ms: c.give_up_after_ms,
        page_rows: c.page_rows,
        page_bytes: c.page_bytes,
        clean_rows: c.clean_rows,
    }
}
pub(super) fn init(ctx: &mut Ctx<'_>) {
    old::kv::mapped::init_with(&mut OldCtx(ctx)).unwrap();
}
pub(super) fn serve(
    ctx: &mut Ctx<'_>,
    c: &Config,
    (caller, from): (&str, &Incarnations),
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    let (store, c) = (old::kv::KvStore, config(c));
    #[cfg(wasmkeep_released_019)]
    return old_node::serve_from(
        &mut OldCtx(ctx),
        &store,
        &c,
        caller,
        &from_host(from),
        op,
        body,
    );
    #[cfg(not(wasmkeep_released_019))]
    {
        let _ = from;
        old_node::serve_with(&mut OldCtx(ctx), &store, &c, caller, op, body)
    }
}
pub(super) fn serve_keeper(
    ctx: &mut Ctx<'_>,
    dir: &mut MDir<'_>,
    (caller, from): (&str, &Incarnations),
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    let (mut ctx, mut dir) = (OldCtx(ctx), OldDir(dir));
    #[cfg(wasmkeep_released_019)]
    return old_node::serve_keeper_from(&mut ctx, &mut dir, caller, &from_host(from), op, body);
    #[cfg(not(wasmkeep_released_019))]
    {
        let _ = from;
        old_node::serve_keeper_with(&mut ctx, &mut dir, caller, op, body)
    }
}
pub(super) fn alarm(ctx: &mut Ctx<'_>, dir: &mut MDir<'_>, c: &Config) -> Result<(), String> {
    old::kv::mapped::on_alarm_with_dir(&mut OldCtx(ctx), &mut OldDir(dir), &config(c))
        .map_err(|e| e.to_string())
}
pub(super) fn list(ctx: &mut Ctx<'_>) -> (u16, Vec<u8>) {
    old::kv::mapped::list_request(&mut OldCtx(ctx), b"", None, 10_000).unwrap()
}
pub(super) fn key(ctx: &mut Ctx<'_>, key: &[u8], op: KeyOp) -> Result<(u16, Vec<u8>), String> {
    let expect = |e: Expect| match e {
        Expect::Any => old::kv::Expect::Any,
        Expect::Absent => old::kv::Expect::Absent,
        Expect::Version(v) => old::kv::Expect::Version(v),
    };
    let op = match op {
        KeyOp::Get => old::kv::mapped::KeyOp::Get,
        KeyOp::Put { value, options } => {
            let PutOptions {
                expect: e,
                ttl_ms,
                durable,
            } = options;
            old::kv::mapped::KeyOp::Put {
                value,
                options: old::kv::PutOptions {
                    expect: expect(e),
                    ttl_ms,
                    durable,
                },
            }
        }
        KeyOp::Delete { expect: e, durable } => old::kv::mapped::KeyOp::Delete {
            expect: expect(e),
            durable,
        },
    };
    old::kv::mapped::key_request(&mut OldCtx(ctx), key, op).map_err(|e| e.to_string())
}

/// Sets a map up as an SDK does it: `new`, in two steps, or the released one, in
/// one. What it called, and the answer.
fn set_up_by(w: &World, new: bool) -> (Result<u64, String>, Vec<String>) {
    let mut calls = Vec::new();
    let mut call = |to: &str, op: &str, body: Vec<u8>| {
        calls.push(format!("{op} {to} {}", body.len()));
        match w.deliver(DRIVER, to, op, &body) {
            // No handler took it: an app answers that with a `404`.
            Err(e) if e == "404" => Ok((404, Vec::new())),
            r => r.map_err(Error::Call),
        }
    };
    let r = if new {
        crate::shard::set_up(&Names::new("kv", "m"), 8, call).map_err(|e| e.to_string())
    } else {
        let mut b = Writer::default();
        b.u64(8).bytes(b"directory");
        match call(KEEPER, "setup", b.finish()).unwrap() {
            (200, b) => Ok(Reader::new(&b).u64().unwrap()),
            (_, b) => Err(String::from_utf8_lossy(&b).into_owned()),
        }
    };
    (r, calls)
}
/// `setup` between the two versions, in every mix of the keeper, the first shard
/// and the caller, over a map that is new, and one whose only change was cancelled:
/// it is set up, or refused with what to do and nothing stored. Never trusted
/// where nobody of 0.19 could say that the map is new. Then all take this code, a
/// repair confirms what is not, and a split ends.
#[test]
fn a_setup_beside_the_released_sdk() {
    let mut ends = BTreeMap::<String, u64>::new();
    for n in 0..16 {
        let [keeper, first, caller, lived] = [1, 2, 4, 8].map(|b| n & b != 0);
        all_released(true);
        OLD_DIR.with(|o| o.set(false));
        let mut r = Run::new(900 + n, small());
        r.w.faults(false);
        if lived {
            let s = r.start(0, Kind::Split { at: HALF }).unwrap();
            assert_eq!(r.cancel(&s).0, 200);
            assert!(r.go(5_000, 0));
        }
        let looks_new = r.w.map().version == 1 && r.w.map().entries.len() == 1;
        assert!(looks_new, "a cancelled split moves no version");
        // The keeper is deleted, and what is set up now is another one.
        let empty = {
            let w = World::new(small(), 1);
            w.bucket_of(KEEPER)
        };
        {
            let mut a = r.w.actors[KEEPER].borrow_mut();
            a.conn = restore(&empty);
            a.bucket = empty;
            a.scope += 1;
            a.restores = 0;
            a.alarm = None;
        }
        takes(&r.w, KEEPER, keeper);
        takes(&r.w, &shard(0), first);
        let context =
            format!("new: keeper {keeper}, shard 0 {first}, caller {caller}; lived {lived}");
        let (said, calls) = set_up_by(&r.w, caller);
        let there = {
            let q = "SELECT 1 FROM wasmkeep_shard_keeper WHERE id = 1";
            !r.w.ctx(KEEPER, true).query(q, &[]).unwrap().is_empty()
        };
        let unconfirmed = |w: &World| {
            let l = w.report(Some(0)).lines;
            l.iter().any(|l| matches!(l, Line::Unconfirmed))
        };
        let end = if !keeper && BEFORE {
            // The released keeper is asked what it knows, and trusts, as today.
            assert_eq!(
                (said, calls.len(), there),
                (Ok(1), 1, true),
                "{context}: {calls:?}"
            );
            "set up by the released keeper"
        } else if !caller {
            let why = said.unwrap_err();
            assert!(why.starts_with("ask the first shard"), "{context}: {why}");
            assert!(!there, "{context}: stored");
            assert_eq!(set_up_by(&r.w, true).0, Ok(1), "{context}");
            "refused, then set up by a caller of this code"
        } else {
            assert_eq!(
                (said, calls.len(), there),
                (Ok(1), 3, true),
                "{context}: {calls:?}"
            );
            let trusted = !unconfirmed(&r.w);
            assert_eq!(trusted, (first || !BEFORE) && !lived, "{context}");
            if trusted {
                "set up, confirmed"
            } else {
                "set up, not confirmed"
            }
        };
        *ends.entry(end.into()).or_default() += 1;
        // The deploy ends. A second `setup` changes nothing.
        all_take(&r.w, true);
        let (again, calls) = set_up_by(&r.w, true);
        assert_eq!((again, calls.len()), (Ok(1), 1), "{context}: {calls:?}");
        if unconfirmed(&r.w) {
            let report = super::repairs::repair_once(&r.w).unwrap();
            assert!(report.clean(), "{context}: {:?}", report.lines);
            r.w.set_hold(None);
        }
        assert!(!unconfirmed(&r.w), "{context}");
        let mut splits = 0;
        while r.w.map().entries.len() == 1 && splits < 3 {
            splits += 1;
            r.start(0, Kind::Split { at: HALF }).unwrap();
            assert!(r.go(5_000, 0), "{context}: a split never ends");
        }
        r.finish(&context);
        // The released keeper trusted a map that has lived, and counts from 1: a
        // number that shard 0 has seen. That change ends at once, and the next one,
        // with another number, does not.
        let again = if !keeper && lived && BEFORE { 2 } else { 1 };
        assert_eq!((r.w.map().entries.len(), splits), (2, again), "{context}");
    }
    eprintln!("SETUP {ends:#?}");
    assert_eq!(ends.len(), if BEFORE { 4 } else { 3 }, "{ends:?}");
}

/// Every actor starts with the released code, in the middle of its map's life.
/// A split, then the merge back or a second split, with calls lost, late and
/// repeated and actors that die. Each actor takes this code at its own moment;
/// some go back once. No restore.
#[test]
fn a_deploy_beside_the_released_sdk() {
    let mut ends = BTreeMap::<String, u64>::new();
    // Histories in which a change ran between two versions, by who was behind.
    let mut mixed = BTreeMap::<String, u64>::new();
    let from = num("FROM", 0) as u64;
    let many = num("SEEDS", 40 * num("TIMES", 1)) as u64;
    let all = || (0..SHARDS).map(shard).chain([KEEPER.to_owned()]);
    eprintln!("WASMKEEP_SHARD_FROM={from} WASMKEEP_SHARD_SEEDS={many}");
    for seed in from..from + many {
        let mut rng = Rng::new(seed ^ 0x0181);
        let mut again = Rng::new(seed ^ 0x5e7);
        RELEASED.with_borrow_mut(|r| r.extend(all()));
        old_dir(true);
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut r = Run::new(seed, small());
            r.w.faults(true);
            // When each takes the code, in events; and whether it goes back.
            let window = [6, 40, 120][rng.below(3) as usize];
            let mut plan: Vec<(u64, String, bool)> = Vec::new();
            for a in all().chain(["directory".to_owned()]) {
                let at = rng.below(window);
                plan.push((at, a.clone(), true));
                if rng.chance(0.2) {
                    let back = at + 1 + rng.below(20);
                    plan.push((back, a.clone(), false));
                    plan.push((back + 1 + rng.below(30), a, true));
                }
            }
            plan.sort();
            let last = plan.last().unwrap().0;
            let mut started = 0;
            let mut i = 0;
            let mut met = BTreeSet::new();
            while i <= last || started < 2 && i < 4_000 {
                for (_, a, new) in plan.iter().filter(|p| p.0 == i) {
                    if a == "directory" {
                        old_dir(!new);
                    } else {
                        takes(&r.w, a, *new);
                    }
                }
                if r.w.quiescent() && started < 2 && rng.chance(0.3) {
                    let map = r.w.map().entries;
                    let kind = if started == 0 {
                        Kind::Split { at: HALF }
                    } else if map.len() > 1 && rng.chance(0.5) {
                        Kind::Merge {
                            keep: directory::Keep::Left,
                        }
                    } else {
                        Kind::Split {
                            at: HALF + HALF / 4,
                        }
                    };
                    let lo = if started == 0 || map.len() < 2 {
                        0
                    } else {
                        HALF
                    };
                    started += u32::from(r.start(lo, kind).is_ok());
                }
                // Somebody sets the map up again, of either version: it lives, so
                // the answer is its size, or a call that was lost.
                if again.chance(0.05) {
                    let (said, calls) = set_up_by(&r.w, again.chance(0.5));
                    let size = r.w.map().entries.len() as u64;
                    let fine = said
                        .as_ref()
                        .map_or_else(|e| !e.contains("first shard"), |n| *n == size);
                    assert!(fine && calls.len() == 1, "setup again: {said:?} {calls:?}");
                }
                r.go(1, 2);
                i += 1;
                let rows = (0..3).filter_map(|n| r.w.change_row(&shard(n)).map(|c| (shard(n), c)));
                let rows: Vec<_> = rows.collect();
                let word = |o: bool| if o { "old" } else { "new" };
                for (name, c) in rows
                    .iter()
                    .filter(|(_, c)| c.side == Side::Source && c.op.is_some())
                {
                    let peer = c.peer.clone().unwrap_or_default();
                    let who = [
                        released(name),
                        released(&peer),
                        released(KEEPER),
                        OLD_DIR.with(Cell::get),
                    ];
                    if who.iter().any(|w| *w != who[0]) {
                        let [s, t, k, d] = who.map(word);
                        met.insert(format!("source {s}, target {t}, keeper {k}, directory {d}"));
                    }
                }
            }
            // One in three is rolled back for good.
            let back = rng.chance(0.33);
            all_take(&r.w, !back);
            old_dir(back);
            r.finish(if back {
                "all rolled back"
            } else {
                "all with this code"
            });
            let map = r.w.map();
            let served = [0, HALF - 1, HALF, HALF + HALF / 4, u64::MAX]
                .iter()
                .all(|p| {
                    let t = map.lookup(*p).unwrap().target.clone();
                    let rs = node::ranges_in(&mut r.w.ctx(&t, true)).unwrap().0;
                    check(&rs, 0, *p) == Answer::Serve
                });
            let report = r.w.report(Some(SHARDS - 1));
            let end = format!(
                "rolled back {back}: changes {started}, served {served}, check clean {}",
                report.clean()
            );
            (end, met)
        }));
        let r = r.map(|(k, met)| {
            for m in met {
                *mixed.entry(m).or_default() += 1;
            }
            k
        });
        let k = r.unwrap_or_else(|e| {
            let t = e
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default();
            format!(
                "BAD {}",
                t.chars()
                    .filter(|c| !c.is_ascii_digit())
                    .take(70)
                    .collect::<String>()
            )
        });
        if k.starts_with("BAD") || (k.contains("served false") || k.contains("clean false")) {
            eprintln!("BESIDE seed {seed}: {k}");
        }
        *ends.entry(k).or_default() += 1;
    }
    eprintln!("BESIDE {many} from {from}: {ends:#?} mixed {mixed:#?}");
    assert!(
        !ends
            .keys()
            .any(|k| k.starts_with("BAD")
                || (k.contains("served false") || k.contains("clean false")))
    );
}

/// Each mix of the two versions that lasts for a whole change: a split, then a
/// merge back, with calls lost, late and repeated. It ends in that mix, but in two
/// cases, and there once all have this code. With a keeper of this code and a
/// directory of before no change begins, and every range is served. With a keeper
/// of before, a target of this code gets no word to open by: the range is committed
/// to it, and nobody serves it until the keeper has this code too.
#[test]
fn a_change_in_each_mix_beside_the_released_sdk() {
    let many = num("SEEDS", 2 * num("TIMES", 1)) as u64;
    let mut table = BTreeMap::<String, BTreeMap<String, u64>>::new();
    for mix in 0..16u64 {
        let [source, target, keeper, directory] = [1, 2, 4, 8].map(|b| mix & b != 0);
        for (merge, seed) in [false, true]
            .into_iter()
            .flat_map(|m| (0..many).map(move |s| (m, s)))
        {
            all_released(true);
            old_dir(true);
            let mut r = Run::new(4_000 + seed, small());
            r.w.faults(false);
            if merge {
                r.start(0, Kind::Split { at: HALF }).unwrap();
                r.finish("the split before");
            }
            // A merge back: shard 1 gives, shard 0 takes.
            let (s, t) = if merge { (1, 0) } else { (0, 1) };
            takes(&r.w, &shard(s), source);
            takes(&r.w, &shard(t), target);
            takes(&r.w, KEEPER, keeper);
            old_dir(!directory);
            r.w.faults(true);
            let (lo, kind) = if merge {
                let keep = directory::Keep::Left;
                (HALF, Kind::Merge { keep })
            } else {
                (0, Kind::Split { at: HALF })
            };
            let size = r.w.map().entries.len();
            let mut asked = false;
            let mut ended = false;
            for _ in 0..800 {
                asked = asked || r.start(lo, kind).is_ok();
                r.go(1, 1);
                let done = r.w.map().entries.len() != size;
                if asked && done && r.w.quiescent() {
                    ended = true;
                    break;
                }
            }
            let step = |n| r.w.change_row(&shard(n)).map(|c| c.step);
            let point = HALF + 1;
            let served = (0..SHARDS).any(|n| {
                let ranges = node::ranges_in(&mut r.w.ctx(&shard(n), true)).unwrap().0;
                check(&ranges, 0, point) == Answer::Serve
            });
            let how = match (ended, step(s), step(t)) {
                (true, None, None) => "ends",
                (false, Some(Step::Asked), None) if served => "does not begin, served",
                (false, Some(Step::Committed), Some(Step::Incoming)) if !served => {
                    "committed, not opened, not served"
                }
                other => panic!("{mix}, merge {merge}, seed {seed}: {other:?}, served {served}"),
            };
            let want = if !BEFORE {
                "ends"
            } else if keeper && !directory {
                "does not begin, served"
            } else if !keeper && target {
                "committed, not opened, not served"
            } else {
                "ends"
            };
            assert_eq!(
                how, want,
                "source {source}, target {target}, keeper {keeper}, directory {directory}, seed {seed}"
            );
            // The deploy goes on to its end.
            all_take(&r.w, true);
            OLD_DIR.with(|o| o.set(false));
            r.finish("all with this code");
            let word = |new: bool| if new { "new" } else { "old" };
            let [s, t, k, d] = [source, target, keeper, directory].map(word);
            let mix = format!("source {s}, target {t}, keeper {k}, directory {d}");
            *table.entry(mix).or_default().entry(how.into()).or_default() += 1;
        }
    }
    eprintln!("MIXES {table:#?}");
}

/// Parts of a map are put back while a change runs, and the operator repairs it with
/// this code, held, while each part runs either SDK. The repair stops for what it
/// leaves behind, ends, and all is served once the hold is lifted and the deploy ends.
/// The model's rules hold on the way: nothing is shown once the keeper is confirmed,
/// and at that moment nothing is there that was not shown.
#[cfg(wasmkeep_released_019)]
#[test]
fn a_repair_of_a_map_beside_the_released_sdk() {
    let mut ends = BTreeMap::<String, (u64, String)>::new();
    let (parts, part) = part_of(211);
    let mut n = 0;
    for merge in [false, true] {
        let (frames, _) = super::repairs::frames_with(700, merge, 1);
        let last = frames.len();
        let who = [
            shard(0),
            shard(1),
            KEEPER.to_owned(),
            "directory".to_owned(),
        ];
        for i in (part..last * last * 15 * 8).step_by(parts) {
            let (mix, back) = (i % 8, i / 8 % 15 + 1);
            let (now, then) = (i / 120 % last, i / 120 / last);
            if then > now {
                continue;
            }
            n += 1;
            let context =
                format!("merge {merge} now {now} then {then} back {back:04b} mix {mix:03b}");
            let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                all_released(false);
                old_dir(false);
                let back: Vec<_> = who
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| back & (1 << i) != 0)
                    .map(|(_, a)| (a.as_str(), &frames[then]))
                    .collect();
                let w = super::repairs::restored(700, &frames[now], &back);
                for (i, a) in who[..3].iter().enumerate() {
                    takes(&w, a, mix & (1 << i) == 0);
                }
                let r = super::repairs::repair_once(&w);
                let how = match &r {
                    Ok(r) if r.clean() => "clean".to_owned(),
                    Ok(r) => {
                        let blocks = r.lines.iter().filter(|l| l.blocks());
                        let kinds: BTreeSet<_> = blocks
                            .map(|l| l.to_string().split(' ').next().unwrap().to_owned())
                            .collect();
                        format!("operator {kinds:?}")
                    }
                    Err(e) => e.to_string().chars().take(40).collect(),
                };
                // The deploy ends, and so does the repair where it had not.
                all_take(&w, true);
                let end = super::repairs::repair_and_lift(&w);
                let end = end.trim_start_matches(|c: char| c != 'o' && c != 'L' && c != 'R');
                format!("{how}; then {}", end.split(',').next().unwrap())
            }));
            all_released(false);
            let end = end.unwrap_or_else(|e| {
                let text = e.downcast_ref::<String>().cloned().unwrap_or_default();
                format!("BAD {}", text.chars().take(90).collect::<String>())
            });
            ends.entry(end).or_insert((0, context)).0 += 1;
        }
    }
    eprintln!("REPAIRS {n}: {ends:#?}");
    assert!(!ends.keys().any(|k| k.contains("BAD") || k.contains("LOST")));
}

/// The target runs the released SDK. It was put back to when it had opened the change, and
/// the directory to before it. Its range is aside, its row says "open", and it does not
/// know the word that it serves none of the range. The source, which has every row, serves
/// all the same once a repair has run.
#[cfg(wasmkeep_released_019)]
#[test]
fn a_cancel_ends_at_a_target_of_the_released_sdk() {
    let (frames, _) = super::repairs::frames_with(700, false, 0);
    let live = |f: &super::repairs::Frame| super::repairs::restored(700, f, &[]);
    let opened = |f: &&super::repairs::Frame| {
        let w = live(f);
        let step = |n: u64| w.change_row(&shard(n)).map(|c| c.step);
        let waits = matches!(step(0), Some(Step::Sealed | Step::Committed));
        waits && step(1) == Some(Step::Open)
    };
    let now = frames.iter().find(opened).unwrap();
    for keeper in [false, true] {
        let mut back = vec![("directory", &frames[0]), ("kv/m.1", now)];
        back.extend(keeper.then_some((KEEPER, &frames[0])));
        let w = super::repairs::restored(700, now, &back);
        takes(&w, &shard(1), false);
        let r = super::repairs::repair_once(&w);
        let lines = r.map(|r| r.lines.iter().map(ToString::to_string).collect::<Vec<_>>());
        all_take(&w, true);
        w.set_hold(None);
        for _ in 0..80 {
            let Some((at, name)) = w.next_alarm() else {
                break;
            };
            w.now.set(w.now.get().max(at) + 7);
            w.fire(&name);
        }
        let ranges = node::ranges_in(&mut w.ctx(&shard(0), true)).unwrap().0;
        let all = ranges.iter().all(|r| r.state == State::Serving);
        assert!(
            all && w.change_row(&shard(0)).is_none(),
            "{lines:?} {ranges:?}"
        );
        all_released(false);
    }
}

also_gated!(
    a_setup_beside_the_released_sdk,
    a_deploy_beside_the_released_sdk,
    a_change_in_each_mix_beside_the_released_sdk,
    #[cfg(wasmkeep_released_019)]
    a_repair_of_a_map_beside_the_released_sdk,
    #[cfg(wasmkeep_released_019)]
    a_cancel_ends_at_a_target_of_the_released_sdk,
);
