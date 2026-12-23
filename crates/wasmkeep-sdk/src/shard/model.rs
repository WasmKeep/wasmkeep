//! The model test of ADR 0049's changes (K2, K3): the SDK's own code (the
//! key-value requests, the source's alarm, the target's and the keeper's
//! handlers) over an in-memory world of actors, each with a live database
//! and the bucket's copy of it, a directory, calls that are lost, answered
//! late or never answered, and kills at every storage call or call of an
//! actor. After every event: at most one shard serves any point. At the end:
//! every key served by exactly one shard, no acknowledged write lost, none
//! doubled, nothing left outside the ranges a shard serves.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::node::{self, Config, Db, Dir, Env, Me};
use super::*;
use crate::Value;
use crate::kv::mapped::{self, KeyOp};
use crate::kv::{Expect, KvStore, PutOptions};
use rusqlite::Connection;
use rusqlite::types::Value as Sv;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};

const KEEPER: &str = "kv/m";
const DRIVER: &str = "driver/main";
const SHARDS: u64 = 6;
fn shard(n: u64) -> String {
    format!("kv/m.{n}")
}

pub(super) struct Rng(u64);
impl Rng {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }
    pub(super) fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn chance(&mut self, p: f64) -> bool {
        #[allow(clippy::cast_precision_loss)]
        let x = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        p > 0.0 && x < p
    }
}

/// What happens to one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Drawn from the probabilities.
    Random,
    Deliver,
    /// Never reaches the callee.
    LostBefore,
    /// Runs at the callee; the answer is lost.
    LostAfter,
    /// Times out at the caller and runs at the callee later.
    Late,
    /// The map changes under the keeper (a foreign change, as after a
    /// restore), then the call is delivered.
    BumpThenDeliver,
    /// Every late call runs first, then this one.
    LateFirst,
    /// Never reaches the callee; the caller gets this answer.
    Answer(u16, &'static str),
    /// Runs at the callee; its `inspect` answer comes back with no sizes
    /// (a store that does not count).
    NoSizes,
    /// Runs now, and again later: an exact duplicate.
    Duplicate,
}
#[derive(Debug, Clone, Copy, Default)]
struct Probs {
    kill: f64,
    lost_before: f64,
    lost_after: f64,
    late: f64,
    /// A background upload after a commit (an unflushed commit survives).
    upload: f64,
    /// `storage.flush` answers `still uploading`.
    uploading: f64,
    alarm_lost: f64,
    duplicate: f64,
}
type Script = Box<dyn FnMut(&str, &str, &str, &[u8]) -> Fate>;
struct Faults {
    on: bool,
    rng: Rng,
    p: Probs,
    kill_at: Option<(String, u64)>,
    ops: BTreeMap<String, u64>,
    kills: u64,
    script: Option<Script>,
}
/// A call that timed out at its caller: `(from, to, op, body)`, and the
/// caller's incarnation as it left.
type LateCall = (String, String, String, Vec<u8>, Incarnations);
type Snapshot = Vec<(String, Option<(String, Vec<Vec<Sv>>)>)>;
struct Actor {
    conn: Connection,
    bucket: Snapshot,
    /// Uploads so far: a write before an upload is in the bucket, unless a
    /// takeover (counted in `restarts`) came between them.
    uploads: u64,
    restarts: u64,
    alarm: Option<u64>,
    dead: bool,
    /// The host's: the app's epoch (its scope here) and the restores since.
    scope: u64,
    restores: u64,
}
fn snapshot(conn: &Connection) -> Snapshot {
    let mut stmt = conn
        .prepare("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, name")
        .unwrap();
    let items: Vec<(String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    items
        .into_iter()
        .map(|(kind, name, sql)| {
            if kind != "table" {
                return (sql, None);
            }
            let mut stmt = conn.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
            let n = stmt.column_count();
            let rows = stmt
                .query_map([], |r| (0..n).map(|i| r.get::<_, Sv>(i)).collect())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (sql, Some((name, rows)))
        })
        .collect()
}
fn restore(s: &Snapshot) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    for (sql, data) in s {
        conn.execute(sql, []).unwrap();
        if let Some((name, rows)) = data {
            for row in rows {
                let marks = vec!["?"; row.len()].join(",");
                conn.execute(
                    &format!("INSERT INTO \"{name}\" VALUES ({marks})"),
                    rusqlite::params_from_iter(row.iter()),
                )
                .unwrap();
            }
        }
    }
    conn
}
fn to_sql(v: &Value) -> Sv {
    match v {
        Value::Integer(n) => Sv::Integer(*n),
        Value::Text(s) => Sv::Text(s.clone()),
        Value::Blob(b) => Sv::Blob(b.clone()),
        Value::Real(r) => Sv::Real(*r),
        _ => Sv::Null,
    }
}
fn from_sql(v: Sv) -> Value {
    match v {
        Sv::Integer(n) => Value::Integer(n),
        Sv::Text(s) => Value::Text(s),
        Sv::Blob(b) => Value::Blob(b),
        Sv::Real(r) => Value::Real(r),
        Sv::Null => Value::Null,
    }
}

thread_local! {
    /// While set, what the bucket holds after each durable commit.
    static FILM: RefCell<Option<Vec<repairs::Frame>>> = const { RefCell::new(None) };
}
pub(super) struct World {
    /// For each key a client deleted, the version of the row it took: what a
    /// restore brings back at or below it, a repair may take again.
    deletes: RefCell<BTreeMap<Vec<u8>, u64>>,
    actors: BTreeMap<String, RefCell<Actor>>,
    dir: RefCell<Option<directory::State>>,
    now: Cell<u64>,
    f: RefCell<Faults>,
    late: RefCell<Vec<LateCall>>,
    config: Config,
    /// Directory changes that timed out at the keeper and run later.
    dir_late: RefCell<Vec<directory::Change>>,
    /// Late calls may stay pending from one change to the next.
    carry_late: Cell<bool>,
    /// Calls delivered, by `op` (and `drop more` for a drop with rows left).
    calls: RefCell<BTreeMap<String, u64>>,
    /// The shard class's `WASMKEEP_SHARD_HOLD`, if set.
    hold: RefCell<Option<String>>,
    /// Each shard's rows just before its last restore.
    before_restore: RefCell<BTreeMap<String, Held>>,
    /// The host says no incarnation (a node before 0.18).
    no_header: Cell<bool>,
    /// Shards whose SDK is before 0.18: they do not say that they are held.
    older: RefCell<BTreeSet<String>>,
    /// Calls refused for the incarnation of their caller.
    refused: Cell<u64>,
    /// Calls answered by a target whose copy names its source's incarnation.
    heard: Cell<u64>,
    /// Deletions that lose a row, and (`later`) those that are what the
    /// same call would have done just before the restore.
    audit: RefCell<Option<Audit>>,
}
/// A shard's rows: key, version and value.
type Held = BTreeMap<Vec<u8>, (u64, Vec<u8>)>;
#[derive(Debug, Default)]
struct Audit {
    lost: Vec<String>,
    later: u64,
}
struct Ctx<'w> {
    w: &'w World,
    me: String,
    /// Reads of the checker and inits after a restart: no faults.
    quiet: bool,
}
impl World {
    fn new(config: Config, seed: u64) -> Self {
        let mut actors = BTreeMap::new();
        for name in std::iter::once(KEEPER.to_owned()).chain((0..SHARDS).map(shard)) {
            actors.insert(
                name,
                RefCell::new(Actor {
                    conn: Connection::open_in_memory().unwrap(),
                    bucket: Vec::new(),
                    uploads: 0,
                    restarts: 0,
                    alarm: None,
                    dead: false,
                    scope: 0,
                    restores: 0,
                }),
            );
        }
        let w = Self {
            actors,
            dir: RefCell::new(None),
            now: Cell::new(1_000_000),
            f: RefCell::new(Faults {
                on: false,
                rng: Rng::new(seed),
                p: Probs::default(),
                kill_at: None,
                ops: BTreeMap::new(),
                kills: 0,
                script: None,
            }),
            deletes: RefCell::default(),
            late: RefCell::new(Vec::new()),
            config,
            calls: RefCell::new(BTreeMap::new()),
            dir_late: RefCell::new(Vec::new()),
            carry_late: Cell::new(false),
            hold: RefCell::new(None),
            before_restore: RefCell::default(),
            no_header: Cell::new(false),
            older: RefCell::default(),
            refused: Cell::new(0),
            heard: Cell::new(0),
            audit: RefCell::default(),
        };
        for name in w.actors.keys() {
            let mut c = w.ctx(name, true);
            mapped::init_with(&mut c).unwrap();
            c.flush().unwrap();
        }
        w
    }
    fn ctx(&self, me: &str, quiet: bool) -> Ctx<'_> {
        Ctx {
            w: self,
            me: me.to_owned(),
            quiet,
        }
    }
    fn tick(&self, me: &str) -> Result<(), String> {
        let mut f = self.f.borrow_mut();
        let mut a = self.actors[me].borrow_mut();
        if a.dead {
            return Err("killed".into());
        }
        if !f.on {
            return Ok(());
        }
        let n = {
            let n = f.ops.entry(me.to_owned()).or_insert(0);
            *n += 1;
            *n
        };
        let at = f
            .kill_at
            .as_ref()
            .is_some_and(|(who, at)| who == me && *at == n);
        let p = f.p.kill;
        if at || f.rng.chance(p) {
            a.dead = true;
            f.kills += 1;
            return Err("killed".into());
        }
        Ok(())
    }
    /// Ends an actor's event: a killed actor comes back from the bucket (a
    /// takeover), runs its init and keeps its alarm, retried soon.
    fn finish(&self, name: &str) {
        let mut a = self.actors[name].borrow_mut();
        if !a.dead {
            return;
        }
        a.conn = restore(&a.bucket);
        a.dead = false;
        a.restarts += 1;
        let now = self.now.get();
        a.alarm = Some(a.alarm.map_or(now + 100, |t| t.min(now + 100)));
        drop(a);
        mapped::init_with(&mut self.ctx(name, true)).unwrap();
    }
    /// Kills an actor between events: it comes back from its bucket.
    fn kill(&self, name: &str) {
        self.actors[name].borrow_mut().dead = true;
        self.finish(name);
    }
    /// What the host says of `name` on a call it makes now.
    fn incarnation(&self, name: &str) -> Incarnations {
        if self.no_header.get() {
            return Incarnations::default();
        }
        Incarnations::of_caller(
            self.actors
                .get(name)
                .map(|a| {
                    let a = a.borrow();
                    format!("{:016x}.{}", a.scope, a.restores)
                })
                .as_deref(),
        )
    }
    fn deliver(
        &self,
        from: &str,
        to: &str,
        op: &str,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), String> {
        self.deliver_as(&self.incarnation(from), from, to, op, body)
    }
    /// [`Self::deliver`], sent by the caller when it was `sent_by`.
    fn deliver_as(
        &self,
        sent_by: &Incarnations,
        from: &str,
        to: &str,
        op: &str,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), String> {
        if !self.actors.contains_key(to) {
            return Err("no such actor".into());
        }
        let caller = format!("default/{from}");
        // An SDK before 0.18 adds nothing after the fields it knows.
        let older = self.older.borrow().contains(from);
        let short = match op {
            "drop" if older => Some(body[..body.len().min(8)].to_vec()),
            "reset" if older => Some(body[..body.len().min(16)].to_vec()),
            "page" if older => Page::decode(body)
                .ok()
                .map(|p| Page { prev: None, ..p }.encode()),
            _ => None,
        };
        let body = short.as_deref().unwrap_or(body);
        let audited = matches!(op, "drop" | "reset") && self.audit.borrow().is_some();
        let held = audited.then(|| self.held_by(to));
        let mut ctx = self.ctx(to, false);
        let sent_by = &Incarnations {
            callee: self.incarnation(to).caller,
            ..sent_by.clone()
        };
        let r = if to == KEEPER {
            node::serve_keeper_with(&mut ctx, &mut MDir { w: self }, &caller, op, body)
        } else {
            node::serve_from(&mut ctx, &KvStore, &self.config, &caller, sent_by, op, body)
        };
        let dead = self.actors[to].borrow().dead;
        self.finish(to);
        if let Some(held) = held {
            self.audit_cleanup(sent_by, from, to, op, &held);
        }
        if dead {
            return Err("the callee died".into());
        }
        if r.as_ref().is_some_and(|r| {
            r.0 == 409
                && (r.1.starts_with(b"kept") || r.1.starts_with(incarnation::STALE.as_bytes()))
        }) {
            self.refused.set(self.refused.get() + 1);
        }
        if from.starts_with("kv/m.") && self.change_row(to).is_some_and(|c| c.copy.heard.is_some())
        {
            self.heard.set(self.heard.get() + 1);
        }
        let mut calls = self.calls.borrow_mut();
        *calls.entry(op.to_owned()).or_default() += 1;
        if op == "drop" && r.as_ref().is_some_and(|r| r.0 == 200 && r.1 == [0; 8]) {
            *calls.entry("drop more".into()).or_default() += 1;
        }
        r.ok_or_else(|| "404".into())
    }
    fn held_by(&self, name: &str) -> Held {
        let rows = self
            .ctx(name, true)
            .query("SELECT key, version, value FROM wasmkeep_shard_kv", &[])
            .unwrap();
        rows.iter()
            .map(|r| {
                let (k, v) = (
                    node::blob(r.first()).unwrap(),
                    node::blob(r.get(2)).unwrap(),
                );
                (k, (node::int(r.get(1)).unwrap(), v))
            })
            .collect()
    }
    /// A cleanup by `op` from the source `from` deleted rows of `to`: each
    /// must be one the source holds. One it held just before its restore,
    /// deleted by a call from then before the target heard the restored
    /// source, is what the same call did a moment earlier: the restore took
    /// that row from the source, whichever came first.
    fn audit_cleanup(&self, by: &Incarnations, from: &str, to: &str, op: &str, held: &Held) {
        let (after, source) = (self.held_by(to), self.held_by(from));
        let has = |rows: &Held, k: &Vec<u8>, v: &(u64, Vec<u8>)| {
            rows.get(k).is_some_and(|n| n.0 > v.0 || n == v)
        };
        let now = self.incarnation(from);
        let heard = self.change_row(to).and_then(|r| r.copy.heard);
        for (k, v) in held.iter().filter(|(k, v)| !has(&after, k, v)) {
            if has(&source, k, v) {
                continue;
            }
            let earlier = *by != now
                && heard != now.caller
                && self
                    .before_restore
                    .borrow()
                    .get(from)
                    .is_some_and(|b| has(b, k, v));
            let mut audit = self.audit.borrow_mut();
            let audit = audit.as_mut().unwrap();
            if earlier {
                audit.later += 1;
            } else {
                audit.lost.push(format!(
                    "{op} by {:?} (now {:?}) deleted {} v{} {}",
                    by.caller.as_ref().map(ToString::to_string),
                    now.caller.as_ref().map(ToString::to_string),
                    String::from_utf8_lossy(k),
                    v.0,
                    String::from_utf8_lossy(&v.1)
                ));
            }
        }
    }
    fn fire(&self, name: &str) {
        self.actors[name].borrow_mut().alarm = None;
        let mut ctx = self.ctx(name, false);
        let r = mapped::on_alarm_with_dir(&mut ctx, &mut MDir { w: self }, &self.config);
        let dead = self.actors[name].borrow().dead;
        self.finish(name);
        if let Err(e) = r
            && !dead
        {
            assert!(
                e.to_string().contains("killed") || e.to_string().contains("still uploading"),
                "{name}'s alarm failed: {e}"
            );
            let now = self.now.get();
            self.actors[name]
                .borrow_mut()
                .alarm
                .get_or_insert(now + 250);
        }
    }
    /// A client's request; a delete it makes is remembered.
    fn client(&self, to: &str, key: &[u8], op: KeyOp) -> Result<(u16, Vec<u8>), String> {
        let version = || {
            let q = "SELECT version FROM wasmkeep_shard_kv WHERE key = ?1";
            let rows = self.ctx(to, true).query(q, &[Value::Blob(key.to_vec())]);
            node::int(rows.unwrap().first().and_then(|r| r.first()))
        };
        let before = matches!(op, KeyOp::Delete { .. }).then(version).flatten();
        let r = self.client_as_is(to, key, op);
        if let Some(v) = before.filter(|_| version().is_none()) {
            let mut all = self.deletes.borrow_mut();
            let last = all.entry(key.to_vec()).or_default();
            *last = v.max(*last);
        }
        r
    }
    fn client_as_is(&self, to: &str, key: &[u8], op: KeyOp) -> Result<(u16, Vec<u8>), String> {
        let mut ctx = self.ctx(to, false);
        let r = mapped::key_request(&mut ctx, key, op);
        let _ = node::wake_if_lost(&mut ctx);
        let dead = self.actors[to].borrow().dead;
        self.finish(to);
        if dead {
            return Err("died".into());
        }
        r.map_err(|e| e.to_string())
    }
    fn map(&self) -> Map {
        self.dir.borrow().as_ref().unwrap().map.clone()
    }
    fn bump_dir(&self) {
        let mut d = self.dir.borrow_mut();
        let s = d.as_mut().unwrap();
        s.map.version += 1;
        s.last_op = Some("foreign".into());
    }
    fn next_alarm(&self) -> Option<(u64, String)> {
        self.actors
            .iter()
            .filter_map(|(n, a)| a.borrow().alarm.map(|t| (t, n.clone())))
            .min()
    }
    fn change_row(&self, name: &str) -> Option<change::ChangeRow> {
        change::load(&mut self.ctx(name, true)).unwrap()
    }
    fn keeper_busy(&self) -> bool {
        let rows = self
            .ctx(KEEPER, true)
            .query(
                "SELECT current FROM wasmkeep_shard_keeper WHERE id = 1",
                &[],
            )
            .unwrap();
        rows.first()
            .is_some_and(|r| !matches!(r.first(), Some(Value::Null) | None))
    }
    /// Runs a directory change that timed out at the keeper.
    fn late_dir(&self, c: &directory::Change) {
        let mut d = self.dir.borrow_mut();
        let s = d.as_mut().unwrap();
        if let Ok(next) = s.change(&MDir::owner(), c) {
            *s = next;
        }
    }
    fn quiescent(&self) -> bool {
        (self.carry_late.get() || self.late.borrow().is_empty())
            && self.dir_late.borrow().is_empty()
            && !self.keeper_busy()
            && (0..SHARDS).all(|n| self.change_row(&shard(n)).is_none())
    }
    fn faults(&self, on: bool) {
        self.f.borrow_mut().on = on;
    }
}
impl Db for Ctx<'_> {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<u64, String> {
        if !self.quiet {
            self.w.tick(&self.me)?;
        }
        let mut a = self.w.actors[&self.me].borrow_mut();
        let n = a
            .conn
            .execute(sql, rusqlite::params_from_iter(params.iter().map(to_sql)))
            .map_err(|e| e.to_string())?;
        if !self.quiet && a.conn.is_autocommit() {
            let mut f = self.w.f.borrow_mut();
            let p = f.p.upload;
            if f.on && f.rng.chance(p) {
                a.bucket = snapshot(&a.conn);
                a.uploads += 1;
            }
        }
        Ok(n as u64)
    }
    fn exec_durable(&mut self, sql: &str, params: &[Value]) -> Result<u64, String> {
        let n = self.exec(sql, params)?;
        self.flush()?;
        Ok(n)
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        if !self.quiet {
            self.w.tick(&self.me)?;
        }
        let a = self.w.actors[&self.me].borrow();
        let mut stmt = a.conn.prepare(sql).map_err(|e| e.to_string())?;
        let n = stmt.column_count();
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params.iter().map(to_sql)), |r| {
                (0..n).map(|i| r.get::<_, Sv>(i).map(from_sql)).collect()
            })
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<Vec<Value>>, _>>()
            .map_err(|e| e.to_string())?;
        Ok(rows)
    }
    fn flush(&mut self) -> Result<(), String> {
        if !self.quiet {
            self.w.tick(&self.me)?;
        }
        let mut a = self.w.actors[&self.me].borrow_mut();
        assert!(a.conn.is_autocommit(), "a flush inside a transaction");
        if !self.quiet {
            let mut f = self.w.f.borrow_mut();
            let (p, up) = (f.p.uploading, f.p.upload);
            if f.on && f.rng.chance(p) {
                if f.rng.chance(up) {
                    a.bucket = snapshot(&a.conn);
                    a.uploads += 1;
                }
                return Err("not durable: still uploading".into());
            }
        }
        a.bucket = snapshot(&a.conn);
        a.uploads += 1;
        drop(a);
        if !self.quiet {
            FILM.with_borrow_mut(|f| {
                if let Some(f) = f {
                    f.push(self.w.frame());
                }
            });
        }
        Ok(())
    }
}
impl Env for Ctx<'_> {
    fn now_ms(&mut self) -> u64 {
        self.w.now.get()
    }
    fn random(&mut self) -> [u8; 16] {
        let mut f = self.w.f.borrow_mut();
        let (a, b) = (f.rng.next(), f.rng.next());
        let mut out = [0; 16];
        out[..8].copy_from_slice(&a.to_be_bytes());
        out[8..].copy_from_slice(&b.to_be_bytes());
        out
    }
    fn alarm(&mut self) -> Option<u64> {
        self.w.actors[&self.me].borrow().alarm
    }
    fn set_alarm(&mut self, at: Option<u64>) {
        let mut a = self.w.actors[&self.me].borrow_mut();
        if a.dead {
            return;
        }
        let mut f = self.w.f.borrow_mut();
        let p = f.p.alarm_lost;
        a.alarm = if !self.quiet && f.on && f.rng.chance(p) {
            None
        } else {
            at
        };
    }
    fn var(&mut self, name: &str) -> Option<String> {
        (name == node::HOLD_VAR)
            .then(|| self.w.hold.borrow().clone())
            .flatten()
    }
    fn me(&self) -> Me {
        let (class, name) = self.me.split_once('/').unwrap();
        Me {
            tenant: "default".into(),
            class: class.into(),
            name: name.into(),
        }
    }
    fn call(&mut self, to: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), String> {
        self.w.tick(&self.me)?;
        let fate = {
            let mut f = self.w.f.borrow_mut();
            let mut fate = if f.on {
                f.script
                    .as_mut()
                    .map_or(Fate::Random, |s| s(&self.me, to, op, &body))
            } else {
                Fate::Deliver
            };
            if fate == Fate::Random {
                let p = f.p;
                fate = if f.rng.chance(p.lost_before) {
                    Fate::LostBefore
                } else if f.rng.chance(p.duplicate) {
                    Fate::Duplicate
                } else if f.rng.chance(p.late) {
                    Fate::Late
                } else if f.rng.chance(p.lost_after) {
                    Fate::LostAfter
                } else {
                    Fate::Deliver
                };
            }
            fate
        };
        match fate {
            Fate::LostBefore => Err("lost".into()),
            Fate::Late => {
                self.w.late.borrow_mut().push((
                    self.me.clone(),
                    to.into(),
                    op.into(),
                    body,
                    self.w.incarnation(&self.me),
                ));
                Err("timed out".into())
            }
            Fate::BumpThenDeliver => {
                self.w.bump_dir();
                self.w.deliver(&self.me, to, op, &body)
            }
            Fate::LateFirst => {
                let late: Vec<_> = self.w.late.borrow_mut().drain(..).collect();
                for (from, to, op, body, sent_by) in late {
                    let _ = self.w.deliver_as(&sent_by, &from, &to, &op, &body);
                }
                self.w.deliver(&self.me, to, op, &body)
            }
            Fate::Duplicate => {
                self.w.late.borrow_mut().push((
                    self.me.clone(),
                    to.into(),
                    op.into(),
                    body.clone(),
                    self.w.incarnation(&self.me),
                ));
                self.w.deliver(&self.me, to, op, &body)
            }
            Fate::LostAfter => {
                let _ = self.w.deliver(&self.me, to, op, &body);
                Err("timed out".into())
            }
            Fate::Answer(status, text) => Ok((status, text.as_bytes().to_vec())),
            Fate::NoSizes => {
                let (status, answer) = self.w.deliver(&self.me, to, op, &body)?;
                let mut view =
                    super::restore::ShardView::decode(&answer).map_err(|e| format!("{e:?}"))?;
                for r in &mut view.ranges {
                    r.bytes = None;
                }
                Ok((status, view.encode()))
            }
            Fate::Deliver | Fate::Random => self.w.deliver(&self.me, to, op, &body),
        }
    }
}
/// The directory as the keeper reaches it: one durable transaction per
/// change, an answer that can be lost after it applied.
struct MDir<'w> {
    w: &'w World,
}
impl MDir<'_> {
    fn owner() -> String {
        format!("default/{KEEPER}")
    }
    fn tick(&self) -> Result<(), directory::Error> {
        self.w.tick(KEEPER).map_err(directory::Error::Call)
    }
}
impl Dir for MDir<'_> {
    fn create(&mut self, _: &str, target: &str) -> Result<Map, directory::Error> {
        self.tick()?;
        let mut d = self.w.dir.borrow_mut();
        match d.as_ref() {
            Some(s) if s.owner == Self::owner() => Ok(s.map.clone()),
            Some(s) => Err(directory::Error::Conflict(s.map.version)),
            None => {
                let s = directory::State::create(&Self::owner(), target, &[])?;
                let map = s.map.clone();
                *d = Some(s);
                Ok(map)
            }
        }
    }
    fn entries(&mut self, _: &str) -> Result<Map, directory::Error> {
        self.tick()?;
        self.w
            .dir
            .borrow()
            .as_ref()
            .map(|s| s.map.clone())
            .ok_or(directory::Error::NotFound)
    }
    fn change(&mut self, _: &str, c: &directory::Change) -> Result<Map, directory::Error> {
        self.tick()?;
        let (lost_before, lost_after, late) = {
            let mut f = self.w.f.borrow_mut();
            let p = f.p;
            let on = f.on;
            (
                on && f.rng.chance(p.lost_before),
                on && f.rng.chance(p.lost_after),
                on && f.rng.chance(p.late),
            )
        };
        if lost_before {
            return Err(directory::Error::Call("lost".into()));
        }
        if late {
            self.w.dir_late.borrow_mut().push(c.clone());
            return Err(directory::Error::Call("timed out".into()));
        }
        let next = {
            let mut d = self.w.dir.borrow_mut();
            let s = d.as_mut().ok_or(directory::Error::NotFound)?;
            let next = s.change(&Self::owner(), c)?;
            *s = next.clone();
            next
        };
        if lost_after {
            return Err(directory::Error::Call("timed out".into()));
        }
        Ok(next.map)
    }
}

/// What the clients know of each key: the last acknowledged value, the
/// writes that may have applied since (their call failed), and the values a
/// loss could take the key back to: plain writes (and durable writes whose
/// flush did not answer) are not in the bucket until their shard uploads
/// after them (`plain`, with the shard's bucket generation then).
#[derive(Debug, Default, Clone)]
struct Known {
    acked: Option<Vec<u8>>,
    version: u64,
    maybe: Vec<Option<Vec<u8>>>,
    history: Vec<Option<Vec<u8>>>,
    plain: Option<(String, u64, u64)>,
}
impl Known {
    fn allows(&self, v: &Option<Vec<u8>>) -> bool {
        *v == self.acked || self.maybe.contains(v) || self.history.contains(v)
    }
    /// Once the shard that took the last plain write has uploaded after
    /// it, no loss can take the key back.
    fn prune(&mut self, w: &World) {
        if let Some((shard, at, restarts)) = &self.plain
            && w.actors[shard].borrow().uploads > *at
            && w.actors[shard].borrow().restarts == *restarts
        {
            self.history.clear();
            self.plain = None;
        }
    }
    fn durable(&mut self, value: Option<Vec<u8>>, version: Option<u64>) {
        *self = Self {
            acked: value,
            version: version.unwrap_or(self.version),
            ..Self::default()
        };
    }
    fn not_yet_durable(&mut self, w: &World, shard: &str, value: Option<Vec<u8>>) {
        let old = self.acked.take();
        self.history.push(old);
        self.history.append(&mut self.maybe);
        self.acked = value;
        self.version = 0;
        let a = w.actors[shard].borrow();
        self.plain = Some((shard.to_owned(), a.uploads, a.restarts));
    }
    /// A read: the key holds `v` now. A value lost since cannot come back.
    fn read(&mut self, w: &World, shard: &str, v: Option<Vec<u8>>, key: &[u8]) {
        if v == self.acked {
            self.maybe.clear();
        } else if self.maybe.contains(&v) {
            self.not_yet_durable(w, shard, v);
        } else if let Some(j) = self.history.iter().rposition(|h| *h == v) {
            self.history.truncate(j);
            self.acked = v;
            self.maybe.clear();
            self.version = 0;
        } else {
            panic!("read {v:?} for {key:?}, known {self:?}");
        }
    }
}
struct Clients {
    keys: Vec<Vec<u8>>,
    known: BTreeMap<Vec<u8>, Known>,
    maps: Vec<Map>,
    n: u64,
    rng: Rng,
    acked: u64,
}
impl Clients {
    fn new(seed: u64) -> Self {
        let keys: Vec<Vec<u8>> = (0..32).map(|i| format!("key{i}").into_bytes()).collect();
        Self {
            known: keys.iter().map(|k| (k.clone(), Known::default())).collect(),
            keys,
            maps: Vec::new(),
            n: 0,
            rng: Rng::new(seed ^ 0x55),
            acked: 0,
        }
    }
    /// One request through a map the client holds (old or current).
    fn op(&mut self, w: &World) {
        let current = w.map();
        if self
            .maps
            .last()
            .is_none_or(|m| m.version != current.version)
        {
            self.maps.push(current.clone());
        }
        let map = if self.rng.chance(0.3) {
            self.maps[self.rng.below(self.maps.len() as u64) as usize].clone()
        } else {
            current
        };
        let key = self.keys[self.rng.below(self.keys.len() as u64) as usize].clone();
        let target = map.lookup(directory::point(&key)).unwrap().target.clone();
        let roll = self.rng.below(10);
        let known = self.known.get_mut(&key).unwrap();
        known.prune(w);
        if roll < 6 {
            self.n += 1;
            let mut value = format!("v{}", self.n).into_bytes();
            if self.rng.chance(0.1) {
                // Larger than a page: it travels alone.
                value.resize(300, b'.');
            }
            let durable = !self.rng.chance(0.3);
            let r = w.client(
                &target,
                &key,
                KeyOp::Put {
                    value: value.clone(),
                    options: PutOptions {
                        durable,
                        ..PutOptions::default()
                    },
                },
            );
            match r {
                Ok((200, body)) => {
                    let v = Reader::new(&body).u64().unwrap();
                    if known.history.is_empty() && known.plain.is_none() {
                        assert!(
                            v > known.version,
                            "a version reused or gone back for {key:?}: {v} after {}",
                            known.version
                        );
                    }
                    if durable {
                        known.durable(Some(value), Some(v));
                    } else {
                        known.not_yet_durable(w, &target, Some(value));
                    }
                    self.acked += 1;
                }
                Ok((s, b)) if parse_refusal(s, &b).is_some() => {}
                _ => known.maybe.push(Some(value)),
            }
        } else if roll < 9 {
            match w.client(&target, &key, KeyOp::Get) {
                Ok((200, body)) => {
                    let e = crate::kv::decode_entry(&body).unwrap();
                    if Some(&e.value) == known.acked.as_ref() && known.version > 0 {
                        assert_eq!(e.version, known.version, "{key:?}");
                    }
                    known.read(w, &target, Some(e.value), &key);
                }
                Ok((404, _)) => known.read(w, &target, None, &key),
                _ => {}
            }
        } else {
            let r = w.client(
                &target,
                &key,
                KeyOp::Delete {
                    expect: Expect::Any,
                    durable: true,
                },
            );
            match r {
                Ok((200, _)) => {
                    known.durable(None, None);
                    self.acked += 1;
                }
                Ok((s, b)) if parse_refusal(s, &b).is_some() => {}
                _ => known.maybe.push(None),
            }
        }
    }
}

/// After every event: at most one shard serves any point, read through the
/// shards' own request path for the clients' keys and through the check at
/// every boundary any shard holds.
/// The `ranges` rows of a bucket's copy.
fn bucket_ranges(s: &Snapshot) -> Vec<Range> {
    let point = |v: &Sv| match v {
        Sv::Blob(b) => Some(u64::from_be_bytes(b.as_slice().try_into().unwrap())),
        _ => None,
    };
    s.iter()
        .filter_map(|(_, data)| data.as_ref())
        .filter(|(name, _)| name == "wasmkeep_shard_ranges")
        .flat_map(|(_, rows)| rows.iter())
        .map(|r| Range {
            lo: point(&r[0]).unwrap(),
            hi: point(&r[1]),
            state: match &r[2] {
                Sv::Text(t) => State::parse(t).unwrap(),
                _ => panic!("state"),
            },
            version: 0,
            held: matches!(r[4], Sv::Integer(1)),
        })
        .collect()
}
fn one_server(w: &World, c: &Clients, context: &str) {
    // The request path for a rotating eighth of the keys (all of them at the
    // end, in `settled`), the check at every boundary.
    let turn = w.now.get() as usize;
    for key in c.keys.iter().skip(turn % 8).step_by(8) {
        let serving: Vec<u64> = (0..SHARDS)
            .filter(|n| {
                let r = mapped::key_request(&mut w.ctx(&shard(*n), true), key, KeyOp::Get).unwrap();
                parse_refusal(r.0, &r.1).is_none() && !r.1.starts_with(b"held")
            })
            .collect();
        assert!(
            serving.len() <= 1,
            "{key:?} served by {serving:?} ({context})"
        );
    }
    // Each shard's live rows and its bucket's: a takeover brings the bucket
    // back, so neither may serve a point another shard's serves.
    let both: Vec<(Vec<Range>, Vec<Range>)> = (0..SHARDS)
        .map(|n| {
            let live = node::ranges_in(&mut w.ctx(&shard(n), true)).unwrap().0;
            (live, bucket_ranges(&w.actors[&shard(n)].borrow().bucket))
        })
        .collect();
    let mut points = Vec::new();
    for (live, bucket) in &both {
        for r in live.iter().chain(bucket) {
            points.extend([r.lo, r.lo.wrapping_sub(1)]);
            if let Some(hi) = r.hi {
                points.extend([hi, hi - 1]);
            }
        }
    }
    for p in points {
        let serving: Vec<u64> = (0..SHARDS)
            .filter(|n| {
                let (live, bucket) = &both[*n as usize];
                check(live, 0, p) == Answer::Serve || check(bucket, 0, p) == Answer::Serve
            })
            .collect();
        assert!(
            serving.len() <= 1,
            "point {p:016x} served by {serving:?} ({context})"
        );
    }
}
/// At the end: every key served by exactly one shard, the shard the map
/// names, with a value the clients allow; listings cover the space once with
/// no key twice; no row is left outside a shard's served ranges, and no
/// `delta` or incoming range is left.
fn settled(w: &World, c: &Clients, context: &str) {
    let map = w.map();
    for key in &c.keys {
        let mut served = Vec::new();
        for n in 0..SHARDS {
            let r = mapped::key_request(&mut w.ctx(&shard(n), true), key, KeyOp::Get).unwrap();
            if parse_refusal(r.0, &r.1).is_none() {
                served.push((n, r));
            }
        }
        assert_eq!(
            served.len(),
            1,
            "{key:?} served by {} shards ({context})",
            served.len()
        );
        let (n, (status, body)) = &served[0];
        assert_eq!(
            map.lookup(directory::point(key)).unwrap().target,
            shard(*n),
            "the map and the shards disagree on {key:?} ({context})"
        );
        let value = match status {
            200 => Some(crate::kv::decode_entry(body).unwrap().value),
            404 => None,
            s => panic!("{s} for {key:?}"),
        };
        let known = &c.known[key];
        assert!(
            known.allows(&value),
            "{key:?} holds {value:?}, known {known:?} ({context})"
        );
    }
    let mut ranges = Vec::new();
    let mut keys = Vec::new();
    for n in 0..SHARDS {
        let mut ctx = w.ctx(&shard(n), true);
        let (_, body) = mapped::list_request(&mut ctx, b"", None, 10_000).unwrap();
        let (r, k) = crate::kv::decode_listing(&body).unwrap();
        ranges.extend(r.iter().copied());
        keys.extend(k);
        let (filter, params) = crate::kv::shard::in_ranges(&r, 1);
        let outside = ctx
            .query(
                &format!("SELECT count(*) FROM wasmkeep_shard_kv WHERE NOT {filter}"),
                &params,
            )
            .unwrap();
        assert_eq!(
            node::int(outside[0].first()),
            Some(0),
            "shard {n} keeps rows outside its ranges ({context})"
        );
        let delta = ctx
            .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
            .unwrap();
        assert_eq!(node::int(delta[0].first()), Some(0), "delta left on {n}");
        let (all, _) = node::ranges_in(&mut ctx).unwrap();
        assert!(
            all.iter().all(|r| r.state == State::Serving && !r.held),
            "shard {n} keeps {all:?} ({context})"
        );
    }
    assert!(covers_once(&ranges), "{ranges:?} ({context})");
    let n = keys.len();
    keys.sort();
    keys.dedup();
    assert_eq!(n, keys.len(), "a key listed twice ({context})");
}

/// One run: a world, the clients, and the scripted start of a change.
struct Run {
    w: World,
    c: Clients,
    trace: Vec<String>,
    /// Late calls arrive at random (off: only as a script says).
    deliver_late: bool,
}
impl Run {
    fn new(seed: u64, config: Config) -> Self {
        let w = World::new(config, seed);
        let caller = format!("default/{DRIVER}");
        let mut body = Writer::default();
        body.u64(8).bytes(b"directory");
        let r = node::serve_keeper_with(
            &mut w.ctx(KEEPER, false),
            &mut MDir { w: &w },
            &caller,
            "setup",
            &body.finish(),
        )
        .unwrap();
        assert_eq!(r.0, 200, "{}", String::from_utf8_lossy(&r.1));
        let mut c = Clients::new(seed);
        for _ in 0..60 {
            c.op(&w);
        }
        Self {
            w,
            c,
            trace: Vec::new(),
            deliver_late: true,
        }
    }
    /// Asks the shard serving the entry at `lo` for a change (P1).
    fn start(&mut self, lo: u64, kind: Kind) -> Result<String, String> {
        let map = self.w.map();
        let e = map.entries.iter().find(|e| e.lo == lo).unwrap().clone();
        let mut b = Writer::default();
        change::Ask { lo, hi: e.hi, kind }.encode(&mut b);
        let r = self.w.deliver(DRIVER, &e.target, "start", &b.finish())?;
        if r.0 == 200 {
            Ok(e.target)
        } else {
            Err(String::from_utf8_lossy(&r.1).into())
        }
    }
    /// Cancels the change `source` drives, naming it by its request.
    fn cancel(&mut self, source: &str) -> (u16, String) {
        let row = self.w.change_row(source);
        let mut b = Writer::default();
        b.u64(row.as_ref().and_then(|r| r.op).unwrap_or(0))
            .bytes(&row.map(|r| r.request).unwrap_or_default());
        match self.w.deliver(DRIVER, source, "cancel", &b.finish()) {
            Ok((s, b)) => (s, String::from_utf8_lossy(&b).into()),
            Err(e) => (0, e),
        }
    }
    /// Events until the map is quiescent (or `max`): client requests, late
    /// calls, then the next alarm; the invariant after each.
    fn go(&mut self, max: usize, clients: u64) -> bool {
        for i in 0..max {
            for _ in 0..self.c.rng.below(clients + 1) {
                let kills = self.w.f.borrow().kills;
                self.c.op(&self.w);
                // A request changes no range, unless it ended in a takeover.
                if self.w.f.borrow().kills != kills {
                    one_server(&self.w, &self.c, "after a request");
                }
            }
            let late = {
                let mut l = self.w.late.borrow_mut();
                let n = l.len() as u64;
                (n > 0 && self.deliver_late && self.c.rng.chance(0.4))
                    .then(|| l.remove(self.c.rng.below(n) as usize))
            };
            let dir_late = {
                let mut l = self.w.dir_late.borrow_mut();
                (!l.is_empty() && self.c.rng.chance(0.5)).then(|| l.remove(0))
            };
            if let Some(c) = dir_late {
                self.trace.push("late directory change".into());
                self.w.late_dir(&c);
                one_server(&self.w, &self.c, "after a late directory change");
                continue;
            }
            if let Some((from, to, op, body, sent_by)) = late {
                self.trace.push(format!("late {op} {from} -> {to}"));
                let _ = self.w.deliver_as(&sent_by, &from, &to, &op, &body);
                one_server(&self.w, &self.c, "after a late call");
                continue;
            }
            let Some((t, name)) = self.w.next_alarm() else {
                if self.w.quiescent() {
                    return true;
                }
                // A lost alarm: the next request finds the change.
                self.c.op(&self.w);
                self.w.now.set(self.w.now.get() + 1_000);
                continue;
            };
            if self.w.quiescent() && i > 0 {
                return true;
            }
            let jitter = self.c.rng.below(30);
            self.w.now.set(self.w.now.get().max(t) + jitter);
            self.trace.push(format!("alarm {name}"));
            self.w.fire(&name);
            one_server(&self.w, &self.c, &format!("after {name}'s alarm"));
        }
        self.w.quiescent()
    }
    /// Turns faults off and runs to the end; the change must end there.
    fn finish(&mut self, context: &str) {
        self.w.faults(false);
        self.w.f.borrow_mut().script = None;
        self.deliver_late = true;
        // Late calls still arrive, after the faults.
        if !self.go(20_000, 1) {
            let state: Vec<String> = (0..SHARDS)
                .map(|n| {
                    let mut c = self.w.ctx(&shard(n), true);
                    format!(
                        "shard {n}: {:?} {:?}",
                        self.w.change_row(&shard(n)),
                        node::ranges_in(&mut c).unwrap()
                    )
                })
                .collect();
            panic!(
                "not quiescent ({context}); {state:#?}; keeper busy {}; trace tail {:?}",
                self.w.keeper_busy(),
                &self.trace[self.trace.len().saturating_sub(10)..]
            );
        }
        settled(&self.w, &self.c, context);
    }
}
/// Small budgets, and pages of 3 rows or 100 bytes: a walk takes several
/// pages, `delta` often does not fit one, and a large value is a page alone.
fn small() -> Config {
    Config {
        close_budget_ms: 400,
        stall_after_ms: 5_000,
        give_up_after_ms: 60_000,
        page_rows: 3,
        page_bytes: 100,
        clean_rows: 3,
    }
}
const HALF: u64 = 1 << 63;
fn split_half(r: &mut Run) -> String {
    r.start(0, Kind::Split { at: HALF }).unwrap()
}
/// A map of two entries, shard 0 and shard 1, built by a clean split.
fn two(seed: u64) -> Run {
    let mut r = Run::new(seed, small());
    split_half(&mut r);
    assert!(r.go(5_000, 2), "the clean split did not finish");
    settled(&r.w, &r.c, "two");
    assert_eq!(r.w.map().entries.len(), 2);
    r
}

#[test]
fn a_clean_split_then_merges_back_on_either_side() {
    let mut r = two(1);
    assert_eq!(r.w.map().entries[1].target, shard(1));
    // Shard 1 gives its range back to shard 0, its left neighbour.
    r.start(
        HALF,
        Kind::Merge {
            keep: directory::Keep::Left,
        },
    )
    .unwrap();
    assert!(r.go(5_000, 2));
    settled(&r.w, &r.c, "merged left");
    assert_eq!(r.w.map().entries.len(), 1);
    assert_eq!(r.w.map().entries[0].target, shard(0));
    // Shard 1 owns nothing now and refuses everything with `moved`.
    let key = b"key1";
    let a = mapped::key_request(&mut r.w.ctx(&shard(1), true), key, KeyOp::Get).unwrap();
    assert!(matches!(
        parse_refusal(a.0, &a.1),
        Some((Answer::Moved(_), _))
    ));
    // A new split uses shard 2, never 1 again; then 0 gives everything to 2.
    split_half(&mut r);
    assert!(r.go(5_000, 2));
    assert_eq!(r.w.map().entries[1].target, shard(2));
    r.start(
        0,
        Kind::Merge {
            keep: directory::Keep::Right,
        },
    )
    .unwrap();
    assert!(r.go(5_000, 2));
    settled(&r.w, &r.c, "merged right");
    assert_eq!(r.w.map().entries.len(), 1);
    assert_eq!(r.w.map().entries[0].target, shard(2));
    assert!(r.c.acked > 30, "{}", r.c.acked);
}

/// Section 6, the copy's pace: after each page of `copying` the source's
/// row and alarm name a later time ([`page_gap`]), and a write to the half
/// it keeps, sent between two pages, is served by it; a write to the moving
/// half is served too, and reaches the target through `delta`.
#[test]
fn a_copying_source_waits_between_pages_and_serves_what_it_keeps() {
    let mut r = Run::new(5, small());
    let source = split_half(&mut r);
    let kept = (0..)
        .map(|i| format!("kept{i}").into_bytes())
        .find(|k| directory::point(k) < HALF)
        .unwrap();
    let moving = (0..)
        .map(|i| format!("moving{i}").into_bytes())
        .find(|k| directory::point(k) >= HALF)
        .unwrap();
    let put = |n: usize| KeyOp::Put {
        value: format!("v{n}").into_bytes(),
        options: PutOptions::default(),
    };
    let (mut paced, mut last) = (0, 0);
    for n in 0..5_000 {
        let Some((t, name)) = r.w.next_alarm() else {
            break;
        };
        r.w.now.set(r.w.now.get().max(t));
        let before = r.w.change_row(&source);
        r.w.fire(&name);
        one_server(&r.w, &r.c, "after an alarm");
        let after = r.w.change_row(&source);
        if name == source
            && let (Some(b), Some(a)) = (&before, &after)
            && a.step == Step::Copying
            && a.pages > b.pages
        {
            let now = r.w.now.get();
            assert!(a.retry_at >= now + PAGE_GAP_MIN_MS, "{a:?} at {now}");
            let alarm = r.w.actors[&source].borrow().alarm;
            assert!(alarm.is_some_and(|t| t > now), "{alarm:?} at {now}");
            // Between two pages: the kept half and the moving half both
            // answer.
            for key in [&kept, &moving] {
                let a = r.w.client(&source, key, put(n)).unwrap();
                assert_eq!(a.0, 200, "{}", String::from_utf8_lossy(&a.1));
            }
            last = n;
            paced += 1;
        }
        if r.w.quiescent() {
            break;
        }
    }
    assert!(paced >= 3, "{paced} paced pages");
    assert!(r.w.quiescent(), "the split did not end");
    assert_eq!(r.w.map().entries.len(), 2);
    for (key, at) in [(&kept, &source), (&moving, &r.w.map().entries[1].target)] {
        let a = r.w.client(at, key, KeyOp::Get).unwrap();
        assert_eq!(a.0, 200, "{}", String::from_utf8_lossy(&a.1));
        assert!(
            a.1.windows(format!("v{last}").len())
                .any(|w| w == format!("v{last}").as_bytes()),
            "{key:?}"
        );
    }
}

/// Section 6, the pace and `delta`: once the walk has ended, writes to the
/// moving range arrive faster than one page per gap drains them. A `delta`
/// that does not fit one page is sent without the gap, so it catches up and
/// the change fences; paced, it would never fit and the change would give
/// up after copying for nothing.
#[test]
fn a_delta_that_does_not_fit_a_page_catches_up_unpaced() {
    let mut r = Run::new(6, small());
    let source = split_half(&mut r);
    let walked = |r: &Run| {
        r.w.change_row(&source)
            .is_some_and(|c| c.step == Step::Copying && c.cursor == WALKED && c.have.is_some())
    };
    for _ in 0..2_000 {
        if walked(&r) {
            break;
        }
        let (t, name) = r.w.next_alarm().unwrap();
        r.w.now.set(r.w.now.get().max(t));
        r.w.fire(&name);
    }
    assert!(walked(&r), "the walk did not end");
    // Eight fresh keys of the moving range per millisecond (at most 20 per
    // step), from here on: a page carries three.
    let (mut last, mut fresh) = (r.w.now.get(), 0u64);
    let mut fenced = false;
    for _ in 0..150 {
        if r.w
            .change_row(&source)
            .is_none_or(|c| c.step != Step::Copying)
        {
            fenced = true;
            break;
        }
        let (t, name) = r.w.next_alarm().unwrap();
        let now = r.w.now.get().max(t);
        r.w.now.set(now);
        for _ in 0..((now - last) * 8).min(20) {
            let key = loop {
                fresh += 1;
                let k = format!("hot{fresh}").into_bytes();
                if directory::point(&k) >= HALF {
                    break k;
                }
            };
            let put = KeyOp::Put {
                value: b"x".to_vec(),
                options: PutOptions::default(),
            };
            let a = r.w.client(&source, &key, put).unwrap();
            assert_eq!(a.0, 200, "{}", String::from_utf8_lossy(&a.1));
        }
        last = now;
        r.w.fire(&name);
    }
    assert!(
        fenced,
        "never fenced: {:?}, delta {:?}",
        r.w.change_row(&source),
        r.w.ctx(&source, true)
            .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
    );
    r.finish("a delta that caught up");
}

#[test]
fn setup_shape_is_reached_through_splits() {
    let mut r = Run::new(2, small());
    for n in 2..=SHARDS {
        let (lo, at) = widest_cut(&r.w.map()).unwrap();
        r.start(lo, Kind::Split { at }).unwrap();
        assert!(r.go(5_000, 2));
        assert_eq!(r.w.map().entries.len() as u64, n);
    }
    settled(&r.w, &r.c, "setup");
    let names = Names::new("kv", "m");
    let want = shape_cuts(SHARDS).unwrap();
    for (e, n) in r.w.map().entries.iter().zip(0..) {
        let point = e.lo;
        assert_eq!(
            names.shard_number(&e.target).unwrap(),
            shape_shard(SHARDS, point).unwrap(),
            "entry {n}"
        );
    }
    assert_eq!(want.len() as u64, SHARDS - 1);
}

#[test]
fn one_change_at_a_time_and_a_late_begin_never_holds_the_lock() {
    let mut r = two(3);
    // Shard 0 starts a split; shard 1 asks too and is refused busy.
    let s0 = r.start(0, Kind::Split { at: 1 << 62 }).unwrap();
    r.w.fire(&s0);
    assert!(r.w.keeper_busy());
    r.start(
        HALF,
        Kind::Split {
            at: HALF + (1 << 62),
        },
    )
    .unwrap();
    // The first `begin` of shard 1 runs late; its retry is refused busy and
    // shard 1 forgets the change.
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut n = 0;
        move |from, _, op, _| {
            if from == "kv/m.1" && op == "begin" {
                n += 1;
                if n == 1 {
                    return Fate::Late;
                }
            }
            Fate::Deliver
        }
    }));
    r.w.fire(&shard(1));
    r.w.now.set(r.w.now.get() + 2_000);
    r.w.fire(&shard(1));
    assert!(r.w.change_row(&shard(1)).is_none(), "refused busy");
    // Shard 0's change finishes; the late `begin` then arrives at a free
    // keeper and is answered as recorded: busy, no grant.
    r.w.f.borrow_mut().script = None;
    r.w.faults(false);
    let late = r.w.late.borrow_mut().pop().unwrap();
    assert!(r.go(5_000, 1));
    let a = r.w.deliver(&late.0, &late.1, &late.2, &late.3).unwrap();
    assert_eq!(a.0, 409, "{}", String::from_utf8_lossy(&a.1));
    assert!(!r.w.keeper_busy());
    settled(&r.w, &r.c, "late begin");
}

#[test]
fn cancel_before_the_seal_and_never_after() {
    // Cancelled while copying.
    let mut r = Run::new(4, small());
    let s = split_half(&mut r);
    r.w.fire(&s);
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("cancelled while copying");
    assert_eq!(r.w.map().entries.len(), 1);
    // Cancelled before the grant: recorded, done once the keeper answers.
    let mut r = Run::new(5, small());
    let s = split_half(&mut r);
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("cancelled before the grant");
    assert_eq!(r.w.map().entries.len(), 1);
    // After the seal it is refused, and the change completes.
    let mut r = Run::new(6, small());
    let s = split_half(&mut r);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| {
        if op == "commit" {
            Fate::LostBefore
        } else {
            Fate::Deliver
        }
    }));
    for _ in 0..20 {
        r.w.now.set(r.w.now.get() + 10);
        r.w.fire(&s);
        if r.w.change_row(&s).is_some_and(|c| c.step == Step::Sealed) {
            break;
        }
    }
    assert_eq!(r.w.change_row(&s).unwrap().step, Step::Sealed);
    let (status, why) = r.cancel(&s);
    assert_eq!(status, 409, "{why}");
    r.finish("not cancelled after the seal");
    assert_eq!(r.w.map().entries.len(), 2);
}

#[test]
fn a_directory_refusal_at_commit_undoes_a_sealed_change() {
    let mut r = Run::new(7, small());
    split_half(&mut r);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut done = false;
        move |_, _, op, _| {
            if op == "commit" && !done {
                done = true;
                return Fate::BumpThenDeliver;
            }
            Fate::Deliver
        }
    }));
    r.finish_with_faults();
    let map = r.w.map();
    assert_eq!(map.entries.len(), 1, "{map:?}");
    assert_eq!(map.entries[0].target, shard(0));
    // The undone change was not committed; a new one goes through.
    split_half(&mut r);
    r.finish("after the refusal");
    assert_eq!(r.w.map().entries.len(), 2);
}
impl Run {
    /// Runs with the faults as set, then finishes without them.
    fn finish_with_faults(&mut self) {
        let _ = self.go(400, 2);
        self.finish("faults");
    }
}

#[test]
fn a_late_seal_after_a_reopening_moves_nothing() {
    for late in [true, false] {
        let mut r = Run::new(8, small());
        let s = split_half(&mut r);
        r.w.faults(true);
        // The first last page is applied and its answer lost (or it runs
        // late); every call to the target then fails until the budget runs
        // out and the source reopens in the next round.
        let reached = std::rc::Rc::new(Cell::new(false));
        r.w.f.borrow_mut().script = Some(Box::new({
            let mut seen_last = false;
            let mut blocked = 0;
            let reached = reached.clone();
            move |_, to, op, body| {
                if op == "page" && !seen_last && Page::decode(body).is_ok_and(|p| p.last > 0) {
                    seen_last = true;
                    reached.set(true);
                    return if late { Fate::Late } else { Fate::LostAfter };
                }
                if seen_last && to == "kv/m.1" && blocked < 6 {
                    blocked += 1;
                    return Fate::LostBefore;
                }
                Fate::Deliver
            }
        }));
        let mut reopened = false;
        for _ in 0..200 {
            reopened |= r.w.change_row(&s).is_some_and(|c| c.reopenings > 0);
            if r.go(1, 2) {
                break;
            }
        }
        assert!(reached.get(), "a last page was lost or late");
        assert!(reopened, "the source reopened");
        r.finish(&format!("late seal (late={late})"));
        assert_eq!(r.w.map().entries.len(), 2);
    }
}

/// Every interleaving the crash table lists, for one change: the given
/// actor killed at its `k`-th storage call or call, for every `k`, with
/// unflushed commits lost (`upload` 0) or surviving (`upload` 1).
fn sweep(kind: &str, who: &str, upload: f64) {
    let mut runs = 0;
    for k in 1.. {
        let mut r = match kind {
            // One seed for every `k`: runs differ only by the kill.
            "split" => Run::new(100, small()),
            _ => two(100),
        };
        match kind {
            "split" => drop(split_half(&mut r)),
            "merge-left" => drop(r.start(
                HALF,
                Kind::Merge {
                    keep: directory::Keep::Left,
                },
            )),
            _ => drop(r.start(
                0,
                Kind::Merge {
                    keep: directory::Keep::Right,
                },
            )),
        }
        {
            let mut f = r.w.f.borrow_mut();
            f.on = true;
            f.ops.clear();
            f.kill_at = Some((who.into(), k));
            f.p.upload = upload;
        }
        let _ = r.go(3_000, 1);
        let killed = r.w.f.borrow().kills > 0;
        r.finish(&format!("{kind}: {who} killed at {k}, upload {upload}"));
        runs += 1;
        if !killed {
            break;
        }
    }
    assert!(runs > 10, "{kind} {who}: {runs} runs");
}
#[test]
fn split_kills_of_the_source() {
    sweep("split", "kv/m.0", 0.0);
    sweep("split", "kv/m.0", 1.0);
}
#[test]
fn split_kills_of_the_target() {
    sweep("split", "kv/m.1", 0.0);
    sweep("split", "kv/m.1", 1.0);
}
#[test]
fn split_kills_of_the_keeper() {
    sweep("split", KEEPER, 0.0);
    sweep("split", KEEPER, 1.0);
}
#[test]
fn merge_kills_of_the_source() {
    sweep("merge-left", "kv/m.1", 0.0);
    sweep("merge-left", "kv/m.1", 1.0);
    sweep("merge-right", "kv/m.0", 0.0);
}
#[test]
fn merge_kills_of_the_target() {
    sweep("merge-left", "kv/m.0", 0.0);
    sweep("merge-left", "kv/m.0", 1.0);
    sweep("merge-right", "kv/m.1", 0.0);
}
#[test]
fn merge_kills_of_the_keeper() {
    sweep("merge-left", KEEPER, 0.0);
    sweep("merge-right", KEEPER, 1.0);
}

/// Seeds of random schedules: kills of any actor, lost and late calls and
/// answers, background uploads, flushes still uploading, lost alarms,
/// cancels, a foreign change of the map, splits and merges one after the
/// other. `WASMKEEP_SHARD_SEEDS` runs more.
#[test]
fn random_schedules() {
    let seeds: u64 = std::env::var("WASMKEEP_SHARD_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let (mut kills, mut outcomes) = (0, BTreeMap::<String, u64>::new());
    let (mut pages, mut drops_more, mut heard) = (0, 0, 0);
    for seed in 0..seeds {
        let mut r = Run::new(10_000 + seed, small());
        let mut rng = Rng::new(seed);
        {
            let mut f = r.w.f.borrow_mut();
            f.p = Probs {
                kill: 0.004,
                lost_before: 0.05,
                lost_after: 0.05,
                late: 0.04,
                upload: [0.0, 0.3, 1.0][(seed % 3) as usize],
                uploading: 0.03,
                alarm_lost: 0.02,
                duplicate: 0.03,
            };
        }
        // Late calls stay pending from one change into the next.
        r.w.carry_late.set(true);
        for change in 0..4 {
            // `start` itself under faults.
            r.w.faults(true);
            let map = r.w.map();
            let started = if map.entries.len() > 1 && rng.chance(0.4) {
                let i = 1 + rng.below(map.entries.len() as u64 - 1) as usize;
                let keep = if rng.chance(0.5) {
                    directory::Keep::Left
                } else {
                    directory::Keep::Right
                };
                let lo = if keep == directory::Keep::Left {
                    map.entries[i].lo
                } else {
                    map.entries[i - 1].lo
                };
                r.start(lo, Kind::Merge { keep })
            } else {
                let (lo, at) = widest_cut(&map).unwrap();
                r.start(lo, Kind::Split { at })
            };
            let merge = started.is_ok() && r.w.map().entries.len() > 1 && {
                let rows = r.w.change_row(started.as_ref().unwrap());
                matches!(rows.and_then(|c| c.kind), Some(Kind::Merge { .. }))
            };
            let Ok(source) = started else {
                r.finish(&format!("seed {seed}, change {change} not started"));
                continue;
            };
            if rng.chance(0.1) {
                r.w.f.borrow_mut().script = Some(Box::new({
                    let mut done = false;
                    move |_, _, op, _| {
                        if op == "commit" && !done {
                            done = true;
                            return Fate::BumpThenDeliver;
                        }
                        Fate::Random
                    }
                }));
            }
            let cancel_at = rng.chance(0.2).then(|| rng.below(60) as usize);
            for i in 0..300 {
                if cancel_at == Some(i) {
                    let _ = r.cancel(&source);
                }
                if r.go(1, 2) {
                    break;
                }
            }
            r.finish(&format!("seed {seed}, change {change}"));
            let (_, body) = r.w.deliver(DRIVER, &source, "status", &[]).unwrap();
            let st = ShardStatus::decode(&body).unwrap();
            let what = st.outcomes.first().map_or("none".into(), |o| {
                o.2.split(':').next().unwrap_or_default().to_owned()
            });
            *outcomes
                .entry(format!("{}{what}", if merge { "merge " } else { "" }))
                .or_default() += 1;
        }
        // The late calls still pending arrive after the last change.
        r.w.carry_late.set(false);
        r.finish(&format!("seed {seed}, late calls drained"));
        kills += r.w.f.borrow().kills;
        // No restore: no copy is ever kept, no call refused for its caller.
        assert_eq!(r.w.refused.get(), 0, "seed {seed}: kept or stale");
        heard += r.w.heard.get();
        let calls = r.w.calls.borrow();
        pages += calls.get("page").copied().unwrap_or(0);
        drops_more += calls.get("drop more").copied().unwrap_or(0);
    }
    // The schedules reach what they are for.
    let n = |k: &str| outcomes.get(k).copied().unwrap_or(0);
    assert!(pages > seeds * 20, "{pages} pages");
    assert!(drops_more > 0, "no drop left rows for a next call");
    assert!(heard > seeds * 20, "{heard} calls to a target that heard");
    assert!(kills >= seeds, "{kills} kills");
    assert!(n("done") >= seeds, "{outcomes:?}");
    assert!(n("merge done") >= seeds / 4, "{outcomes:?}");
    assert!(
        n("cancelled") + n("merge cancelled") >= seeds / 10,
        "{outcomes:?}"
    );
}

#[test]
fn a_stalled_change_is_reported_then_gives_up() {
    let config = Config {
        stall_after_ms: 1_000,
        give_up_after_ms: 5_000,
        ..small()
    };
    let mut r = Run::new(9, config);
    let s = split_half(&mut r);
    // No page of `delta` reaches the target: the copy never ends.
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, body| {
        if op == "page" && Page::decode(body).is_ok_and(|p| p.after == WALKED) {
            Fate::LostBefore
        } else {
            Fate::Deliver
        }
    }));
    let mut stalled = false;
    for _ in 0..400 {
        r.c.op(&r.w);
        let _ = r.go(1, 0);
        let (_, body) = r.w.deliver(DRIVER, &s, "status", &[]).unwrap();
        let st = ShardStatus::decode(&body).unwrap();
        stalled |= st.change.as_ref().is_some_and(|c| c.stalled);
        if st.change.is_none() {
            assert!(stalled, "reported stalled before giving up");
            assert!(st.outcomes[0].2 == "cancelled", "{:?}", st.outcomes);
            break;
        }
    }
    assert!(r.w.change_row(&s).is_none(), "gave up");
    r.finish("gave up");
    assert_eq!(r.w.map().entries.len(), 1);
}

#[test]
fn a_key_leaves_delta_only_on_the_answer_naming_its_page() {
    // After a reopening, `delta` pages flow while the next fence waits. One
    // of them runs late and lands just before the next page, which the
    // target then skips: the keys of the skipped page (written after the
    // late one was built) must stay in `delta`.
    let mut reached = 0;
    for seed in 0..12 {
        let mut r = Run::new(200 + seed, small());
        split_half(&mut r);
        r.w.faults(true);
        r.deliver_late = false;
        let phase = std::rc::Rc::new(Cell::new(0));
        r.w.f.borrow_mut().script = Some(Box::new({
            let phase = phase.clone();
            move |_, _, op, body| {
                let Some(page) = (op == "page").then(|| Page::decode(body).ok()).flatten() else {
                    return Fate::Deliver;
                };
                match phase.get() {
                    // Every last page is lost until the source reopens.
                    0 | 1 if page.last > 0 => {
                        phase.set(1);
                        Fate::LostBefore
                    }
                    1 if page.after == WALKED => {
                        phase.set(2);
                        Fate::Late
                    }
                    2 => {
                        phase.set(3);
                        Fate::LateFirst
                    }
                    _ => Fate::Deliver,
                }
            }
        }));
        for _ in 0..600 {
            r.c.op(&r.w);
            r.c.op(&r.w);
            if r.go(1, 2) {
                break;
            }
        }
        if phase.get() == 3 {
            reached += 1;
        }
        r.finish(&format!("late delta page, seed {seed}"));
    }
    assert!(reached >= 6, "the late page landed first in {reached} runs");
}

#[test]
fn a_lost_answer_ending_the_walk_still_counts_toward_giving_up() {
    // The page that ends the walk is applied and its answer lost: the source
    // learns the end from `progress`. No last page ever arrives after that.
    let config = Config {
        stall_after_ms: 1_000,
        give_up_after_ms: 5_000,
        ..small()
    };
    let mut r = Run::new(12, config);
    let s = split_half(&mut r);
    r.w.faults(true);
    r.w.f.borrow_mut().script = Some(Box::new({
        let mut lost_end = false;
        move |_, _, op, body| {
            let Some(p) = (op == "page").then(|| Page::decode(body).ok()).flatten() else {
                return Fate::Deliver;
            };
            if p.end == WALKED && p.after != WALKED && !lost_end {
                lost_end = true;
                Fate::LostAfter
            } else if p.after == WALKED {
                Fate::LostBefore
            } else {
                Fate::Deliver
            }
        }
    }));
    let mut stalled = false;
    for _ in 0..600 {
        r.c.op(&r.w);
        let _ = r.go(1, 0);
        let (_, body) = r.w.deliver(DRIVER, &s, "status", &[]).unwrap();
        let st = ShardStatus::decode(&body).unwrap();
        stalled |= st.change.as_ref().is_some_and(|c| c.stalled);
        if st.change.is_none() {
            break;
        }
    }
    assert!(stalled, "reported stalled");
    assert!(r.w.change_row(&s).is_none(), "gave up");
    r.finish("gave up after a lost end of walk");
    assert_eq!(r.w.map().entries.len(), 1);
}

#[test]
fn a_grant_never_outlives_the_row_that_asked_for_it() {
    // `start` commits `asked` while its flush is still uploading; the alarm
    // asks the keeper; the answer is lost; the source dies and comes back
    // from its bucket. The keeper must not hold a grant nobody drives.
    let mut r = Run::new(13, small());
    r.w.faults(true);
    r.w.f.borrow_mut().p.uploading = 1.0;
    let started = r.start(0, Kind::Split { at: HALF });
    assert!(started.unwrap_err().contains("still uploading"));
    let s = shard(0);
    r.w.f.borrow_mut().p.uploading = 0.0;
    r.w.f.borrow_mut().script = Some(Box::new(|_, _, op, _| {
        if op == "begin" {
            Fate::LostAfter
        } else {
            Fate::Deliver
        }
    }));
    r.w.fire(&s);
    r.w.kill(&s);
    r.finish("an orphan grant");
    assert_eq!(r.w.map().entries.len(), 2, "the change went through");
}

#[test]
fn nothing_leaves_the_source_that_the_bucket_does_not_hold() {
    // After a reopening, `delta` pages flow. A plain write of the moving
    // range goes out in one; then the source dies. Had the page left before
    // the flush, the target would keep a write the source lost.
    let mut reached = 0;
    for seed in 0..8 {
        let mut r = Run::new(300 + seed, small());
        let s = split_half(&mut r);
        r.w.faults(true);
        let reopened = std::rc::Rc::new(Cell::new(false));
        r.w.f.borrow_mut().script = Some(Box::new({
            let reopened = reopened.clone();
            move |_, _, op, body| match (op == "page").then(|| Page::decode(body).ok()).flatten() {
                Some(p) if p.last > 0 && !reopened.get() => Fate::LostBefore,
                _ => Fate::Deliver,
            }
        }));
        for _ in 0..200 {
            if r.w.change_row(&s).is_some_and(|c| c.reopenings > 0) {
                reopened.set(true);
                break;
            }
            let _ = r.go(1, 1);
        }
        if !reopened.get() {
            r.finish("no reopening");
            continue;
        }
        // A plain write of the moving range, acknowledged, not flushed.
        // One not in `delta` yet: its entry is as new as the write.
        let in_delta =
            r.w.ctx(&s, true)
                .query("SELECT key FROM wasmkeep_shard_delta", &[])
                .unwrap();
        let fresh = r.c.keys.iter().find(|k| {
            directory::point(k) >= HALF
                && !in_delta
                    .iter()
                    .any(|row| row[0] == Value::Blob((*k).clone()))
        });
        let Some(key) = fresh.cloned() else {
            r.finish("every key in delta");
            continue;
        };
        let value = format!("plain{seed}").into_bytes();
        let put = KeyOp::Put {
            value: value.clone(),
            options: PutOptions {
                durable: false,
                ..PutOptions::default()
            },
        };
        let a = r.w.client(&s, &key, put).unwrap();
        if a.0 != 200 {
            r.finish("refused");
            continue;
        }
        r.c.known
            .get_mut(&key)
            .unwrap()
            .not_yet_durable(&r.w, &s, Some(value));
        let pages = r.w.calls.borrow().get("page").copied().unwrap_or(0);
        // The source's next step, once the copy's pace allows it (section 6).
        if let Some(c) = r.w.change_row(&s) {
            r.w.now.set(r.w.now.get().max(c.retry_at));
        }
        r.w.fire(&s);
        if r.w.calls.borrow().get("page").copied().unwrap_or(0) > pages {
            reached += 1;
        }
        r.w.kill(&s);
        // Its hold is released as its next alarm would, then it serves what
        // its bucket holds: that is what stays.
        assert!(node::release_held(&mut r.w.ctx(&s, true)).unwrap());
        if let Ok((st, body)) = r.w.client(&s, &key, KeyOp::Get)
            && parse_refusal(st, &body).is_none()
        {
            let v = (st == 200).then(|| crate::kv::decode_entry(&body).unwrap().value);
            r.c.known.get_mut(&key).unwrap().read(&r.w, &s, v, &key);
        }
        r.finish(&format!("plain write in a delta page, seed {seed}"));
    }
    assert!(
        reached >= 4,
        "a delta page went after the write in {reached} runs"
    );
}

#[test]
fn a_late_cancel_never_cancels_the_next_change() {
    let mut r = Run::new(14, small());
    let s = split_half(&mut r);
    r.w.fire(&s);
    let first = r.w.change_row(&s).unwrap();
    assert!(r.go(5_000, 1));
    // The next change on the same shard: a cancel naming the first, by its
    // request or its op, is refused; one naming this change is not.
    r.start(0, Kind::Split { at: 1 << 62 }).unwrap();
    r.w.fire(&s);
    let second = r.w.change_row(&s).unwrap();
    assert!(second.op.is_some() && second.op != first.op);
    for (op, request) in [(0, first.request.clone()), (first.op.unwrap(), vec![])] {
        let mut b = Writer::default();
        b.u64(op).bytes(&request);
        let (status, body) = r.w.deliver(DRIVER, &s, "cancel", &b.finish()).unwrap();
        assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    }
    assert_eq!(r.w.change_row(&s).unwrap().step, Step::Copying);
    assert_eq!(r.cancel(&s).0, 200);
    r.finish("the second change cancelled");
    assert_eq!(r.w.map().entries.len(), 2);
}

/// Runs a split until its target holds the change in `step`; answers the
/// target, the `op` and its body.
fn target_at(r: &mut Run, s: &str, step: Step) -> (String, Vec<u8>) {
    for _ in 0..2_000 {
        let t =
            r.w.change_row(s)
                .and_then(|c| c.peer.zip(c.op))
                .filter(|(t, _)| r.w.change_row(t).is_some_and(|c| c.step == step));
        if let Some((t, op)) = t {
            let mut b = Writer::default();
            b.u64(op);
            return (t, b.finish());
        }
        assert!(!r.go(1, 0), "the change ended first");
    }
    panic!("the target never reached {step:?}");
}

#[test]
fn a_retried_done_is_answered_only_once_the_end_is_in_the_bucket() {
    // The target commits `done` while its flush is still uploading, and the
    // source retries. Had the retry answered 200 at once, the source would
    // end the change; a target restored from its bucket would then hold its
    // `change` row again and refuse every later change of the shard.
    let mut r = Run::new(16, small());
    let s = split_half(&mut r);
    let (t, op) = target_at(&mut r, &s, Step::Open);
    r.w.faults(true);
    r.w.f.borrow_mut().p.uploading = 1.0;
    let first = r.w.deliver(&s, &t, "done", &op).unwrap();
    assert_eq!(first.0, 503, "{}", String::from_utf8_lossy(&first.1));
    assert!(r.w.change_row(&t).is_none(), "committed, not in the bucket");
    let retry = r.w.deliver(&s, &t, "done", &op).unwrap();
    assert_eq!(retry.0, 503, "a retry answered before the end landed");
    r.w.f.borrow_mut().p.uploading = 0.0;
    assert_eq!(r.w.deliver(&s, &t, "done", &op).unwrap().0, 200);
    r.w.kill(&t);
    assert!(r.w.change_row(&t).is_none(), "the restored target holds it");
    // The source did not send that `done`: it has not cleaned. It deletes
    // nothing on an end it did not ask for, and the change is over.
    r.w.faults(false);
    let rows = |w: &World| w.held_by(&s).into_keys().collect::<Vec<_>>();
    let before = rows(&r.w);
    for _ in 0..100 {
        r.w.now.set(r.w.now.get() + 5_000);
        r.w.fire(&s);
    }
    assert!(r.w.change_row(&s).is_none() && r.w.map().entries.len() == 2);
    assert_eq!(rows(&r.w), before);
}

#[test]
fn a_retried_drop_is_answered_only_once_the_end_is_in_the_bucket() {
    // The same for a cancelled change: the last `drop` commits while its
    // flush is still uploading; no retry ends it before the bucket has it.
    // No incarnation said: a target told one first waits for what it heard
    // to land, and would refuse here before it dropped anything.
    let mut r = Run::new(17, small());
    r.w.no_header.set(true);
    let s = split_half(&mut r);
    let (t, op) = target_at(&mut r, &s, Step::Incoming);
    assert_eq!(r.cancel(&s).0, 200);
    r.w.faults(true);
    r.w.f.borrow_mut().p.uploading = 1.0;
    let mut refused = 0;
    for _ in 0..40 {
        let (st, body) = r.w.deliver(&s, &t, "drop", &op).unwrap();
        assert!(
            !(st == 200 && body == [0, 0, 0, 0, 0, 0, 0, 1]),
            "a drop answered ended before the end landed"
        );
        refused += u32::from(st == 503);
    }
    assert!(
        r.w.change_row(&t).is_none(),
        "ended here, not in the bucket"
    );
    assert!(refused >= 2, "the end was retried");
    r.w.f.borrow_mut().p.uploading = 0.0;
    let (st, body) = r.w.deliver(&s, &t, "drop", &op).unwrap();
    assert_eq!((st, body), (200, vec![0, 0, 0, 0, 0, 0, 0, 1]));
    r.w.kill(&t);
    assert!(r.w.change_row(&t).is_none(), "the restored target holds it");
    r.finish("a retried drop");
    assert_eq!(r.w.map().entries.len(), 1);
}

#[test]
fn a_source_names_the_target_only_when_asked_and_only_past_the_commit() {
    let mut r = Run::new(7, small());
    r.w.faults(false);
    split_half(&mut r);
    let moving = (0u64..)
        .map(|i| format!("key{i}").into_bytes())
        .find(|k| directory::point(k) >= HALF)
        .unwrap();
    let staying = (0u64..)
        .map(|i| format!("key{i}").into_bytes())
        .find(|k| directory::point(k) < HALF)
        .unwrap();
    let moved = Answer::Moved(9);
    let plain = refusal(moved).unwrap();
    let mut seen = false;
    let mut steps = Vec::new();
    for _ in 0..10_000 {
        let Some(row) = r.w.change_row(&shard(0)) else {
            break;
        };
        let p = directory::point(&moving);
        let hinted = node::refuse_in(&mut r.w.ctx(&shard(0), true), moved, p, true)
            .unwrap()
            .unwrap();
        if matches!(
            row.step,
            change::Step::Committed | change::Step::Cleaning | change::Step::Finishing
        ) {
            // Past the directory's change: the hint names the target.
            assert_eq!(
                parse_refusal(hinted.0, &hinted.1),
                Some((moved, Some(shard(1))))
            );
            seen = true;
        } else {
            assert_eq!(hinted, plain, "before the commit: no hint");
        }
        // Not asked, or a point the change does not move: the 0.15 bytes.
        let asked_not = node::refuse_in(&mut r.w.ctx(&shard(0), true), moved, p, false).unwrap();
        assert_eq!(asked_not, Some(plain.clone()));
        let elsewhere = node::refuse_in(
            &mut r.w.ctx(&shard(0), true),
            moved,
            directory::point(&staying),
            true,
        )
        .unwrap();
        assert_eq!(elsewhere, Some(plain.clone()));
        // Never a hint in a `closed`.
        let closed =
            node::refuse_in(&mut r.w.ctx(&shard(0), true), Answer::Closed(50), p, true).unwrap();
        assert_eq!(closed, refusal(Answer::Closed(50)));
        // A real request: until the source has cleaned the range, it is
        // `closed` there (no hint); a `moved` from it names the target while
        // its row knows it.
        let real =
            mapped::key_request_with(&mut r.w.ctx(&shard(0), true), &moving, KeyOp::Get, true)
                .unwrap();
        match parse_refusal(real.0, &real.1) {
            Some((Answer::Moved(_), hint)) => {
                steps.push(format!("{} moved", row.step.as_str()));
                assert_eq!(hint, Some(shard(1)), "{:?}", row.step);
            }
            Some((Answer::Closed(_), None)) => steps.push(format!("{} closed", row.step.as_str())),
            None => steps.push(format!("{} served", row.step.as_str())),
            other => panic!("{other:?}"),
        }
        let (t, name) = r.w.next_alarm().unwrap();
        r.w.now.set(r.w.now.get().max(t));
        r.w.fire(&name);
    }
    assert!(seen, "the change was never seen past its commit");
    // While it cleans, the source still holds the range `closed`: a `moved`
    // from it (with the hint) comes only once the range is gone and before
    // its change row is (`finishing`, between the alarm's steps only when
    // the flush or the last calls wait).
    steps.dedup();
    assert!(steps.contains(&"cleaning closed".to_owned()), "{steps:?}");
    // The change has ended: the source's rows no longer know the target.
    let after =
        mapped::key_request_with(&mut r.w.ctx(&shard(0), true), &moving, KeyOp::Get, true).unwrap();
    assert_eq!(parse_refusal(after.0, &after.1).map(|a| a.1), Some(None));
}

#[path = "model_restore.rs"]
mod restores;

#[path = "model_repair.rs"]
mod repairs;

#[path = "model_auto.rs"]
mod autos;

#[path = "model_incarnation.rs"]
mod restored_sources;
