//! The shard side (ADR 0049): the tables, the birth, the check of a request,
//! the change's state machine and the keeper, over seams (a database, the
//! actor's surroundings, a store of rows) so that the same code runs on a
//! node and in the module's model test.
use super::change::{self, Side};
use super::*;
use crate::{Value, params};

/// How long the source keeps a range closed before the seal, when stalled
/// changes are reported, and when a change that does not converge gives up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// The closed window's budget before the seal (ADR 0049, section 6):
    /// 5 s by default, 1 to 30 s.
    pub close_budget_ms: u64,
    /// After this long past the end of the walk, `status` says `stalled`.
    pub stall_after_ms: u64,
    /// After this long past the end of the walk, the source cancels by
    /// itself; 0 is never. While the walk runs it counts from the last
    /// page, and the next page waits up to [`change::PAGE_GAP_FACTOR`]
    /// times the page's event (at most 5 s): a value at or below about
    /// four times a page's event cancels every walk.
    pub give_up_after_ms: u64,
    /// A page's bounds: rows and bytes (one larger row travels alone).
    pub page_rows: usize,
    pub page_bytes: usize,
    /// Rows deleted per alarm (the source's cleaning) or per `drop`.
    pub clean_rows: u64,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            close_budget_ms: 5_000,
            stall_after_ms: 300_000,
            give_up_after_ms: 3_600_000,
            page_rows: change::PAGE_ROWS,
            page_bytes: change::PAGE_BYTES,
            clean_rows: change::CLEAN_ROWS,
        }
    }
}

/// An actor's database. `flush` answers `ok` once every write committed
/// before it is in the bucket; `exec_durable` is `exec` then that.
pub trait Db {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<u64, String>;
    fn exec_durable(&mut self, sql: &str, params: &[Value]) -> Result<u64, String>;
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String>;
    fn flush(&mut self) -> Result<(), String>;
}
/// An actor's own address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Me {
    pub tenant: String,
    pub class: String,
    pub name: String,
}
/// What an event of a shard or a keeper reaches besides its database.
pub trait Env: Db {
    fn now_ms(&mut self) -> u64;
    fn random(&mut self) -> [u8; 16];
    fn alarm(&mut self) -> Option<u64>;
    fn set_alarm(&mut self, at: Option<u64>);
    fn me(&self) -> Me;
    /// This actor's own incarnation, as the host says it in every
    /// event. `None`: not known.
    fn incarnation(&mut self) -> Option<String> {
        self.var("WASMKEEP_HOST_INCARNATION")
    }
    /// `POST /wasmkeep-shard/v1/<op>` to `class/name`.
    fn call(&mut self, to: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), String>;
    /// The class's configuration value `name` (`env.get`), read for the
    /// hold ([`HOLD_VAR`]). By default the host's, so a wrapper of [`Host`]
    /// sees the hold without code of its own.
    fn var(&mut self, name: &str) -> Option<String> {
        crate::env::get(name)
    }
}
/// The directory as the keeper uses it.
pub trait Dir {
    fn create(&mut self, directory: &str, target: &str) -> Result<Map, directory::Error>;
    fn entries(&mut self, directory: &str) -> Result<Map, directory::Error>;
    fn change(&mut self, directory: &str, c: &directory::Change) -> Result<Map, directory::Error>;
    /// The map, what it notes of its last change, and the incarnation that the
    /// directory runs as (`None`: its host does not say), in one answer. A
    /// directory from before the note does not know the question: `NotFound`.
    /// So do the defaults here: an implementation that leaves one out stands
    /// still, and does not pass for "no change runs" (ADR 0058).
    fn named(&mut self, _directory: &str) -> Result<(Map, Note, Option<String>), directory::Error> {
        Err(directory::not_found())
    }
    /// Notes for its last change, `op`, that it runs, or (`None`) has ended:
    /// one that code from before the note made. Repeated, the same.
    fn note(
        &mut self,
        _directory: &str,
        _op: &str,
        _open: Option<&Open>,
    ) -> Result<(), directory::Error> {
        Err(directory::not_found())
    }
    /// Takes the note of `op` out: it has ended. Repeated, nothing.
    fn settle(&mut self, _directory: &str, _op: u64) -> Result<(), directory::Error> {
        Err(directory::not_found())
    }
    /// Shuts out the change `op`, asked at version `expect`, however late it comes:
    /// whether it was made before, and the map's version now. Repeated, the same.
    fn fence(
        &mut self,
        _directory: &str,
        _op: u64,
        _expect: u64,
    ) -> Result<(bool, u64), directory::Error> {
        Err(directory::not_found())
    }
}
/// What the map notes of its last change. A missing note is not "no change".
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Note {
    /// No change of the map runs.
    #[default]
    Ended,
    /// This one does.
    Open(Open),
    /// The last one was made by code from before the note, or by another owner of
    /// the map: `op` is its number, `None` if its `name` is not one.
    Unknown { op: Option<u64>, name: String },
    /// The directory is from before the note.
    Older,
}
/// A change that the map holds and that has not ended: the range that it gave,
/// and its two shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Open {
    pub op: u64,
    pub lo: u64,
    pub hi: Option<u64>,
    pub source: String,
    pub target: String,
}
/// One row of the app, as it travels: its point, its key and what the store
/// keeps of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub point: u64,
    pub key: Vec<u8>,
    pub data: Vec<u8>,
}
/// The rows of a sharded store (ADR 0049, section 10). The key-value store
/// is the one shipped (`kv::MappedShard`).
pub trait Store {
    /// Rows with points in `[lo, hi)` after `after` (a point and a key),
    /// in `(point, key)` order: at most `max_rows` and `max_bytes`, but at
    /// least one row when there is one. The flag says whether more follow.
    #[allow(clippy::too_many_arguments, reason = "one scan's bounds")]
    fn rows_after(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
        after: Option<(u64, &[u8])>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<(Vec<Row>, bool), Error>;
    /// The key's row, expired or not.
    fn row(&self, db: &mut dyn Db, key: &[u8]) -> Result<Option<Row>, Error>;
    /// Writes `rows` and removes `absent`, inside the caller's transaction.
    fn apply(&self, db: &mut dyn Db, rows: &[Row], absent: &[Vec<u8>]) -> Result<(), Error>;
    /// Deletes up to `limit` rows of `[lo, hi)`; returns how many. A
    /// target's `drop` and `reset` call it inside a transaction that also
    /// saves what the deletion means for the copy: a custom store must not
    /// open (or commit) a transaction of its own here.
    fn delete_range(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
        limit: u64,
    ) -> Result<u64, Error>;
    /// What the last page carries besides rows (the key-value store's
    /// version counter), and what the target does with it at the seal.
    fn seal_data(&self, db: &mut dyn Db) -> Result<Vec<u8>, Error>;
    fn apply_seal(&self, db: &mut dyn Db, data: &[u8]) -> Result<(), Error>;
    /// The rows of `[lo, hi)` and their bytes, for `status` and `check`;
    /// `None` (the default) if the store does not count them.
    fn size(&self, db: &mut dyn Db, lo: u64, hi: Option<u64>) -> Result<Option<(u64, u64)>, Error> {
        let _ = (db, lo, hi);
        Ok(None)
    }
    /// The highest version of a row of `[lo, hi)`, for `check` to say
    /// which of two copies took the later write (0.19); `None` (the
    /// default) if the store has no versions, or no row there.
    fn latest(&self, db: &mut dyn Db, lo: u64, hi: Option<u64>) -> Result<Option<u64>, Error> {
        let _ = (db, lo, hi);
        Ok(None)
    }
    /// The version that a row's data carries, by which `repair` compares the
    /// copies of two shards; `None` (the default) if the store has none, and
    /// then a row counts as another if its data differ.
    fn version(&self, row: &Row) -> Option<u64> {
        let _ = row;
        None
    }
    /// What a row holds, without its version: the same value under two versions
    /// is one value. By default all of its data.
    fn content(&self, row: &Row) -> Vec<u8> {
        row.data.clone()
    }
    /// The highest version that this shard has given, of any key; `None` (the default) if
    /// the store counts none. A `repair` tells it to the shard that serves the same
    /// keys from then on, which goes on from there ([`Self::count_from`]).
    fn counted(&self, db: &mut dyn Db) -> Result<Option<u64>, Error> {
        let _ = db;
        Ok(None)
    }
    /// Gives no version up to `version` from now on: another shard has given it.
    fn count_from(&self, db: &mut dyn Db, version: u64) -> Result<(), Error> {
        let _ = (db, version);
        Ok(())
    }
    /// Whether the row's time to live has passed: it is gone, whoever keeps it.
    fn expired(&self, row: &Row, now: u64) -> bool {
        let _ = (row, now);
        false
    }
    /// The point that splits `[lo, hi)` at the middle of its bytes, for a
    /// map with a policy (ADR 0049, amendment of 2026-12-18, A3):
    /// `Some(None)` when every row is at one point; `None` (the default) if
    /// the store does not name one, and then a map cannot have a policy.
    fn middle(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
    ) -> Result<Option<Option<u64>>, Error> {
        let _ = (db, lo, hi);
        Ok(None)
    }
}

/// The configuration value that holds maps after a restore (ADR 0049,
/// section 9): map names separated by commas or spaces, or `*` for every
/// map of the class. While it names a shard's map, the shard answers
/// [`held_answer`] to requests for keys, to listings and to `start` and
/// `cancel`, and its alarm takes no step of a change and deletes nothing;
/// `status`, `inspect` (what `check` reads) and the calls of a change
/// between shards are served. Set it in the deployed configuration of the
/// shard class (`wasmkeep deploy --config`), so that every node holds the
/// map, never in one node's `--env` file.
pub const HOLD_VAR: &str = "WASMKEEP_SHARD_HOLD";
/// How often a held shard's alarm looks again, so that a change resumes
/// soon after the hold is lifted.
pub const HOLD_RECHECK_MS: u64 = 10_000;
/// Whether `value` (the hold's configuration value) names `map`.
pub fn hold_names(value: &str, map: &str) -> bool {
    value
        .split(|c: char| c == ',' || c.is_whitespace())
        .any(|m| m == "*" || m == map)
}
/// Whether this shard's map is held: [`HOLD_VAR`] names it. A keeper is
/// never held.
pub fn held_in(env: &mut impl Env) -> bool {
    let me = env.me();
    let Ok(Role::Shard { map, .. }) = Role::parse(&me.name) else {
        return false;
    };
    env.var(HOLD_VAR).is_some_and(|v| hold_names(&v, &map))
}
/// The answer of a held shard: `503`, with a text body starting `held`.
/// It is not a shard's tagged refusal, so a client of any version reports
/// it as refused and never waits it out.
pub fn held_answer() -> (u16, Vec<u8>) {
    (
        503,
        b"held: the map is held for a check after a restore\n".to_vec(),
    )
}

/// The live surroundings: the host's storage, alarm, clock, randomness and
/// calls.
#[cfg(feature = "actor")]
#[derive(Debug, Default)]
pub struct Host;
#[cfg(feature = "actor")]
impl Db for Host {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<u64, String> {
        crate::storage::exec(sql, params).map_err(|e| e.to_string())
    }
    fn exec_durable(&mut self, sql: &str, params: &[Value]) -> Result<u64, String> {
        crate::storage::exec_durable(sql, params).map_err(|e| e.to_string())
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        crate::storage::query(sql, params)
            .map(|r| r.values)
            .map_err(|e| e.to_string())
    }
    fn flush(&mut self) -> Result<(), String> {
        crate::storage::flush().map_err(|e| e.to_string())
    }
}
#[cfg(feature = "actor")]
impl Env for Host {
    fn now_ms(&mut self) -> u64 {
        crate::now_ms()
    }
    fn random(&mut self) -> [u8; 16] {
        let b = crate::wasi::random::random::get_random_bytes(16);
        let mut out = [0; 16];
        for (o, b) in out.iter_mut().zip(b) {
            *o = b;
        }
        out
    }
    fn alarm(&mut self) -> Option<u64> {
        crate::alarms::get_alarm()
    }
    fn set_alarm(&mut self, at: Option<u64>) {
        match at {
            Some(at) => crate::alarms::set_alarm(at),
            None => crate::alarms::clear_alarm(),
        }
    }
    fn me(&self) -> Me {
        let a = crate::actors::self_address();
        Me {
            tenant: a.tenant,
            class: a.class,
            name: a.name,
        }
    }
    fn call(&mut self, to: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), String> {
        wire::call(to, "POST", format!("{PREFIX}{op}"), vec![], body).map(|r| (r.status, r.body))
    }
}
/// The live directory, through its client.
#[derive(Debug, Default)]
pub struct HostDir;
impl Dir for HostDir {
    fn create(&mut self, directory: &str, target: &str) -> Result<Map, directory::Error> {
        directory::Client::new(directory).create(target, &[])
    }
    fn entries(&mut self, directory: &str) -> Result<Map, directory::Error> {
        directory::Client::new(directory).entries()
    }
    fn change(&mut self, directory: &str, c: &directory::Change) -> Result<Map, directory::Error> {
        directory::Client::new(directory).change(c)
    }
    fn named(&mut self, directory: &str) -> Result<(Map, Note, Option<String>), directory::Error> {
        let n = directory::Client::new(directory).named()?;
        Ok((n.map, Note::of(n.note), n.incarnation))
    }
    fn note(
        &mut self,
        directory: &str,
        op: &str,
        open: Option<&Open>,
    ) -> Result<(), directory::Error> {
        let open = open.map(Open::at_the_directory);
        directory::Client::new(directory).note(op, open.as_ref())
    }
    fn settle(&mut self, directory: &str, op: u64) -> Result<(), directory::Error> {
        directory::Client::new(directory).settle(&op.to_string())
    }
    fn fence(
        &mut self,
        directory: &str,
        op: u64,
        expect: u64,
    ) -> Result<(bool, u64), directory::Error> {
        directory::Client::new(directory).fence(&op.to_string(), expect)
    }
}
impl Open {
    /// As the directory keeps it, whose op ids are texts.
    pub(crate) fn at_the_directory(&self) -> directory::Open {
        directory::Open {
            op: self.op.to_string(),
            lo: self.lo,
            hi: self.hi,
            source: self.source.clone(),
            target: self.target.clone(),
        }
    }
}
impl Note {
    /// The directory's note, with the op as a keeper counts it. Another owner's
    /// ids may be any text: a change of such a one is not known here, running
    /// or not, and never one that has ended.
    pub(crate) fn of(note: directory::Note) -> Self {
        let number = |op: &str| op.parse::<u64>().ok().filter(|n| n.to_string() == op);
        match note {
            directory::Note::Ended => Self::Ended,
            directory::Note::Unknown { op } => Self::Unknown {
                op: number(&op),
                name: op,
            },
            directory::Note::Open(o) => match number(&o.op) {
                None => Self::Unknown {
                    op: None,
                    name: o.op,
                },
                Some(op) => Self::Open(Open {
                    op,
                    lo: o.lo,
                    hi: o.hi,
                    source: o.source,
                    target: o.target,
                }),
            },
        }
    }
}

pub(crate) fn sql(e: String) -> Error {
    Error::Storage(e)
}
pub(crate) fn corrupt() -> Error {
    Error::Storage("invalid shard state".into())
}
/// Runs `f` in one transaction, committed durably if asked.
pub(crate) fn transaction<T>(
    db: &mut dyn Db,
    durable: bool,
    f: impl FnOnce(&mut dyn Db) -> Result<T, Error>,
) -> Result<T, Error> {
    db.exec("BEGIN", &[]).map_err(sql)?;
    let result = f(db).and_then(|t| {
        if durable {
            db.exec_durable("COMMIT", &[])
        } else {
            db.exec("COMMIT", &[])
        }
        .map_err(sql)?;
        Ok(t)
    });
    if result.is_err() {
        let _ = db.exec("ROLLBACK", &[]);
    }
    result
}
/// `storage.flush`: `Ok(true)` once in the bucket, `Ok(false)` while still
/// uploading (the caller sets its alarm to now + 50 ms and stops).
pub(crate) fn flush(db: &mut dyn Db) -> Result<bool, Error> {
    match db.flush() {
        Ok(()) => Ok(true),
        Err(e) if e.contains("still uploading") => Ok(false),
        Err(e) => Err(Error::Storage(e)),
    }
}
pub(crate) fn int(v: Option<&Value>) -> Option<u64> {
    v.and_then(Value::as_i64)
        .and_then(|v| u64::try_from(v).ok())
}
pub(crate) fn i(v: u64) -> Value {
    Value::Integer(i64::try_from(v).unwrap_or(i64::MAX))
}
pub(crate) fn blob(v: Option<&Value>) -> Option<Vec<u8>> {
    match v {
        Some(Value::Blob(b)) => Some(b.clone()),
        _ => None,
    }
}
pub(crate) fn text(v: Option<&Value>) -> Option<String> {
    match v {
        Some(Value::Text(s)) => Some(s.clone()),
        _ => None,
    }
}
pub(crate) fn pt(p: u64) -> Value {
    Value::Blob(p.to_be_bytes().to_vec())
}
pub(crate) fn opt_pt(p: Option<u64>) -> Value {
    p.map_or(Value::Null, pt)
}
pub(crate) fn point_of(v: Option<&Value>) -> Result<u64, Error> {
    Ok(u64::from_be_bytes(
        blob(v)
            .ok_or_else(corrupt)?
            .try_into()
            .map_err(|_| corrupt())?,
    ))
}
pub(crate) fn opt_point_of(v: Option<&Value>) -> Result<Option<u64>, Error> {
    match v {
        None | Some(Value::Null) => Ok(None),
        v => point_of(v).map(Some),
    }
}

/// A shard's tables, in the form `wasmkeep_schema` names.
pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
    name: "shard",
    version: 1,
    tables: &[
        crate::schema::Table {
            name: "wasmkeep_shard_ranges",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_ranges (lo BLOB PRIMARY KEY CHECK (length(lo) = 8), hi BLOB CHECK (hi IS NULL OR length(hi) = 8), state TEXT NOT NULL, version INTEGER NOT NULL, held INTEGER NOT NULL DEFAULT 0)",
            columns: &[
                ("lo", "BLOB"),
                ("hi", "BLOB"),
                ("state", "TEXT"),
                ("version", "INTEGER"),
                ("held", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_change",
            ddl: change::CHANGE_TABLE,
            columns: &[
                ("id", "INTEGER"),
                ("role", "TEXT"),
                ("op", "INTEGER"),
                ("request", "BLOB"),
                ("kind", "TEXT"),
                ("entry", "BLOB"),
                ("at", "BLOB"),
                ("keep", "TEXT"),
                ("lo", "BLOB"),
                ("hi", "BLOB"),
                ("peer", "TEXT"),
                ("step", "TEXT"),
                ("round", "INTEGER"),
                ("have", "INTEGER"),
                ("cursor", "BLOB"),
                ("last_id", "BLOB"),
                ("sealed", "INTEGER"),
                ("walked", "INTEGER"),
                ("closed_at", "INTEGER"),
                ("fence_after", "INTEGER"),
                ("fence_wait", "INTEGER"),
                ("retry_at", "INTEGER"),
                ("backoff", "INTEGER"),
                ("version", "INTEGER"),
                ("cancel", "INTEGER"),
                ("reopenings", "INTEGER"),
                ("pages", "INTEGER"),
                ("started", "INTEGER"),
                ("closed_ms", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_delta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_delta (key BLOB PRIMARY KEY)",
            columns: &[("key", "BLOB")],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_meta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_meta (id INTEGER PRIMARY KEY CHECK (id = 1), born INTEGER NOT NULL, version INTEGER NOT NULL, seen INTEGER NOT NULL DEFAULT 0, ended INTEGER NOT NULL DEFAULT 0, asks INTEGER NOT NULL DEFAULT 0)",
            columns: &[
                ("id", "INTEGER"),
                ("born", "INTEGER"),
                ("version", "INTEGER"),
                ("seen", "INTEGER"),
                ("ended", "INTEGER"),
                ("asks", "INTEGER"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_shard_outcome",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_outcome (request BLOB PRIMARY KEY, op INTEGER, result TEXT NOT NULL, at INTEGER NOT NULL)",
            columns: &[
                ("request", "BLOB"),
                ("op", "INTEGER"),
                ("result", "TEXT"),
                ("at", "INTEGER"),
            ],
        },
    ],
};

/// Creates the tables, then writes the shard's first state if it has none:
/// shard `0` owns `[0, 2^64)`, serving, at map version 1; any other shard
/// owns nothing. The `born` row is written in the same transaction, so a
/// later run (a new component version) never writes it again. Call from
/// `on_init`. Fails when the tables are in a form this SDK does not read
/// (`wasmkeep_schema`).
pub fn init_with(env: &mut impl Env) -> Result<(), Error> {
    crate::schema::ensure(&mut crate::schema::ShardDb(env), &PATTERN).map_err(sql)?;
    for t in PATTERN.tables {
        env.exec(t.ddl, &[]).map_err(sql)?;
    }
    super::life::init(env)?;
    let me = env.me();
    if matches!(Role::parse(&me.name)?, Role::Shard { .. }) {
        super::auto::init(env)?;
    }
    let number = match Role::parse(&me.name)? {
        Role::Shard { number, .. } => Some(number),
        Role::Keeper { .. } => {
            super::keeper::init(env)?;
            // A3's wake rule at `init` too: a policy left `on` across a
            // rollback finds its alarm set at the first run after.
            super::auto::wake(env)?;
            None
        }
    };
    let now = env.now_ms();
    // Born closed: it asks the keeper in its first event. In `on-init` a host
    // does not say yet who the actor is.
    let (state, version) = ("closed", 0);
    transaction(env, false, |db| {
        let first = number == Some(0);
        let born = db
            .exec(
                "INSERT OR IGNORE INTO wasmkeep_shard_meta (id, born, version) VALUES (1, ?1, ?2)",
                &params![i64::try_from(now).unwrap_or(i64::MAX), i64::from(first)],
            )
            .map_err(sql)?;
        if born == 1 && first {
            db.exec(
                "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, NULL, ?2, ?3)",
                &[pt(0), Value::Text(state.into()), i(version)],
            )
            .map_err(sql)?;
        }
        Ok(())
    })
}
/// [`init_with`] on the host.
#[cfg(feature = "actor")]
pub fn init() -> Result<(), Error> {
    init_with(&mut Host)
}

/// The shard's ranges and map version, from its database.
pub fn ranges_in(db: &mut dyn Db) -> Result<(Vec<Range>, u64), Error> {
    let ranges = ranges_alone(db)?;
    let meta = db
        .query("SELECT version FROM wasmkeep_shard_meta WHERE id = 1", &[])
        .map_err(sql)?;
    let version = int(meta.first().and_then(|r| r.first())).ok_or_else(corrupt)?;
    Ok((ranges, version))
}
/// [`ranges_in`], without the map's version.
pub(crate) fn ranges_alone(db: &mut dyn Db) -> Result<Vec<Range>, Error> {
    let rows = db
        .query(
            "SELECT lo, hi, state, version, held FROM wasmkeep_shard_ranges ORDER BY lo",
            &[],
        )
        .map_err(sql)?;
    let mut ranges = Vec::new();
    for r in &rows {
        ranges.push(Range {
            lo: point_of(r.first())?,
            hi: opt_point_of(r.get(1))?,
            state: text(r.get(2))
                .as_deref()
                .and_then(State::parse)
                .ok_or_else(corrupt)?,
            version: int(r.get(3)).ok_or_else(corrupt)?,
            held: int(r.get(4)).ok_or_else(corrupt)? != 0,
        });
    }
    Ok(ranges)
}
/// The map version of the range that serves `point` now (sent as
/// [`VERSION_HEADER`]), or `None` when this shard does not serve it (a
/// refusal, or the hold).
pub fn served_version_in(env: &mut impl Env, point: u64) -> Result<Option<u64>, Error> {
    if held_in(env) {
        return Ok(None);
    }
    let Ok((ranges, version)) = super::life::settled(env) else {
        return Ok(None);
    };
    Ok(match check(&ranges, version, point) {
        Answer::Serve => ranges.iter().find(|r| r.contains(point)).map(|r| r.version),
        _ => None,
    })
}
/// [`ranges_in`] on the host.
#[cfg(feature = "actor")]
pub fn ranges() -> Result<(Vec<Range>, u64), Error> {
    ranges_in(&mut Host)
}
/// The check for one key's point, read from the database now: call it in
/// the event that serves the request, before reading or writing the key. A
/// shard that was put back by a restore finds that out here, and asks the map
/// what it may serve (ADR 0058).
///
/// # Errors
/// It cannot be known yet whether this shard may serve anything: answer `503`,
/// the client asks again.
pub fn admit_in(env: &mut impl Env, point: u64) -> Result<Answer, Error> {
    let (ranges, version) = super::life::settled(env)?;
    Ok(check(&ranges, version, point))
}
/// [`admit_in`] on the host.
#[cfg(feature = "actor")]
pub fn admit(point: u64) -> Result<Answer, Error> {
    admit_in(&mut Host, point)
}
/// The ranges this shard serves now, for a listing (a held range is not
/// served).
///
/// # Errors
/// As [`admit_in`]: answer `503`, never an empty listing.
pub fn serving_in(env: &mut impl Env) -> Result<Vec<(u64, Option<u64>)>, Error> {
    Ok(super::life::settled(env)?
        .0
        .into_iter()
        .filter(|r| r.state == State::Serving && !r.held)
        .map(|r| (r.lo, r.hi))
        .collect())
}
/// [`serving_in`] on the host.
#[cfg(feature = "actor")]
pub fn serving() -> Result<Vec<(u64, Option<u64>)>, Error> {
    serving_in(&mut Host)
}
/// The refusal to send for an answer, if it is one: `(status, body)`.
pub fn refuse(answer: Answer) -> Option<(u16, Vec<u8>)> {
    refusal(answer)
}
/// [`refuse`], for a request that asked for the hint
/// ([`HINT_HEADER`](super::HINT_HEADER)): a `409 moved` then names the
/// shard the range went to when this shard's own rows know it (its change
/// as the source, past the directory's change), and is the same as
/// [`refuse`]'s otherwise.
pub fn refuse_in(
    db: &mut dyn Db,
    answer: Answer,
    point: u64,
    hint: bool,
) -> Result<Option<(u16, Vec<u8>)>, Error> {
    let to = match answer {
        Answer::Moved(_) if hint => moved_to(db, point)?,
        _ => None,
    };
    Ok(super::refusal_with(answer, to.as_deref()))
}
/// The shard a point went to, if this shard's change moved it: the
/// source's row, once the directory names the target.
fn moved_to(db: &mut dyn Db, point: u64) -> Result<Option<String>, Error> {
    let rows = db
        .query(
            "SELECT lo, hi, peer FROM wasmkeep_shard_change WHERE id = 1 AND role = 'source' AND peer IS NOT NULL AND step IN ('committed', 'cleaning', 'finishing')",
            &[],
        )
        .map_err(sql)?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    let lo = point_of(r.first())?;
    let hi = opt_point_of(r.get(1))?;
    Ok((lo <= point && hi.is_none_or(|hi| point < hi))
        .then(|| text(r.get(2)))
        .flatten())
}
/// Whether a write of a key at `point` must also record the key in
/// `delta`: a change is copying a range that holds it. Read in the write's
/// own transaction.
pub fn delta_needed(db: &mut dyn Db, point: u64) -> Result<bool, Error> {
    let rows = db
        .query(
            "SELECT lo, hi FROM wasmkeep_shard_change WHERE id = 1 AND role = 'source' AND step = 'copying'",
            &[],
        )
        .map_err(sql)?;
    let Some(r) = rows.first() else {
        return Ok(false);
    };
    let lo = point_of(r.first())?;
    let hi = opt_point_of(r.get(1))?;
    Ok(lo <= point && hi.is_none_or(|hi| point < hi))
}
/// Records `key` in `delta`, inside the write's transaction.
pub fn record_delta(db: &mut dyn Db, key: &[u8]) -> Result<(), Error> {
    db.exec(
        "INSERT OR IGNORE INTO wasmkeep_shard_delta (key) VALUES (?1)",
        &[Value::Blob(key.to_vec())],
    )
    .map_err(sql)?;
    Ok(())
}
/// The rule for a lost alarm (ADR 0049, section 3): a request that finds a
/// change this shard drives and no alarm pending sets the alarm to now.
pub fn wake_if_lost(env: &mut impl Env) -> Result<(), Error> {
    if env.alarm().is_some() {
        return Ok(());
    }
    if let Some(row) = change::load(env)?
        && row.side == Side::Source
    {
        let now = env.now_ms();
        env.set_alarm(Some(now));
    }
    Ok(())
}
/// The change's part of the alarm: takes the steps that are due and returns
/// when it wants the alarm next. The caller sets the alarm once, to the
/// earliest of this and its own uses (the store's expiry).
pub fn on_alarm_with<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
) -> Result<Option<u64>, Error> {
    super::life::present(env)?;
    if !super::life::rejoin(env)? {
        return Ok(Some(env.now_ms().saturating_add(1_000)));
    }
    if env.incarnation().is_some()
        && let Some(at) = change::partner(env)?
    {
        return Ok(Some(at));
    }
    change::drive(env, store, config)
}
/// The shard's protocol calls that are not a store's: `start`, `cancel` and
/// `status` (from an operator or the app) and `page`, `progress`, `open`,
/// `drop`, `done` (from the source of a change). `caller` is the host's
/// `x-wasmkeep-caller`. `None` if `op` is not one of them.
#[deprecated(
    since = "0.18.0",
    note = "a target called through it keeps no copy after a restore of its source: use `serve_from`"
)]
pub fn serve_with<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    caller: &str,
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    let none = Incarnations::default();
    serve_from(env, store, config, caller, &none, op, body)
}
/// The shard's protocol calls that are not a store's: `start`, `cancel` and
/// `status` (from an operator or the app) and `page`, `progress`, `open`,
/// `drop`, `done` (from the source of a change). `caller` is the host's
/// `x-wasmkeep-caller`, `incarnations` what it says of the caller's
/// (`x-wasmkeep-caller-incarnation`, [`Incarnations::of_caller`]). `None`
/// if `op` is not one of them.
///
/// Without the incarnation a target cannot tell a source put back by `actor restore`
/// from the one that began its copy, and deletes at the word of either.
pub fn serve_from<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    caller: &str,
    incarnations: &Incarnations,
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    // Asked by a keeper that is being set up, before this shard asks anything of
    // that keeper itself.
    if op == "lived" {
        return Some(match super::life::lived(env) {
            Ok(yes) => (200, u64::from(yes).to_be_bytes().to_vec()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        });
    }
    match super::life::present(env).and_then(|()| super::life::rejoin(env)) {
        Ok(true) => {}
        // Not known yet whom the map names, or the keeper itself is asking, which
        // cannot be asked back: its ranges stay closed, and it asks by itself.
        Ok(false) => {
            let soon = env.now_ms().saturating_add(1_000);
            if env.alarm().is_none_or(|at| at > soon) {
                env.set_alarm(Some(soon));
            }
        }
        Err(e) => return Some((503, format!("{e}\n").into_bytes())),
    }
    if matches!(op, "beside" | "have") {
        let r = if op == "beside" {
            super::newer::beside(env, store, body)
        } else {
            super::newer::have(env, store, body)
        };
        return Some(r.unwrap_or_else(|e| (500, format!("{e}\n").into_bytes())));
    }
    let r = change::serve(env, store, config, (caller, incarnations), op, body);
    // A target looks after its change if its source falls silent.
    if env.incarnation().is_some() {
        let soon = env.now_ms().saturating_add(60_000);
        let target = change::load(env).ok().flatten();
        let target = target.is_some_and(|c| c.side == change::Side::Target);
        if target && env.alarm().is_none_or(|at| at > soon) {
            env.set_alarm(Some(soon));
        }
    }
    r
}
/// The keeper's calls (`setup`, `begin`, `commit`, `end`, `status`), from an
/// actor of the map whose name is the map's. `None` if `op` is not one.
pub fn serve_keeper_with<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    caller: &str,
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    serve_keeper_from(env, dir, caller, &Incarnations::default(), op, body)
}
/// [`serve_keeper_with`], with what the host said of the caller: by it the
/// keeper knows a source that was put back since its change was granted (ADR
/// 0058). Without it a change whose source was put back waits for a repair.
pub fn serve_keeper_from<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    caller: &str,
    from: &Incarnations,
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    if let Err(e) = super::life::present(env) {
        return Some((503, format!("{e}\n").into_bytes()));
    }
    super::keeper::serve(env, dir, (caller, from), op, body)
}
/// The keeper's alarm: its policy's reading and decision (ADR 0049,
/// amendment of 2026-12-18). Returns when it wants the alarm next.
pub fn keeper_alarm_with<E: Env, D: Dir>(
    env: &mut E,
    dir: &mut D,
    config: &Config,
) -> Result<Option<u64>, Error> {
    // As in every event. Put back, it remembers a policy and a map of another
    // time: it is not confirmed, as with a directory that was put back, and
    // looks again until a repair has said so. A node that does not say who it
    // is may be upgraded meanwhile.
    let known = super::life::present(env).is_ok() && super::keeper::trusted(env, dir)?;
    if !known {
        let again = env.now_ms().saturating_add(60_000);
        return Ok(super::auto::is_on(env)?.then_some(again));
    }
    super::auto::alarm(env, dir, config)
}
/// [`serve_keeper_with`] on the host.
#[cfg(feature = "actor")]
pub fn serve_keeper(caller: &str, op: &str, body: &[u8]) -> Option<(u16, Vec<u8>)> {
    serve_keeper_with(&mut Host, &mut HostDir, caller, op, body)
}

/// Merges adjacent `serving` rows that are not held into one, inside the
/// caller's transaction, so a shard's served space is one row per entry.
pub(crate) fn coalesce(db: &mut dyn Db) -> Result<(), Error> {
    let (ranges, _) = ranges_in(db)?;
    let mut k = 0;
    let mut rs = ranges;
    while k + 1 < rs.len() {
        let (a, b) = (&rs[k], &rs[k + 1]);
        if a.state == State::Serving
            && b.state == State::Serving
            && !a.held
            && !b.held
            && a.hi == Some(b.lo)
        {
            let version = a.version.max(b.version);
            db.exec(
                "DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1",
                &[pt(b.lo)],
            )
            .map_err(sql)?;
            db.exec(
                "UPDATE wasmkeep_shard_ranges SET hi = ?1, version = ?2 WHERE lo = ?3",
                &[opt_pt(b.hi), i(version), pt(a.lo)],
            )
            .map_err(sql)?;
            rs[k].hi = b.hi;
            rs[k].version = version;
            rs.remove(k + 1);
        } else {
            k += 1;
        }
    }
    Ok(())
}
