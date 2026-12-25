//! The key-value store on a map (ADR 0049, section 8): the shard class, its
//! store of rows for a change, and its requests, over the shard module's
//! seams so the module's model test runs this code.
use super::*;
use crate::shard::node::{
    self, Config, Db, Env, Host, Row, Store, blob, i, int, opt_pt, point_of, pt, sql, transaction,
};

/// The shard class of a key-value store on a map (ADR 0049):
/// `wasmkeep_sdk::export!(MappedShard)`. The map's shards and its keeper
/// are actors of this one class. It answers only other actors, serves a key
/// only from a range its own database says it serves, and uses the alarm
/// for the change it drives and to delete expired keys of the ranges it
/// serves.
#[derive(Debug)]
pub struct MappedShard;

impl crate::Actor for MappedShard {
    fn on_init() -> Result<(), String> {
        mapped::init().map_err(|e| e.to_string())
    }

    fn on_alarm() -> Result<(), String> {
        mapped::on_alarm().map_err(|e| e.to_string())
    }
}

impl http::Guest for MappedShard {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        mapped::handle(request, out);
    }
}

const KV: &str = "wasmkeep_shard_kv";
/// A range's rows, `point >= ?1 AND point < ?2` (no upper bound when `?2`
/// is null), as terms no index can serve (`+point`): the sizes scan the
/// table's own b-tree.
const RANGE: &str = "+point >= ?1 AND (?2 IS NULL OR +point < ?2)";
// The sizes the policy reads at every interval (ADR 0049) scan the
// table's own b-tree: through the `(point, key)`
// index each row is a lookup in the table, which reads the rows' overflow
// pages, where the scan reads only the lengths. `NOT INDEXED` alone is not
// enough (the planner still searches the index on this WITHOUT ROWID
// table); the `+point` terms are, and the test checks the plan.
/// A range's rows and bytes.
fn size_sql() -> String {
    format!(
        "SELECT count(*), coalesce(sum(length(key) + length(value)), 0) FROM {KV} NOT INDEXED WHERE {RANGE}"
    )
}
/// A range's first and last points and its bytes.
fn middle_sum_sql() -> String {
    format!(
        "SELECT min(point), max(point), coalesce(sum(length(key) + length(value)), 0) FROM {KV} NOT INDEXED WHERE {RANGE}"
    )
}
/// The first point at which a range's bytes up to it reach half of `?3`.
fn middle_half_sql() -> String {
    // The scan is materialized first: grouped by `point`, the planner would
    // otherwise walk the `(point, key)` index for its order.
    format!(
        "WITH r AS MATERIALIZED (SELECT point, length(key) + length(value) AS n FROM {KV} NOT INDEXED WHERE {RANGE}) \
         SELECT point FROM (SELECT point, sum(b) OVER (ORDER BY point ROWS UNBOUNDED PRECEDING) AS c \
         FROM (SELECT point, sum(n) AS b FROM r GROUP BY point)) \
         WHERE c * 2 >= ?3 ORDER BY point LIMIT 1"
    )
}
/// The largest value a mapped shard stores: the call's 16 MiB cap less room
/// for a page's framing, so that any row can move as a page of its own.
pub const MAX_MAPPED_VALUE: usize = MAX_BODY - 64 * 1024;

/// The key-value store's rows, as a change moves them: the value, its
/// version and its expiry travel with the key.
#[derive(Debug, Clone, Copy, Default)]
pub struct KvStore;

fn encode_data(value: &[u8], version: u64, expires_at: Option<u64>) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(version).u64(expires_at.unwrap_or(0)).bytes(value);
    w.finish()
}
fn decode_data(data: &[u8]) -> Result<(Vec<u8>, u64, Option<u64>), crate::shard::Error> {
    let mut r = Reader::new(data);
    let bad = || crate::shard::Error::Invalid("a malformed row".into());
    let version = r.u64().ok_or_else(bad)?;
    let expires = r.u64().ok_or_else(bad)?;
    let value = r.bytes().ok_or_else(bad)?.to_vec();
    // A row travels in a page: a later version's fields after it are
    // ignored (ADR 0049, section 10).
    Ok((value, version, (expires != 0).then_some(expires)))
}
fn row_of(r: &[Value], point: u64, key: Vec<u8>) -> Result<Row, crate::shard::Error> {
    let value = blob(r.first()).unwrap_or_default();
    let version = int(r.get(1)).ok_or_else(node::corrupt)?;
    let expires = int(r.get(2));
    Ok(Row {
        point,
        key,
        data: encode_data(&value, version, expires),
    })
}

impl Store for KvStore {
    fn rows_after(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
        after: Option<(u64, &[u8])>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<(Vec<Row>, bool), crate::shard::Error> {
        let (ap, ak) = match after {
            Some((p, k)) => (pt(p), Value::Blob(k.to_vec())),
            None => (Value::Null, Value::Null),
        };
        let filter = format!(
            "FROM {KV} WHERE point >= ?1 AND (?2 IS NULL OR point < ?2)
             AND (?3 IS NULL OR point > ?3 OR (point = ?3 AND key > ?4))
             ORDER BY point, key LIMIT ?5"
        );
        let sizes = db
            .query(
                &format!("SELECT length(key) + length(value) {filter}"),
                &[
                    pt(lo),
                    opt_pt(hi),
                    ap.clone(),
                    ak.clone(),
                    i(max_rows as u64 + 1),
                ],
            )
            .map_err(sql)?;
        let (mut count, mut size) = (0usize, 0usize);
        for r in &sizes {
            let n = usize::try_from(int(r.first()).unwrap_or(0)).unwrap_or(usize::MAX);
            if count > 0 && (count == max_rows || size.saturating_add(n) > max_bytes) {
                break;
            }
            count += 1;
            size = size.saturating_add(n);
        }
        let more = count < sizes.len();
        let rows = db
            .query(
                &format!("SELECT value, version, expires_at, point, key {filter}"),
                &[pt(lo), opt_pt(hi), ap, ak, i(count as u64)],
            )
            .map_err(sql)?;
        let mut out = Vec::new();
        for r in &rows {
            let point = node::point_of(r.get(3))?;
            let key = blob(r.get(4)).ok_or_else(node::corrupt)?;
            out.push(row_of(r, point, key)?);
        }
        Ok((out, more))
    }

    fn version(&self, row: &Row) -> Option<u64> {
        decode_data(&row.data).ok().map(|d| d.1)
    }

    fn content(&self, row: &Row) -> Vec<u8> {
        decode_data(&row.data)
            .map(|(value, _, expires)| encode_data(&value, 0, expires))
            .unwrap_or_default()
    }

    fn counted(&self, db: &mut dyn Db) -> Result<Option<u64>, crate::shard::Error> {
        seq(db).map(Some)
    }

    fn count_from(&self, db: &mut dyn Db, version: u64) -> Result<(), crate::shard::Error> {
        if seq(db)? < version {
            at_least(db, version)?;
        }
        Ok(())
    }

    fn expired(&self, row: &Row, now: u64) -> bool {
        decode_data(&row.data).is_ok_and(|d| d.2.is_some_and(|at| at <= now))
    }

    fn row(&self, db: &mut dyn Db, key: &[u8]) -> Result<Option<Row>, crate::shard::Error> {
        let rows = db
            .query(
                &format!("SELECT value, version, expires_at, point FROM {KV} WHERE key = ?1"),
                &[Value::Blob(key.to_vec())],
            )
            .map_err(sql)?;
        rows.first()
            .map(|r| row_of(r, node::point_of(r.get(3))?, key.to_vec()))
            .transpose()
    }

    fn apply(
        &self,
        db: &mut dyn Db,
        rows: &[Row],
        absent: &[Vec<u8>],
    ) -> Result<(), crate::shard::Error> {
        for r in rows {
            if directory::point(&r.key) != r.point {
                return Err(crate::shard::Error::Invalid(
                    "a row with another point".into(),
                ));
            }
            let (value, version, expires) = decode_data(&r.data)?;
            db.exec(
                &format!(
                    "INSERT OR REPLACE INTO {KV} (key, point, value, version, expires_at) VALUES (?1, ?2, ?3, ?4, ?5)"
                ),
                &[
                    Value::Blob(r.key.clone()),
                    pt(r.point),
                    Value::Blob(value),
                    i(version),
                    expires.map_or(Value::Null, i),
                ],
            )
            .map_err(sql)?;
        }
        for k in absent {
            db.exec(
                &format!("DELETE FROM {KV} WHERE key = ?1"),
                &[Value::Blob(k.clone())],
            )
            .map_err(sql)?;
        }
        Ok(())
    }

    fn delete_range(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
        limit: u64,
    ) -> Result<u64, crate::shard::Error> {
        db.exec(
            &format!(
                "DELETE FROM {KV} WHERE key IN (SELECT key FROM {KV} WHERE point >= ?1 AND (?2 IS NULL OR point < ?2) LIMIT ?3)"
            ),
            &[pt(lo), opt_pt(hi), i(limit)],
        )
        .map_err(sql)
    }

    fn size(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
    ) -> Result<Option<(u64, u64)>, crate::shard::Error> {
        let rows = db.query(&size_sql(), &[pt(lo), opt_pt(hi)]).map_err(sql)?;
        let r = rows.first();
        Ok(Some((
            int(r.and_then(|r| r.first())).unwrap_or(0),
            int(r.and_then(|r| r.get(1))).unwrap_or(0),
        )))
    }

    fn latest(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
    ) -> Result<Option<u64>, crate::shard::Error> {
        let rows = db
            .query(
                &format!("SELECT max(version) FROM {KV} NOT INDEXED WHERE {RANGE}"),
                &[pt(lo), opt_pt(hi)],
            )
            .map_err(sql)?;
        Ok(int(rows.first().and_then(|r| r.first())))
    }

    fn middle(
        &self,
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
    ) -> Result<Option<Option<u64>>, crate::shard::Error> {
        let rows = db
            .query(&middle_sum_sql(), &[pt(lo), opt_pt(hi)])
            .map_err(sql)?;
        let r = rows.first();
        let (Some(first), Some(last)) = (
            r.and_then(|r| r.first())
                .filter(|v| !matches!(v, Value::Null)),
            r.and_then(|r| r.get(1))
                .filter(|v| !matches!(v, Value::Null)),
        ) else {
            return Ok(Some(None));
        };
        let (first, last) = (point_of(Some(first))?, point_of(Some(last))?);
        let total = int(r.and_then(|r| r.get(2))).unwrap_or(0);
        // The first point at which the bytes up to it reach half.
        let half = db
            .query(
                &middle_half_sql(),
                &[
                    pt(lo),
                    opt_pt(hi),
                    Value::Integer(i64::try_from(total).unwrap_or(i64::MAX)),
                ],
            )
            .map_err(sql)?;
        let half_at = match half.first().and_then(|r| r.first()) {
            Some(v) => point_of(Some(v))?,
            None => last,
        };
        Ok(Some(crate::shard::auto::middle_from(
            first, last, half_at, lo,
        )))
    }

    fn seal_data(&self, db: &mut dyn Db) -> Result<Vec<u8>, crate::shard::Error> {
        let mut w = Writer::default();
        w.u64(seq(db)?);
        Ok(w.finish())
    }

    fn apply_seal(&self, db: &mut dyn Db, data: &[u8]) -> Result<(), crate::shard::Error> {
        // Versions stay unique per key across a move: the target's counter
        // is raised to at least the source's.
        let mut r = Reader::new(data);
        let theirs = r
            .u64()
            .ok_or_else(|| crate::shard::Error::Invalid("a malformed seal".into()))?;
        at_least(db, theirs)
    }
}
/// A shard that has rows from before again, by a restore or as an operator reopens them:
/// it has given versions since that it no longer knows of. Its counter goes past the
/// clock, which no counter reaches by counting. Nothing if its store is another one.
pub(crate) fn past_the_clock(db: &mut dyn Db, now: u64) -> Result<(), crate::shard::Error> {
    let q = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'wasmkeep_shard_kv_meta'";
    if db.query(q, &[]).map_err(sql)?.is_empty() {
        return Ok(());
    }
    // In microseconds: it has given fewer than a million a second since the last time.
    at_least(db, now.saturating_mul(1_000))
}
fn at_least(db: &mut dyn Db, version: u64) -> Result<(), crate::shard::Error> {
    db.exec(
        "UPDATE wasmkeep_shard_kv_meta SET seq = max(seq, ?1) WHERE id = 1",
        &[i(version)],
    )
    .map_err(sql)?;
    Ok(())
}
fn seq(db: &mut dyn Db) -> Result<u64, crate::shard::Error> {
    let rows = db
        .query("SELECT seq FROM wasmkeep_shard_kv_meta WHERE id = 1", &[])
        .map_err(sql)?;
    int(rows.first().and_then(|r| r.first())).ok_or_else(node::corrupt)
}

/// The mapped shard's side, for a class with code of its own; otherwise
/// export [`MappedShard`].
pub mod mapped {
    use super::*;

    fn store_error(e: crate::shard::Error) -> Error {
        match e {
            crate::shard::Error::Conflict(_) => Error::Conflict,
            e => Error::Storage(e.to_string()),
        }
    }

    /// A request for one key.
    #[derive(Debug, Clone)]
    pub enum KeyOp {
        Get,
        Put { value: Vec<u8>, options: PutOptions },
        Delete { expect: Expect, durable: bool },
    }

    /// The store's tables, in the form `wasmkeep_schema` names.
    pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
        name: "shard.kv",
        version: 1,
        tables: &[
            crate::schema::Table {
                name: "wasmkeep_shard_kv",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_kv (
                key BLOB PRIMARY KEY,
                point BLOB NOT NULL CHECK (length(point) = 8),
                value BLOB NOT NULL,
                version INTEGER NOT NULL,
                expires_at INTEGER
            ) WITHOUT ROWID",
                columns: &[
                    ("key", "BLOB"),
                    ("point", "BLOB"),
                    ("value", "BLOB"),
                    ("version", "INTEGER"),
                    ("expires_at", "INTEGER"),
                ],
            },
            crate::schema::Table {
                name: "wasmkeep_shard_kv_meta",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_shard_kv_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                seq INTEGER NOT NULL
            )",
                columns: &[("id", "INTEGER"), ("seq", "INTEGER")],
            },
        ],
    };

    /// Creates the shard module's tables and the store's (idempotent), and
    /// writes the shard's first state if it has none. Fails when they are
    /// in a form this SDK does not read (`wasmkeep_schema`).
    pub fn init_with(env: &mut impl Env) -> Result<(), Error> {
        node::init_with(env).map_err(store_error)?;
        crate::schema::ensure(&mut crate::schema::ShardDb(env), &PATTERN)
            .map_err(Error::Storage)?;
        for stmt in [
            PATTERN.tables[0].ddl,
            "CREATE INDEX IF NOT EXISTS wasmkeep_shard_kv_point ON wasmkeep_shard_kv (point, key)",
            "CREATE INDEX IF NOT EXISTS wasmkeep_shard_kv_expiry ON wasmkeep_shard_kv (expires_at)
             WHERE expires_at IS NOT NULL",
            PATTERN.tables[1].ddl,
            "INSERT OR IGNORE INTO wasmkeep_shard_kv_meta (id, seq) VALUES (1, 0)",
        ] {
            env.exec(stmt, &[]).map_err(Error::Storage)?;
        }
        Ok(())
    }
    /// [`init_with`] on the host. Call from `on_init`.
    pub fn init() -> Result<(), Error> {
        init_with(&mut Host)
    }

    /// The answer of a shard that cannot say yet what it may serve: ask again.
    fn not_yet(e: &crate::shard::Error) -> (u16, Vec<u8>) {
        (503, format!("{e}\n").into_bytes())
    }

    fn live(db: &mut dyn Db, key: &[u8], now: u64) -> Result<Option<Entry>, crate::shard::Error> {
        let rows = db
            .query(
                &format!(
                    "SELECT value, version, expires_at FROM {KV} WHERE key = ?1 AND (expires_at IS NULL OR expires_at > ?2)"
                ),
                &[Value::Blob(key.to_vec()), i(now)],
            )
            .map_err(sql)?;
        Ok(rows.first().map(|r| Entry {
            value: blob(r.first()).unwrap_or_default(),
            version: int(r.get(1)).unwrap_or(0),
            expires_at: int(r.get(2)),
        }))
    }
    /// Writes or deletes one key in one transaction with its `delta` entry
    /// (when a change is copying the key's range), acknowledged only after
    /// that commit (ADR 0049, section 5).
    fn write(
        db: &mut dyn Db,
        key: &[u8],
        expect: Expect,
        durable: bool,
        now: u64,
        put: Option<(&[u8], Option<u64>)>,
    ) -> Result<(u64, bool), crate::shard::Error> {
        let point = directory::point(key);
        transaction(db, durable, |db| {
            let current = live(db, key, now)?.map(|e| e.version);
            if !expect.allows(current) {
                return Err(crate::shard::Error::Conflict(Error::Conflict.to_string()));
            }
            let version = match put {
                Some((value, expires)) => {
                    db.exec(
                        "UPDATE wasmkeep_shard_kv_meta SET seq = seq + 1 WHERE id = 1",
                        &[],
                    )
                    .map_err(sql)?;
                    let version = seq(db)?;
                    db.exec(
                        &format!(
                            "INSERT INTO {KV} (key, point, value, version, expires_at) VALUES (?1, ?2, ?3, ?4, ?5)
                             ON CONFLICT (key) DO UPDATE SET value = excluded.value,
                                version = excluded.version, expires_at = excluded.expires_at"
                        ),
                        &[
                            Value::Blob(key.to_vec()),
                            pt(point),
                            Value::Blob(value.to_vec()),
                            i(version),
                            expires.map_or(Value::Null, i),
                        ],
                    )
                    .map_err(sql)?;
                    version
                }
                None => {
                    db.exec(
                        &format!("DELETE FROM {KV} WHERE key = ?1"),
                        &[Value::Blob(key.to_vec())],
                    )
                    .map_err(sql)?;
                    0
                }
            };
            if node::delta_needed(db, point)? {
                node::record_delta(db, key)?;
            }
            Ok((version, current.is_some()))
        })
    }
    /// One key's request on a shard: the check from the shard's own rows in
    /// this event, then the read or the write.
    pub fn key_request<E: Env>(
        env: &mut E,
        key: &[u8],
        op: KeyOp,
    ) -> Result<(u16, Vec<u8>), Error> {
        key_request_with(env, key, op, false)
    }
    /// [`key_request`] for a caller that reads the hint of a `409 moved`
    /// (`hint`: the request carried
    /// [`HINT_HEADER`](crate::shard::HINT_HEADER)).
    pub fn key_request_with<E: Env>(
        env: &mut E,
        key: &[u8],
        op: KeyOp,
        hint: bool,
    ) -> Result<(u16, Vec<u8>), Error> {
        check_key(key)?;
        if node::held_in(env) {
            return Ok(node::held_answer());
        }
        let point = directory::point(key);
        let answer = match node::admit_in(env, point) {
            Ok(answer) => answer,
            Err(e) => return Ok(not_yet(&e)),
        };
        if let Some(refusal) = node::refuse_in(env, answer, point, hint).map_err(store_error)? {
            return Ok(refusal);
        }
        let now = env.now_ms();
        match op {
            KeyOp::Get => Ok(match live(env, key, now).map_err(store_error)? {
                Some(e) => (200, encode_entry(&e)),
                None => (404, b"no such key\n".to_vec()),
            }),
            KeyOp::Put { value, options } => {
                if value.len() > MAX_MAPPED_VALUE {
                    return Ok((413, b"value too large for a mapped shard\n".to_vec()));
                }
                let expires = options.ttl_ms.map(|t| now.saturating_add(t));
                let (v, _) = write(
                    env,
                    key,
                    options.expect,
                    options.durable,
                    now,
                    Some((&value, expires)),
                )
                .map_err(store_error)?;
                if let Some(at) = expires
                    && env.alarm().is_none_or(|pending| pending > at)
                {
                    env.set_alarm(Some(at));
                }
                let mut w = Writer::default();
                w.u64(v);
                Ok((200, w.finish()))
            }
            KeyOp::Delete { expect, durable } => {
                let (_, removed) =
                    write(env, key, expect, durable, now, None).map_err(store_error)?;
                let mut w = Writer::default();
                w.u64(u64::from(removed));
                Ok((200, w.finish()))
            }
        }
    }
    /// A listing of the ranges this shard serves, naming them.
    pub fn list_request<E: Env>(
        env: &mut E,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: u32,
    ) -> Result<(u16, Vec<u8>), Error> {
        if node::held_in(env) {
            return Ok(node::held_answer());
        }
        let serving = match node::serving_in(env) {
            Ok(serving) => serving,
            Err(e) => return Ok(not_yet(&e)),
        };
        let now = env.now_ms();
        let (filter, mut params) = shard::in_ranges(&serving, 6);
        let len = i64::try_from(prefix.len()).unwrap_or(i64::MAX);
        let mut p = params![
            prefix,
            len,
            after.map(<[u8]>::to_vec),
            i64::try_from(now).unwrap_or(i64::MAX),
            i64::from(limit)
        ];
        p.append(&mut params);
        let rows = env
            .query(
                &format!(
                    "SELECT key FROM {KV}
                     WHERE key >= ?1 AND substr(key, 1, ?2) = ?1
                       AND (?3 IS NULL OR key > ?3)
                       AND (expires_at IS NULL OR expires_at > ?4)
                       AND {filter}
                     ORDER BY key LIMIT ?5"
                ),
                &p,
            )
            .map_err(Error::Storage)?;
        let keys: Vec<Vec<u8>> = rows.iter().filter_map(|r| blob(r.first())).collect();
        Ok((200, encode_listing(&serving, &keys)))
    }
    /// Deletes expired rows of `ranges` (up to a batch); returns the next
    /// expiry among them.
    fn purge(
        db: &mut dyn Db,
        ranges: &[(u64, Option<u64>)],
        now: u64,
    ) -> Result<Option<u64>, Error> {
        let (filter, more) = shard::in_ranges(ranges, 3);
        let mut p = vec![i(now), i(500)];
        p.extend(more);
        db.exec(
            &format!(
                "DELETE FROM {KV} WHERE key IN (
                    SELECT key FROM {KV} WHERE expires_at IS NOT NULL AND expires_at <= ?1 AND {filter}
                    ORDER BY expires_at LIMIT ?2)"
            ),
            &p,
        )
        .map_err(Error::Storage)?;
        let (filter, more) = shard::in_ranges(ranges, 1);
        let rows = db
            .query(
                &format!(
                    "SELECT MIN(expires_at) FROM {KV} WHERE expires_at IS NOT NULL AND {filter}"
                ),
                &more,
            )
            .map_err(Error::Storage)?;
        Ok(int(rows.first().and_then(|r| r.first())))
    }
    /// The alarm: the change's due steps, then the expiry of the ranges
    /// this shard serves; the alarm is set once, to the earliest of both.
    pub fn on_alarm_with<E: Env>(env: &mut E, config: &Config) -> Result<(), Error> {
        on_alarm_with_dir(env, &mut node::HostDir, config)
    }
    /// [`on_alarm_with`], reaching the directory through `dir`: a keeper's
    /// alarm runs its policy (ADR 0049, amendment of 2026-12-18), a shard's
    /// takes the steps of its change and its expiry.
    pub fn on_alarm_with_dir<E: Env, D: node::Dir>(
        env: &mut E,
        dir: &mut D,
        config: &Config,
    ) -> Result<(), Error> {
        if matches!(
            crate::shard::Role::parse(&env.me().name),
            Ok(crate::shard::Role::Keeper { .. })
        ) {
            // A missed reading is recorded by the policy and answers `Ok`:
            // the next one is at its interval, not in 250 ms.
            let next = node::keeper_alarm_with(env, dir, config).map_err(store_error)?;
            env.set_alarm(next);
            return Ok(());
        }
        if node::held_in(env) {
            // The hold (ADR 0049, section 9): no step, nothing deleted; the
            // alarm looks again so that the shard resumes once it is lifted.
            let next = node::on_alarm_with(env, &KvStore, config).map_err(store_error)?;
            let now = env.now_ms();
            env.set_alarm(Some(
                next.unwrap_or(now.saturating_add(node::HOLD_RECHECK_MS)),
            ));
            return Ok(());
        }
        // Not known who this is: nothing is purged either.
        if let Err(e) = crate::shard::life::present(env) {
            let now = env.now_ms();
            env.set_alarm(Some(now.saturating_add(1_000)));
            return Err(store_error(e));
        }
        let change = node::on_alarm_with(env, &KvStore, config).map_err(store_error);
        let serving = node::serving_in(env).map_err(store_error)?;
        let now = env.now_ms();
        let expiry = purge(env, &serving, now)?;
        let next = match (change.as_ref().ok().copied().flatten(), expiry) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        // A step that failed is retried by the host; keep the alarm for it.
        let next = if change.is_err() {
            Some(now + 250)
        } else {
            next
        };
        env.set_alarm(next);
        change.map(drop)
    }
    /// [`on_alarm_with`] on the host, with the default [`Config`].
    pub fn on_alarm() -> Result<(), Error> {
        on_alarm_with(&mut Host, &Config::default())
    }

    /// Serves the map's protocol: the keeper's calls on the keeper, the
    /// store's and the change's on a shard. Requests from outside clients
    /// get `403`.
    pub fn handle(request: IncomingRequest, out: ResponseOutparam) {
        handle_allowing(request, out, |_| true);
    }

    /// Like [`handle`], also refusing (`403`) actors for which `allow`
    /// returns `false`; it gets the caller's `tenant/class/name`.
    pub fn handle_allowing(
        request: IncomingRequest,
        out: ResponseOutparam,
        allow: impl Fn(&str) -> bool,
    ) {
        handle_with(request, out, allow, &Config::default());
    }

    /// Like [`handle_allowing`], with a change's [`Config`].
    pub fn handle_with(
        request: IncomingRequest,
        out: ResponseOutparam,
        allow: impl Fn(&str) -> bool,
        config: &Config,
    ) {
        let (status, body, version) = match wire::caller(&request) {
            Some(caller) if !caller.is_empty() && allow(&caller) => {
                serve(&request, &caller, config)
            }
            _ => (
                403,
                b"only other actors may use this shard\n".to_vec(),
                None,
            ),
        };
        let content_type = if status == 200 {
            "application/octet-stream"
        } else {
            "text/plain"
        };
        let mut headers = vec![("content-type".to_owned(), content_type.to_owned())];
        if let Some(v) = version {
            headers.push((crate::shard::VERSION_HEADER.to_owned(), v.to_string()));
        }
        http::respond_with(
            out,
            &crate::actors::Response {
                status,
                headers,
                body,
            },
        );
    }

    /// What the host says of the two actors of a call: their incarnations.
    fn said_of(request: &IncomingRequest) -> crate::shard::Incarnations {
        let headers = wire::request_headers(request);
        crate::shard::Incarnations::of_caller(wire::header(
            &headers,
            crate::shard::CALLER_INCARNATION_HEADER,
        ))
    }

    /// The answer, and for a key request this shard served, the version of
    /// the range that served it ([`crate::shard::VERSION_HEADER`]).
    fn serve(
        request: &IncomingRequest,
        caller: &str,
        config: &Config,
    ) -> (u16, Vec<u8>, Option<u64>) {
        let path = request.path_with_query().unwrap_or_default();
        let Some(rest) = path.strip_prefix(crate::shard::PREFIX) else {
            return (404, b"not a shard path\n".to_vec(), None);
        };
        let me = crate::actors::self_address();
        match crate::shard::Role::parse(&me.name) {
            Ok(crate::shard::Role::Keeper { .. }) => {
                if !matches!(request.method(), Method::Post) {
                    return (405, b"use POST\n".to_vec(), None);
                }
                let Some(body) = http::read_body(request, 64 * 1024) else {
                    return (413, b"body too large\n".to_vec(), None);
                };
                let from = said_of(request);
                let (status, body) = node::serve_keeper_from(
                    &mut Host,
                    &mut node::HostDir,
                    caller,
                    &from,
                    rest,
                    &body,
                )
                .unwrap_or_else(|| (404, b"not a keeper call\n".to_vec()));
                (status, body, None)
            }
            Ok(crate::shard::Role::Shard { .. }) => {
                let result = serve_shard(request, rest, caller, config);
                // Read in the same event as the check: no change of the
                // rows comes between.
                let version = rest
                    .strip_prefix("kv/k/")
                    .and_then(|hex| wire::unhex(hex.split('?').next().unwrap_or_default()))
                    .and_then(|key| {
                        node::served_version_in(&mut Host, directory::point(&key))
                            .ok()
                            .flatten()
                    });
                let _ = node::wake_if_lost(&mut Host);
                let (status, body) = match result {
                    Ok(r) => r,
                    Err(Error::Conflict) => (409, b"conflict\n".to_vec()),
                    Err(Error::KeyTooLong) => (400, b"key too long\n".to_vec()),
                    Err(e) => (500, format!("{e}\n").into_bytes()),
                };
                // Never on a refusal (a shard's own `409`/`503`).
                let version = version.filter(|_| parse_refusal(status, &body).is_none());
                (status, body, version)
            }
            Err(_) => (404, b"not an actor of a map\n".to_vec(), None),
        }
    }

    fn serve_shard(
        request: &IncomingRequest,
        rest: &str,
        caller: &str,
        config: &Config,
    ) -> Result<(u16, Vec<u8>), Error> {
        let method = request.method();
        if let Some(hex) = rest.strip_prefix("kv/k/") {
            let Some(key) = wire::unhex(hex.split('?').next().unwrap_or_default()) else {
                return Ok((400, b"key is not hex\n".to_vec()));
            };
            let headers = wire::request_headers(request);
            let expect = match wire::header(&headers, EXPECT).map(Expect::decode) {
                None => Expect::Any,
                Some(Some(e)) => e,
                Some(None) => return Ok((400, b"bad expect header\n".to_vec())),
            };
            let durable = wire::header(&headers, DURABLE) != Some("0");
            let op = match method {
                Method::Get => KeyOp::Get,
                Method::Put => {
                    let Some(value) = http::read_body(request, MAX_BODY) else {
                        return Ok((413, b"value too large\n".to_vec()));
                    };
                    let ttl_ms = match super::ttl_header(&headers) {
                        Ok(ttl) => ttl,
                        Err(reply) => return Ok(reply),
                    };
                    KeyOp::Put {
                        value,
                        options: PutOptions {
                            expect,
                            ttl_ms,
                            durable,
                        },
                    }
                }
                Method::Delete => KeyOp::Delete { expect, durable },
                _ => return Ok((405, b"use GET, PUT or DELETE\n".to_vec())),
            };
            let hint = wire::header(&headers, crate::shard::HINT_HEADER) == Some("1");
            return key_request_with(&mut Host, &key, op, hint);
        }
        if rest.starts_with("kv/list") && matches!(method, Method::Get) {
            let prefix = wire::query_param(rest, "prefix").map_or(Some(Vec::new()), wire::unhex);
            let after = wire::query_param(rest, "after").map(wire::unhex);
            let limit = wire::query_param(rest, "limit")
                .and_then(|l| l.parse().ok())
                .unwrap_or(1000_u32);
            return match (prefix, after) {
                (Some(prefix), None) => list_request(&mut Host, &prefix, None, limit),
                (Some(prefix), Some(Some(after))) => {
                    list_request(&mut Host, &prefix, Some(&after), limit)
                }
                _ => Ok((400, b"prefix or after is not hex\n".to_vec())),
            };
        }
        if matches!(method, Method::Post) {
            let Some(body) = http::read_body(request, MAX_BODY + 64 * 1024) else {
                return Ok((413, b"body too large\n".to_vec()));
            };
            let from = said_of(request);
            if let Some(r) =
                node::serve_from(&mut Host, &KvStore, config, caller, &from, rest, &body)
            {
                return Ok(r);
            }
        }
        Ok((404, b"not a shard path\n".to_vec()))
    }
}

/// The sizes the policy reads every interval scan the table, never a
/// lookup per row through an index, and answer as the indexed form did.
/// On the workspace's `rusqlite` (bundled), the host's SQLite.
#[cfg(test)]
mod size_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use rusqlite::Connection;

    fn db() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(mapped::PATTERN.tables[0].ddl).unwrap();
        c.execute_batch("CREATE INDEX wasmkeep_shard_kv_point ON wasmkeep_shard_kv (point, key)")
            .unwrap();
        // Values larger than a page: each row has overflow pages.
        for n in 0u64..400 {
            let point = n.wrapping_mul(0x0123_4567_89ab_cdef).to_be_bytes();
            c.execute(
                "INSERT INTO wasmkeep_shard_kv (key, point, value, version) VALUES (?1, ?2, ?3, 1)",
                rusqlite::params![
                    format!("key{n}").into_bytes(),
                    point.to_vec(),
                    vec![b'v'; 5_000 + (n as usize % 7) * 100]
                ],
            )
            .unwrap();
        }
        c
    }
    fn plan(c: &Connection, sql: &str) -> Vec<String> {
        let mut s = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let n = s.parameter_count();
        let params: Vec<rusqlite::types::Value> = [
            rusqlite::types::Value::Blob(0u64.to_be_bytes().to_vec()),
            rusqlite::types::Value::Blob((1u64 << 62).to_be_bytes().to_vec()),
            rusqlite::types::Value::Integer(1),
        ][..n]
            .to_vec();
        s.query_map(rusqlite::params_from_iter(params), |r| {
            r.get::<_, String>(3)
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    }

    #[test]
    fn the_size_and_middle_scan_the_table_without_an_index_lookup() {
        let c = db();
        for sql in [size_sql(), middle_sum_sql(), middle_half_sql()] {
            let p = plan(&c, &sql);
            assert!(
                p.iter().any(|l| l.starts_with("SCAN wasmkeep_shard_kv")),
                "{sql}: {p:?}"
            );
            assert!(!p.iter().any(|l| l.contains("INDEX")), "{sql}: {p:?}");
        }
        // The indexed form this replaces goes through the index: the
        // assertion above can fail.
        let indexed = size_sql()
            .replace(" NOT INDEXED", "")
            .replace("+point", "point");
        let p = plan(&c, &indexed);
        assert!(p.iter().any(|l| l.contains("INDEX")), "{p:?}");
    }

    #[test]
    fn the_scan_answers_as_the_indexed_form_on_bounded_and_open_ranges() {
        let c = db();
        let one = |sql: &str, lo: u64, hi: Option<u64>| -> (i64, i64) {
            c.query_row(
                sql,
                rusqlite::params![
                    lo.to_be_bytes().to_vec(),
                    hi.map(|h| h.to_be_bytes().to_vec())
                ],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };
        let indexed = size_sql()
            .replace(" NOT INDEXED", "")
            .replace("+point", "point");
        let mut nonzero = 0;
        for (lo, hi) in [
            (0, None),
            (0, Some(1 << 63)),
            (1 << 63, None),
            (0x1234_5678_0000_0000, Some(0x9abc_def0_0000_0000)),
            (u64::MAX - 5, None),
            (5, Some(6)),
        ] {
            let (a, b) = (one(&size_sql(), lo, hi), one(&indexed, lo, hi));
            assert_eq!(a, b, "[{lo:x}, {hi:?})");
            nonzero += usize::from(a.0 > 0);
        }
        assert!(nonzero >= 3);
    }
}
