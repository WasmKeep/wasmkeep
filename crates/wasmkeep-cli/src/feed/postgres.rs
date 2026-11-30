//! PostgreSQL replacement target. The database is the only durable progress;
//! scratch is disposable. A session lock serializes all polls of this schema.
use super::*;
use tokio_postgres::{Client, NoTls, Transaction};

type Columns = BTreeMap<String, String>;
pub(super) type Schema = BTreeMap<String, Columns>;

struct TargetDb {
    client: Client,
    driver: tokio::task::JoinHandle<()>,
    schema: String,
}
impl Drop for TargetDb {
    fn drop(&mut self) {
        // Also release the session advisory lock on cancellation or an error.
        self.driver.abort();
    }
}
impl TargetDb {
    async fn open(dsn: &str) -> anyhow::Result<Self> {
        // With NoTls, the default sslmode=prefer connects in plaintext;
        // sslmode=require fails instead.
        // Operators can use a Unix socket or an independently secured tunnel.
        let (client, connection) = tokio_postgres::connect(dsn, NoTls)
            .await
            .context("connecting to PostgreSQL feed target")?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut db = Self {
            client,
            driver,
            schema: String::new(),
        };
        db.schema = db
            .client
            .query_one("SELECT current_schema()", &[])
            .await?
            .try_get::<_, Option<String>>(0)?
            .context("PostgreSQL search_path has no existing schema")?;
        if db.schema == "public" {
            eprintln!("PostgreSQL feed target uses public; a dedicated schema is recommended");
        }
        let locked: bool = db
            .client
            .query_one(
                "SELECT pg_try_advisory_lock(hashtext(current_database()), hashtext($1))",
                &[&db.schema],
            )
            .await?
            .get(0);
        ensure!(locked, "PostgreSQL feed target is locked");
        db.client
            .batch_execute("SET synchronous_commit = on; SET search_path = pg_catalog")
            .await?;
        Ok(db)
    }
    fn table(&self, name: &str) -> anyhow::Result<String> {
        qualified(&self.schema, name)
    }
    async fn init(&mut self, binding: &str) -> anyhow::Result<()> {
        let feed = self.table("_wk_feed")?;
        let heads = self.table("_wk_heads")?;
        let tables = self.table("_wk_tables")?;
        let tx = self.client.transaction().await?;
        tx.batch_execute(&format!("
            CREATE TABLE IF NOT EXISTS {feed} (id integer PRIMARY KEY CHECK(id=1), binding text NOT NULL, incarnation text NOT NULL, seq bigint NOT NULL);
            CREATE TABLE IF NOT EXISTS {heads} (key text COLLATE \"C\" PRIMARY KEY, generation text NOT NULL, txid text NOT NULL, identity text NOT NULL, label text, kind text NOT NULL, incarnation text NOT NULL, seq bigint NOT NULL, declarations text NOT NULL, reason text, committed_at bigint NOT NULL, emitted_at bigint NOT NULL);
            CREATE TABLE IF NOT EXISTS {tables} (class text NOT NULL, name text NOT NULL, target text NOT NULL UNIQUE, columns text NOT NULL, PRIMARY KEY(class,name));
        ")).await?;
        tx.execute(
            &format!("INSERT INTO {feed} VALUES(1,$1,'',0) ON CONFLICT DO NOTHING"),
            &[&binding],
        )
        .await?;
        let old: String = tx
            .query_one(&format!("SELECT binding FROM {feed} WHERE id=1"), &[])
            .await?
            .get(0);
        ensure!(
            old == binding,
            "PostgreSQL schema belongs to another bucket or app"
        );
        tx.commit().await?;
        Ok(())
    }
    async fn next_saved(&self, after: &str) -> anyhow::Result<Option<Saved>> {
        self.client.query_opt(&format!("SELECT key,generation,txid,identity,label,kind,incarnation FROM {} WHERE key > $1 COLLATE \"C\" ORDER BY key LIMIT 1", self.table("_wk_heads")?), &[&after]).await?
            .map(|r| Ok(Saved {
                key: r.get(0),
                position: SegmentId { generation: r.get::<_, String>(1).parse()?, txid: r.get::<_, String>(2).parse()? },
                identity: r.get(3), label: r.get(4), kind: r.get(5), incarnation: r.get(6),
            })).transpose()
    }
}

pub(super) async fn poll(
    args: &Args,
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    checkpoint: &mut dyn FnMut(&str) -> anyhow::Result<()>,
    max_actors: usize,
    max_rows: usize,
) -> anyhow::Result<i32> {
    ensure!(
        args.out.is_none() && args.state.is_none(),
        "PostgreSQL uses target progress; omit --out and --state"
    );
    let env = args
        .dsn_env
        .as_ref()
        .context("PostgreSQL requires --dsn-env")?;
    let dsn = std::env::var(env)
        .with_context(|| format!("PostgreSQL connection variable {env} is not set"))?;
    poll_dsn(args, store, prefix, checkpoint, max_actors, max_rows, &dsn).await
}

#[allow(clippy::too_many_arguments)]
async fn poll_dsn(
    args: &Args,
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    checkpoint: &mut dyn FnMut(&str) -> anyhow::Result<()>,
    max_actors: usize,
    max_rows: usize,
    dsn: &str,
) -> anyhow::Result<i32> {
    let mut db = TargetDb::open(dsn).await?;
    let binding = serde_json::json!({"format":1,"bucket":args.bucket,"prefix":prefix,"tenant":args.app.0,"app":args.app.1}).to_string();
    db.init(&binding).await?;
    let scratch = tempfile::tempdir()?;
    let (tenant, app) = &args.app;
    let base = format!(
        "{}apps/{tenant}/{app}",
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", prefix.trim_end_matches('/'))
        }
    );
    let mut markers = Vec::new();
    for marker in ["restoring", "deleted", "recreated", "restored"] {
        markers.push(
            match history::get(
                store,
                &Key::from(format!("{base}/{marker}")),
                None,
                64 << 10,
            )
            .await
            {
                Ok(bytes) => Some(bytes.to_vec()),
                Err(history::Error::Missing(_)) => None,
                Err(e) => return Err(e.into()),
            },
        );
    }
    if markers[0].is_some() || markers[1].is_some() {
        eprintln!("app is restoring or deleted; poll writes nothing");
        return Ok(2);
    }
    let incarnation = serde_json::to_string(&markers[2..])?;
    let feed = db.table("_wk_feed")?;
    let old: String = db
        .client
        .query_one(&format!("SELECT incarnation FROM {feed} WHERE id=1"), &[])
        .await?
        .get(0);
    let app_changed = !old.is_empty() && old != incarnation;
    let root = wasmkeep_cluster::state_root::StateRoot::new(prefix, tenant, app);
    let history_prefix = format!(
        "{}/",
        root.bucket_key(wasmkeep_cluster::state_root::Family::History, "")
            .trim_end_matches('/')
    );
    let mut groups = crate::actor_groups::actor_groups_with_errors(store, &history_prefix);
    let mut group = groups.try_next().await?;
    let mut saved = db.next_saved("").await?;
    let mut batch = Vec::new();
    let mut row_bytes = 0usize;
    let mut failed = false;
    loop {
        let (actor_prefix, objects, old, missing) = if saved.as_ref().is_some_and(|s| {
            group
                .as_ref()
                .is_none_or(|(p, _)| format!("{history_prefix}{}", s.key) < *p)
        }) {
            let old = saved.take().context("missing saved head")?;
            saved = db.next_saved(&old.key).await?;
            (
                format!("{history_prefix}{}", old.key),
                Ok(BTreeMap::new()),
                Some(old),
                true,
            )
        } else if let Some((p, objects)) = group.take() {
            let old = if saved
                .as_ref()
                .is_some_and(|s| format!("{history_prefix}{}", s.key) == p)
            {
                let old = saved.take().context("missing saved head")?;
                saved = db.next_saved(&old.key).await?;
                Some(old)
            } else {
                None
            };
            group = groups.try_next().await?;
            (p, objects, old, false)
        } else {
            break;
        };
        match read_changed(
            args,
            store,
            scratch.path(),
            &history_prefix,
            actor_prefix,
            objects,
            old,
            &incarnation,
            app_changed,
            missing,
        )
        .await
        {
            Ok(Some(actor)) => {
                let bytes = actor
                    .tables
                    .iter()
                    .flat_map(|(_, r)| &r.values)
                    .flatten()
                    .map(|v| match v {
                        SqlValue::Text(s) => s.len(),
                        SqlValue::Blob(b) => b.len(),
                        _ => 8,
                    })
                    .sum::<usize>();
                if !batch.is_empty()
                    && (batch.len() >= max_actors || row_bytes.saturating_add(bytes) > max_rows)
                {
                    commit(&mut db, std::mem::take(&mut batch), checkpoint).await?;
                    row_bytes = 0;
                }
                row_bytes += bytes;
                batch.push(actor);
                checkpoint("listed")?;
            }
            Ok(None) => (),
            Err(e) => {
                eprintln!("feed actor left for next poll: {e:#}");
                failed = true;
            }
        }
    }
    if !batch.is_empty() {
        commit(&mut db, batch, checkpoint).await?;
    }
    if !failed {
        // Heads carry their own incarnation, including batches of a partial poll.
        db.client
            .execute(
                &format!("UPDATE {feed} SET incarnation=$1 WHERE id=1"),
                &[&incarnation],
            )
            .await?;
    }
    Ok(if failed { 2 } else { 0 })
}

fn ident(name: &str) -> anyhow::Result<String> {
    ensure!(
        !name.is_empty() && name.len() <= 63 && !name.contains('\0'),
        "PostgreSQL identifier is empty, contains NUL or exceeds 63 bytes: {name:?}"
    );
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}
fn qualified(schema: &str, name: &str) -> anyhow::Result<String> {
    Ok(format!("{}.{}", ident(schema)?, ident(name)?))
}
fn column(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    if name.starts_with("_wk_") {
        format!("_app{name}")
    } else {
        name
    }
}

// Additive drift is checked per actor, so an older actor of the class can
// still lack a column another actor has added. Deletes retain the old schema.
fn additive(old: &Schema, new: &Schema) -> anyhow::Result<()> {
    for (table, columns) in old {
        let next = new
            .get(table)
            .with_context(|| format!("schema drift: table {table} was removed or renamed"))?;
        for (name, declaration) in columns {
            ensure!(
                next.get(name) == Some(declaration),
                "schema drift: {table}.{name} was removed, renamed or changed type; only added columns are supported"
            );
        }
    }
    Ok(())
}
fn kind(values: impl Iterator<Item = SqlValue>, declared: &str) -> anyhow::Result<String> {
    let mut result = "";
    for value in values {
        let next = match value {
            SqlValue::Null => continue,
            SqlValue::Integer(_) => "bigint",
            SqlValue::Real(_) => "double precision",
            SqlValue::Text(_) => "text",
            SqlValue::Blob(_) => "bytea",
        };
        ensure!(
            result.is_empty() || result == next,
            "schema drift: mixed SQLite value types; PostgreSQL requires one type per column"
        );
        result = next;
    }
    if result.is_empty() {
        result = if declared.contains("INT") {
            "bigint"
        } else if ["CHAR", "CLOB", "TEXT"]
            .iter()
            .any(|s| declared.contains(s))
        {
            "text"
        } else if ["REAL", "FLOA", "DOUB"]
            .iter()
            .any(|s| declared.contains(s))
        {
            "double precision"
        } else if declared.contains("BLOB") {
            "bytea"
        } else {
            ""
        };
    }
    Ok(result.into())
}

async fn commit(
    db: &mut TargetDb,
    changed: Vec<Changed>,
    checkpoint: &mut dyn FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let feed = db.table("_wk_feed")?;
    let heads = db.table("_wk_heads")?;
    let registry = db.table("_wk_tables")?;
    let tx = db.client.transaction().await?;
    let seq: i64 = tx
        .query_one(
            &format!("UPDATE {feed} SET seq=seq+1 WHERE id=1 RETURNING seq"),
            &[],
        )
        .await?
        .get(0);
    checkpoint("reserved")?;
    for actor in &changed {
        let key = format!("{}/{}/", actor.class, actor.encoded);
        let old = tx
            .query_opt(
                &format!("SELECT declarations FROM {heads} WHERE key=$1"),
                &[&key],
            )
            .await?;
        let old_schema: Schema = old
            .map(|r| serde_json::from_str(&r.get::<_, String>(0)))
            .transpose()?
            .unwrap_or_default();
        if actor.state.kind != "deleted" {
            additive(&old_schema, &actor.declarations)?;
        }
        // Delete every previously known table partition, including empty states.
        for row in tx
            .query(
                &format!("SELECT target FROM {registry} WHERE class=$1"),
                &[&actor.class],
            )
            .await?
        {
            let table = qualified(&db.schema, &row.get::<_, String>(0))?;
            tx.execute(
                &format!("DELETE FROM {table} WHERE _wk_tenant=$1 AND _wk_app=$2 AND _wk_name=$3"),
                &[
                    &actor.state.actor.tenant,
                    &actor.state.actor.app,
                    &actor.state.actor.name,
                ],
            )
            .await?;
        }
        if actor.state.kind != "deleted" {
            for (table, rows) in &actor.tables {
                write_table(&tx, &db.schema, &registry, actor, table, rows, seq).await?;
            }
        }
        checkpoint("data")?;
        let declarations = serde_json::to_string(if actor.state.kind == "deleted" {
            &old_schema
        } else {
            &actor.declarations
        })?;
        tx.execute(&format!("INSERT INTO {heads} VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT(key) DO UPDATE SET generation=excluded.generation,txid=excluded.txid,identity=excluded.identity,label=excluded.label,kind=excluded.kind,incarnation=excluded.incarnation,seq=excluded.seq,declarations=excluded.declarations,reason=excluded.reason,committed_at=excluded.committed_at,emitted_at=excluded.emitted_at"),
            &[&key, &actor.position.generation.to_string(), &actor.position.txid.to_string(), &actor.identity, &actor.label, &actor.state.kind, &actor.incarnation, &seq, &declarations, &actor.state.reason, &actor.state.actor.committed_at, &actor.state.emitted_at]).await?;
        checkpoint("head")?;
    }
    checkpoint("before_commit")?;
    tx.commit().await?;
    checkpoint("advanced")?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write_table(
    tx: &Transaction<'_>,
    schema: &str,
    registry: &str,
    actor: &Changed,
    table: &str,
    rows: &Rows,
    seq: i64,
) -> anyhow::Result<()> {
    let name = table.to_ascii_lowercase();
    let mut sources = BTreeMap::new();
    for (i, raw) in rows.columns.iter().enumerate() {
        let col = column(raw);
        if let Some(previous) = sources.insert(col.clone(), raw) {
            anyhow::bail!(
                "ambiguous column in {}.{table}: {previous:?} and {raw:?} both map to {col:?}",
                actor.class
            );
        }
        ensure!(
            !rows
                .values
                .iter()
                .any(|row| matches!(&row[i], SqlValue::Text(value) if value.contains('\0'))),
            "PostgreSQL cannot store TEXT containing U+0000: actor {}/{}/{}/{}, table {table:?}, column {raw:?}",
            actor.state.actor.tenant,
            actor.state.actor.app,
            actor.class,
            actor.state.actor.name
        );
    }
    let target = format!("{}_{}", actor.class, name);
    let qualified = qualified(schema, &target)?;
    let recorded = tx
        .query_opt(
            &format!("SELECT columns FROM {registry} WHERE class=$1 AND name=$2"),
            &[&actor.class, &name],
        )
        .await?;
    let mut columns: Columns = recorded
        .as_ref()
        .map(|r| serde_json::from_str(&r.get::<_, String>(0)))
        .transpose()?
        .unwrap_or_default();
    if recorded.is_none() {
        // CREATE (without IF NOT EXISTS) refuses an unrelated existing table;
        // the registry's unique target also rejects ambiguous class/table names.
        tx.batch_execute(&format!("CREATE TABLE {qualified} (_wk_tenant text NOT NULL, _wk_app text NOT NULL, _wk_name text NOT NULL, _wk_seq bigint NOT NULL, _wk_generation numeric(20,0) NOT NULL, _wk_txid numeric(20,0) NOT NULL, _wk_committed_at timestamptz NOT NULL); CREATE INDEX ON {qualified} (_wk_tenant,_wk_app,_wk_name)")).await?;
    }
    for (i, raw) in rows.columns.iter().enumerate() {
        let col = column(raw);
        let declared = actor
            .declarations
            .get(&name)
            .and_then(|columns| columns.get(&raw.to_ascii_lowercase()))
            .with_context(|| {
                format!(
                    "missing column declaration for {}.{table}.{raw}",
                    actor.class
                )
            })?;
        let new = kind(
            rows.values.iter().map(|r| r[i].clone()),
            if columns.contains_key(&col) {
                ""
            } else {
                declared
            },
        )
        .with_context(|| format!("schema drift in {}.{table}.{raw}", actor.class))?;
        if new.is_empty() {
            continue;
        }
        if let Some(old) = columns.get(&col) {
            ensure!(
                old == &new,
                "schema drift: {}.{table}.{raw} changed from {old} to {new}; only added columns are supported",
                actor.class
            );
        } else {
            tx.batch_execute(&format!(
                "ALTER TABLE {qualified} ADD COLUMN {} {new}",
                ident(&col)?
            ))
            .await?;
            if raw.to_ascii_lowercase().starts_with("_wk_") {
                eprintln!(
                    "{}.{}: app column {raw} written as {col}",
                    actor.class, table
                );
            }
            columns.insert(col, new);
        }
    }
    tx.execute(&format!("INSERT INTO {registry} VALUES($1,$2,$3,$4) ON CONFLICT(class,name) DO UPDATE SET columns=excluded.columns"), &[&actor.class, &name, &target, &serde_json::to_string(&columns)?]).await?;
    let selected: Vec<_> = rows
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, n)| columns.get(&column(n)).map(|ty| (i, column(n), ty)))
        .collect();
    let mut names = vec![
        "_wk_tenant".into(),
        "_wk_app".into(),
        "_wk_name".into(),
        "_wk_seq".into(),
        "_wk_generation".into(),
        "_wk_txid".into(),
        "_wk_committed_at".into(),
    ];
    let mut expressions: Vec<String> = [
        "$1::text",
        "$2::text",
        "$3::text",
        "$4::text::bigint",
        "$5::text::numeric",
        "$6::text::numeric",
        "to_timestamp($7::text::double precision / 1000)",
    ]
    .map(String::from)
    .into();
    for (_, n, ty) in &selected {
        names.push(ident(n)?);
        let p = expressions.len() + 1;
        expressions.push(if ty.as_str() == "bytea" {
            format!("decode(${p}::text,'hex')")
        } else {
            format!("${p}::text::{ty}")
        });
    }
    let statement = tx
        .prepare(&format!(
            "INSERT INTO {qualified} ({}) VALUES ({})",
            names.join(","),
            expressions.join(",")
        ))
        .await?;
    for row in &rows.values {
        let a = &actor.state.actor;
        let mut values = vec![
            Some(a.tenant.clone()),
            Some(a.app.clone()),
            Some(a.name.clone()),
            Some(seq.to_string()),
            Some(a.generation.to_string()),
            Some(a.txid.to_string()),
            Some(a.committed_at.to_string()),
        ];
        for (i, _, _) in &selected {
            values.push(match &row[*i] {
                SqlValue::Null => None,
                SqlValue::Integer(n) => Some(n.to_string()),
                SqlValue::Real(n) => Some(n.to_string()),
                SqlValue::Text(s) => Some(s.clone()),
                SqlValue::Blob(bytes) => Some(bytes.iter().map(|b| format!("{b:02x}")).collect()),
            });
        }
        let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
            values.iter().map(|v| v as _).collect();
        tx.execute(&statement, &params).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use object_store::ObjectStoreExt;
    use std::{path::Path, process::Command, time::Duration};

    fn args() -> Args {
        Args {
            app: ("t".into(), "a".into()),
            bucket: "s3://test".into(),
            to: super::super::Target::Postgres,
            out: None,
            state: None,
            dsn_env: Some("WASMKEEP_TEST_POSTGRES_URL".into()),
            classes: vec![],
            max_bytes: 2 << 20,
            list_concurrency: 1,
        }
    }
    async fn connect(dsn: &str) -> Client {
        let (client, connection) = tokio_postgres::connect(dsn, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }
    struct Database {
        admin: Client,
        client: Client,
        dsn: String,
        schema: String,
    }
    impl Database {
        async fn new() -> Option<Self> {
            let Ok(base) = std::env::var("WASMKEEP_TEST_POSTGRES_URL") else {
                eprintln!(
                    "skipping PostgreSQL service test: WASMKEEP_TEST_POSTGRES_URL is not set"
                );
                return None;
            };
            let admin = connect(&base).await;
            let schema = format!(
                "wk_test_{}_{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            );
            admin
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await
                .unwrap();
            let dsn = if base.starts_with("postgres://") || base.starts_with("postgresql://") {
                format!(
                    "{base}{}options=-csearch_path%3D{schema}",
                    if base.contains('?') { '&' } else { '?' }
                )
            } else {
                format!("{base} options='-c search_path={schema}'")
            };
            let client = connect(&dsn).await;
            Some(Self {
                admin,
                client,
                dsn,
                schema,
            })
        }
        async fn cleanup(self) {
            self.admin
                .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema))
                .await
                .unwrap();
        }
    }
    fn store(path: &Path) -> Arc<dyn ObjectStore> {
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(path).unwrap())
    }
    async fn snapshot(
        store: &Arc<dyn ObjectStore>,
        class: &str,
        name: &str,
        sql: &str,
        position: SegmentId,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let storage = wasmkeep_storage::Storage::new(
            wasmkeep_storage::StorageConfig::new(dir.path()),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            },
        );
        let mut db = storage.open(class, name).unwrap();
        db.start_capture().unwrap();
        // Statements in these fixtures have no semicolons inside literals.
        for statement in sql.split(';').filter(|s| !s.trim().is_empty()) {
            db.exec(statement, &[]).unwrap();
        }
        let changes = db.take_changes().unwrap().unwrap();
        if position.txid > 1 {
            let segment = wasmkeep_cluster::replication::Segment {
                id: position,
                parent_generation: position.generation,
            };
            store
                .put(
                    &Key::from(format!(
                        "state/t/a/actors/{class}/{name}/{}",
                        segment_key(&segment)
                    )),
                    changes
                        .to_ltx(position.txid, position.txid, 100)
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
        }
        let bytes = db
            .snapshot()
            .unwrap()
            .to_ltx(1, position.txid, 100)
            .unwrap();
        store
            .put(
                &Key::from(format!(
                    "state/t/a/actors/{class}/{name}/{}",
                    snapshot_key(position)
                )),
                bytes.into(),
            )
            .await
            .unwrap();
    }
    // LocalFileSystem does not promise the S3 ordering required by the feed.
    // Persist fixtures for the killed child, then load the same ordered test store.
    async fn ordered(source: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let result: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut objects: Vec<_> = source.list(None).try_collect().await.unwrap();
        objects.sort_by(|a, b| a.location.cmp(&b.location));
        for object in objects {
            let bytes = source
                .get(&object.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            result.put(&object.location, bytes.into()).await.unwrap();
        }
        result
    }
    async fn run(db: &Database, store: &Arc<dyn ObjectStore>) -> anyhow::Result<i32> {
        let store = ordered(store).await;
        poll_dsn(&args(), &store, "", &mut |_| Ok(()), 1, 1 << 30, &db.dsn).await
    }
    async fn seq(db: &Database) -> i64 {
        db.client
            .query_one("SELECT seq FROM _wk_feed", &[])
            .await
            .unwrap()
            .get(0)
    }

    #[test]
    fn additive_schema_and_identifier_rules() {
        let old = BTreeMap::from([(
            "items".into(),
            BTreeMap::from([("id".into(), "INTEGER".into())]),
        )]);
        let mut new = old.clone();
        new.get_mut("items")
            .unwrap()
            .insert("note".into(), "TEXT".into());
        additive(&old, &new).unwrap();
        assert!(additive(&new, &old).is_err());
        new.get_mut("items")
            .unwrap()
            .insert("id".into(), "TEXT".into());
        assert!(additive(&old, &new).is_err());
        assert!(additive(&old, &Schema::new()).is_err());
        assert_eq!(ident("a\"b").unwrap(), "\"a\"\"b\"");
        assert!(ident(&"x".repeat(64)).is_err());
        assert_eq!(column("_WK_Name"), "_app_wk_name");
        assert!(
            kind(
                [SqlValue::Integer(1), SqlValue::Text("x".into())].into_iter(),
                ""
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn writer_rejects_ambiguous_columns_and_missing_declarations() {
        let Some(db) = Database::new().await else {
            return;
        };
        let mut target = TargetDb::open(&db.dsn).await.unwrap();
        target.init("test").await.unwrap();
        let mut actor = Changed {
            class: "cart".into(),
            encoded: "a".into(),
            position: SegmentId {
                generation: 1,
                txid: 1,
            },
            identity: "test".into(),
            label: None,
            incarnation: "[null,null]".into(),
            state: writer::State {
                actor: writer::ActorTable {
                    tenant: "t".into(),
                    app: "a".into(),
                    name: "a".into(),
                    seq: 0,
                    generation: 1,
                    txid: 1,
                    committed_at: 100,
                    rows: Rows {
                        columns: vec![],
                        values: vec![],
                    },
                },
                class: "cart".into(),
                tables: vec!["items".into()],
                emitted_at: 200,
                kind: "state".into(),
                reason: None,
            },
            tables: vec![],
            declarations: Schema::new(),
        };
        // Exercise the writer directly: the shared reader also reserves
        // _app_wk_ names, so a poll would reject this before write_table.
        for names in [
            vec!["_wk_x", "_app_wk_x"],
            vec!["_WK_X", "_APP_WK_X"],
            vec!["id"],
        ] {
            let rows = Rows {
                columns: names.iter().map(|s| (*s).into()).collect(),
                values: vec![vec![SqlValue::Integer(1); names.len()]],
            };
            let registry = target.table("_wk_tables").unwrap();
            let tx = target.client.transaction().await.unwrap();
            let error = write_table(&tx, &db.schema, &registry, &actor, "items", &rows, 1)
                .await
                .unwrap_err()
                .to_string();
            if names.len() == 2 {
                assert!(error.contains("ambiguous column"), "{error}");
                for name in &names {
                    assert!(error.contains(name), "{error}");
                }
            } else {
                assert!(
                    error.contains("missing column declaration for cart.items.id"),
                    "{error}"
                );
            }
            tx.rollback().await.unwrap();
        }
        // A present table with a missing column declaration also returns an error.
        actor.declarations.insert("items".into(), Columns::new());
        let registry = target.table("_wk_tables").unwrap();
        let tx = target.client.transaction().await.unwrap();
        let rows = Rows {
            columns: vec!["id".into()],
            values: vec![],
        };
        let error = write_table(&tx, &db.schema, &registry, &actor, "items", &rows, 1)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("missing column declaration for cart.items.id"),
            "{error}"
        );
        tx.rollback().await.unwrap();
        db.cleanup().await;
    }

    #[tokio::test]
    async fn nul_text_reports_source_and_preserves_committed_rows() {
        let Some(db) = Database::new().await else {
            return;
        };
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        for (txid, value) in [
            (1, "'safe'"),
            (2, "'before' || char(0) || 'after'"),
            (3, "'fixed'"),
        ] {
            snapshot(
                &store,
                "cart",
                "a",
                &format!("CREATE TABLE items(note TEXT); INSERT INTO items VALUES({value})"),
                SegmentId {
                    generation: 1,
                    txid,
                },
            )
            .await;
            if txid == 2 {
                let error = format!("{:#}", run(&db, &store).await.unwrap_err());
                for part in [
                    "U+0000",
                    "actor t/a/cart/a",
                    "table \"items\"",
                    "column \"note\"",
                ] {
                    assert!(error.contains(part), "{error}");
                }
                assert_eq!(seq(&db).await, 1);
                assert_eq!(
                    db.client
                        .query_one("SELECT note FROM cart_items", &[])
                        .await
                        .unwrap()
                        .get::<_, String>(0),
                    "safe"
                );
            } else {
                assert_eq!(run(&db, &store).await.unwrap(), 0);
            }
        }
        assert_eq!(seq(&db).await, 2);
        let rows = db
            .client
            .query("SELECT note FROM cart_items", &[])
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<_, String>(0), "fixed");
        db.cleanup().await;
    }

    #[tokio::test]
    async fn crash_child() {
        let Ok(root) = std::env::var("WASMKEEP_PG_CHILD_ROOT") else {
            return;
        };
        let dsn = std::env::var("WASMKEEP_PG_CHILD_DSN").unwrap();
        let step = std::env::var("WASMKEEP_PG_CHILD_STEP").unwrap();
        let hit: usize = std::env::var("WASMKEEP_PG_CHILD_HIT")
            .unwrap()
            .parse()
            .unwrap();
        let root = Path::new(&root);
        let mut hits = 0;
        let mut checkpoint = |at: &str| {
            if at == step {
                hits += 1;
                if hits == hit {
                    std::fs::write(root.join("ready"), b"ready").unwrap();
                    loop {
                        std::thread::park();
                    }
                }
            }
            Ok(())
        };
        poll_dsn(
            &args(),
            &ordered(&store(&root.join("bucket"))).await,
            "",
            &mut checkpoint,
            1,
            1 << 30,
            &dsn,
        )
        .await
        .unwrap();
        panic!("child did not reach the requested checkpoint");
    }

    #[tokio::test]
    async fn killed_between_batches_and_inside_transaction_resumes_each_row_once() {
        // Each case kills an actual OS process; unwinding cannot finish a commit.
        for (step, hit) in [
            ("listed", 1),
            ("reserved", 1),
            ("data", 1),
            ("head", 1),
            ("before_commit", 1),
            ("advanced", 1),
            ("listed", 2),
            ("reserved", 2),
            ("data", 2),
        ] {
            let Some(db) = Database::new().await else {
                return;
            };
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir(root.path().join("bucket")).unwrap();
            let store = store(&root.path().join("bucket"));
            for name in ["a", "b", "c"] {
                snapshot(&store, "cart", name, "CREATE TABLE items(id INTEGER, note TEXT); INSERT INTO items VALUES(1, 'hello')", SegmentId { generation: 1, txid: 1 }).await;
            }
            let log = std::fs::File::create(root.path().join("child.log")).unwrap();
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "feed::postgres::tests::crash_child",
                    "--nocapture",
                ])
                .env("WASMKEEP_PG_CHILD_ROOT", root.path())
                .env("TMPDIR", root.path())
                .env("WASMKEEP_PG_CHILD_DSN", &db.dsn)
                .env("WASMKEEP_PG_CHILD_STEP", step)
                .env("WASMKEEP_PG_CHILD_HIT", hit.to_string())
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while !root.path().join("ready").exists() {
                if child.try_wait().unwrap().is_some() || tokio::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!(
                        "child failed: {}",
                        std::fs::read_to_string(root.path().join("child.log")).unwrap()
                    );
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if step == "advanced" || hit == 2 {
                assert_eq!(
                    db.client
                        .query_one("SELECT count(*) FROM cart_items", &[])
                        .await
                        .unwrap()
                        .get::<_, i64>(0),
                    1
                );
                assert_eq!(seq(&db).await, 1);
            } else {
                assert_eq!(
                    db.client
                        .query_one("SELECT count(*) FROM _wk_heads", &[])
                        .await
                        .unwrap()
                        .get::<_, i64>(0),
                    0
                );
                assert_eq!(seq(&db).await, 0);
            }
            child.kill().unwrap();
            child.wait().unwrap();
            // Wait for the server to observe the dead connection and its lock.
            for _ in 0..100 {
                if let Ok(target) = TargetDb::open(&db.dsn).await {
                    drop(target);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // Release our probe before the resumed connection takes the lock.
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(run(&db, &store).await.unwrap(), 0);
            let rows = db.client.query("SELECT _wk_name,count(*),min(id) FROM cart_items GROUP BY _wk_name ORDER BY _wk_name", &[]).await.unwrap();
            assert_eq!(rows.len(), 3);
            for (r, name) in rows.iter().zip(["a", "b", "c"]) {
                assert_eq!(r.get::<_, String>(0), name);
                assert_eq!(r.get::<_, i64>(1), 1);
                assert_eq!(r.get::<_, i64>(2), 1);
            }
            assert_eq!(seq(&db).await, 3);
            assert_eq!(run(&db, &store).await.unwrap(), 0);
            assert_eq!(
                seq(&db).await,
                3,
                "unchanged poll must not duplicate a batch"
            );
            db.cleanup().await;
        }
    }

    #[tokio::test]
    async fn additive_columns_type_and_drop_rollback_and_empty_rebase_delete() {
        let Some(db) = Database::new().await else {
            return;
        };
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        let p = |txid| SegmentId {
            generation: 1,
            txid,
        };
        snapshot(
            &store,
            "cart",
            "a",
            "CREATE TABLE items(id INTEGER); INSERT INTO items VALUES(1)",
            p(1),
        )
        .await;
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        snapshot(
            &store,
            "cart",
            "a",
            "CREATE TABLE items(id INTEGER,note TEXT); INSERT INTO items VALUES(2,'new')",
            p(2),
        )
        .await;
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        // An old actor may still lack another actor's newly added column.
        snapshot(
            &store,
            "cart",
            "b",
            "CREATE TABLE items(id INTEGER); INSERT INTO items VALUES(3)",
            p(1),
        )
        .await;
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        let before = seq(&db).await;
        for sql in [
            "CREATE TABLE items(id TEXT,note TEXT); INSERT INTO items VALUES('bad','new')",
            "CREATE TABLE items(id INTEGER)",
            "CREATE TABLE renamed(id INTEGER)",
        ] {
            snapshot(&store, "cart", "a", sql, p(3)).await;
            assert!(format!("{:#}", run(&db, &store).await.unwrap_err()).contains("schema drift"));
            assert_eq!(seq(&db).await, before);
            assert_eq!(
                db.client
                    .query_one("SELECT id FROM cart_items WHERE _wk_name='a'", &[])
                    .await
                    .unwrap()
                    .get::<_, i64>(0),
                2
            );
        }
        snapshot(
            &store,
            "cart",
            "a",
            "CREATE TABLE items(id INTEGER,note TEXT)",
            p(3),
        )
        .await;
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        assert_eq!(
            db.client
                .query_one("SELECT count(*) FROM cart_items WHERE _wk_name='a'", &[])
                .await
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        // A rebase to a lower position must replace, not be rejected as stale.
        let keys: Vec<_> = store.list(None).try_collect().await.unwrap();
        for object in keys {
            store.delete(&object.location).await.unwrap();
        }
        snapshot(
            &store,
            "cart",
            "a",
            "CREATE TABLE items(id INTEGER,note TEXT); INSERT INTO items VALUES(7,'rebased')",
            p(1),
        )
        .await;
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        assert_eq!(
            db.client
                .query_one("SELECT id FROM cart_items", &[])
                .await
                .unwrap()
                .get::<_, i64>(0),
            7
        );
        assert_eq!(
            db.client
                .query_one("SELECT kind FROM _wk_heads WHERE key='cart/a/'", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            "rebase"
        );
        assert_eq!(
            db.client
                .query_one("SELECT kind FROM _wk_heads WHERE key='cart/b/'", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            "deleted"
        );
        let keys: Vec<_> = store.list(None).try_collect().await.unwrap();
        for object in keys {
            store.delete(&object.location).await.unwrap();
        }
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        assert_eq!(
            db.client
                .query_one("SELECT count(*) FROM cart_items", &[])
                .await
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn lock_binding_values_and_identifiers() {
        let Some(db) = Database::new().await else {
            return;
        };
        let target = TargetDb::open(&db.dsn).await.unwrap();
        assert!(format!("{:#}", TargetDb::open(&db.dsn).await.err().unwrap()).contains("locked"));
        drop(target);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        snapshot(&store, "cart", "a", "CREATE TABLE \"odd\"\"table\"(id INTEGER, real REAL, txt TEXT, bytes BLOB, nullable TEXT, _wk_name TEXT); INSERT INTO \"odd\"\"table\" VALUES(-9223372036854775808,1.25,'Québec',X'00ff',NULL,'app')", SegmentId { generation: u64::MAX, txid: 1 }).await;
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        let row = db.client.query_one("SELECT id,real,txt,bytes,nullable,_app_wk_name,_wk_generation::text FROM \"cart_odd\"\"table\"", &[]).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), i64::MIN);
        assert_eq!(row.get::<_, f64>(1), 1.25);
        assert_eq!(row.get::<_, String>(2), "Québec");
        assert_eq!(row.get::<_, Vec<u8>>(3), vec![0, 255]);
        assert_eq!(row.get::<_, Option<String>>(4), None);
        assert_eq!(row.get::<_, String>(5), "app");
        assert_eq!(row.get::<_, String>(6), u64::MAX.to_string());
        let mut other = args();
        other.bucket = "s3://other".into();
        assert!(
            format!(
                "{:#}",
                poll_dsn(&other, &store, "", &mut |_| Ok(()), 1, 1 << 30, &db.dsn)
                    .await
                    .unwrap_err()
            )
            .contains("another bucket or app")
        );
        db.cleanup().await;
    }
    #[tokio::test]
    async fn value_drift_rolls_back_added_column_and_entire_batch() {
        let Some(db) = Database::new().await else {
            return;
        };
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        let p = |txid| SegmentId {
            generation: 1,
            txid,
        };
        for name in ["a", "b"] {
            snapshot(
                &store,
                "cart",
                name,
                "CREATE TABLE items(value); INSERT INTO items VALUES(1)",
                p(1),
            )
            .await;
        }
        assert_eq!(run(&db, &store).await.unwrap(), 0);
        let before = seq(&db).await;
        snapshot(
            &store,
            "cart",
            "a",
            "CREATE TABLE items(value,added TEXT); INSERT INTO items VALUES(2,'new')",
            p(2),
        )
        .await;
        snapshot(
            &store,
            "cart",
            "b",
            "CREATE TABLE items(value); INSERT INTO items VALUES('changed')",
            p(2),
        )
        .await;
        let error = poll_dsn(
            &args(),
            &ordered(&store).await,
            "",
            &mut |_| Ok(()),
            10_000,
            1 << 30,
            &db.dsn,
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("schema drift"));
        assert_eq!(seq(&db).await, before);
        let rows = db
            .client
            .query("SELECT value FROM cart_items ORDER BY _wk_name", &[])
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.get::<_, i64>(0) == 1));
        let exists: bool = db.client.query_one("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=$1 AND table_name='cart_items' AND column_name='added')", &[&db.schema]).await.unwrap().get(0);
        assert!(!exists, "added column must roll back with the failed batch");
        db.cleanup().await;
    }

    #[tokio::test]
    async fn null_state_preserves_an_established_dynamic_type() {
        let Some(db) = Database::new().await else {
            return;
        };
        let root = tempfile::tempdir().unwrap();
        let store = store(root.path());
        for (txid, value) in [(1, "1"), (2, "NULL")] {
            // SQLite BLOB affinity permits integer values. An all-NULL state
            // must retain that established target type rather than guess bytea.
            snapshot(
                &store,
                "cart",
                "a",
                &format!("CREATE TABLE items(value BLOB); INSERT INTO items VALUES({value})"),
                SegmentId {
                    generation: 1,
                    txid,
                },
            )
            .await;
            assert_eq!(run(&db, &store).await.unwrap(), 0);
        }
        assert_eq!(
            db.client
                .query_one("SELECT value FROM cart_items", &[])
                .await
                .unwrap()
                .get::<_, Option<i64>>(0),
            None
        );
        db.cleanup().await;
    }
}
