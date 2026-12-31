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
    /// As [`super::note`], in the target schema.
    async fn note(&self, key: &str) -> anyhow::Result<Option<String>> {
        let table = self.table("_wk_notes")?;
        let there = "SELECT to_regclass($1) IS NOT NULL";
        if !self
            .client
            .query_one(there, &[&table])
            .await?
            .get::<_, bool>(0)
        {
            return Ok(None);
        }
        let noted = format!("SELECT value FROM {table} WHERE key=$1");
        let row = self.client.query_opt(&noted, &[&key]).await?;
        Ok(row.map(|row| row.get(0)))
    }
    /// As [`super::set_note`], in the target schema.
    async fn set_note(&self, key: &str, value: Option<&str>) -> anyhow::Result<()> {
        if self.note(key).await?.as_deref() == value {
            return Ok(());
        }
        let table = self.table("_wk_notes")?;
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {table} (key text PRIMARY KEY, value text NOT NULL)"
        );
        self.client.batch_execute(&create).await?;
        match value {
            Some(value) => {
                let put = format!(
                    "INSERT INTO {table} VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=excluded.value"
                );
                self.client.execute(&put, &[&key, &value]).await?
            }
            None => {
                let forget = format!("DELETE FROM {table} WHERE key=$1");
                self.client.execute(&forget, &[&key]).await?
            }
        };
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
    opener: &history::Opener,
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
    poll_dsn(
        args, store, prefix, opener, checkpoint, max_actors, max_rows, &dsn,
    )
    .await
}

pub(super) const NOTHING_TO_READ: &str = "app is restoring or deleted; poll writes nothing";

#[allow(clippy::too_many_arguments)]
async fn poll_dsn(
    args: &Args,
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    opener: &history::Opener,
    checkpoint: &mut dyn FnMut(&str) -> anyhow::Result<()>,
    max_actors: usize,
    max_rows: usize,
    dsn: &str,
) -> anyhow::Result<i32> {
    let mut db = TargetDb::open(dsn).await?;
    let binding = serde_json::json!({"format":1,"bucket":args.bucket,"prefix":prefix,"tenant":args.app.0,"app":args.app.1}).to_string();
    db.init(&binding).await?;
    let stood = went_back(
        db.note(STANDS).await?,
        opener,
        args.accept_current.as_deref(),
    )
    .await?;
    db.set_note(STANDS, stood.as_deref()).await?;
    let warning = opener.warning().await;
    if db.note(WARNED).await? != warning {
        crate::print_warning(opener).await;
        db.set_note(WARNED, warning.as_deref()).await?;
    }
    let scratch = crate::private_tempdir()?;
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
        eprintln!("{NOTHING_TO_READ}");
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
    let gate = standing::Gate::of(store, &root).await;
    let mut groups = crate::actor_groups::actor_groups_with_errors(store, &history_prefix);
    let mut group = groups.try_next().await?;
    let mut saved = db.next_saved("").await?;
    let mut batch = Vec::new();
    let mut row_bytes = 0usize;
    let mut failed = false;
    let mut provisional = 0;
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
            opener,
            &gate,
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
                provisional += usize::from(actor.identity.starts_with(PROVISIONAL));
                batch.push(actor);
                checkpoint("listed")?;
            }
            Ok(None) => (),
            Err(e) if of_the_app(&e) => return Err(e),
            Err(e) => {
                eprintln!("feed actor left for next poll: {e:#}");
                failed = true;
            }
        }
    }
    if !batch.is_empty() {
        commit(&mut db, batch, checkpoint).await?;
    }
    say_provisional(provisional);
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
mod tests;
