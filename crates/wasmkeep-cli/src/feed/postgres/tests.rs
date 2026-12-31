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
        secrets_keys: vec![],
        accept_current: None,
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
        let base = crate::skips::var("WASMKEEP_TEST_POSTGRES_URL")?;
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
    poll_dsn(
        &args(),
        &store,
        "",
        &plain(&store),
        &mut |_| Ok(()),
        1,
        1 << 30,
        &db.dsn,
    )
    .await
}
/// For an app that is not sealed.
fn plain(store: &Arc<dyn ObjectStore>) -> history::Opener {
    let app = args().app;
    let root = wasmkeep_cluster::state_root::StateRoot::new("", app.0, app.1);
    history::Opener::new(store, &root, Vec::new())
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
    let bucket = store(&root.join("bucket"));
    poll_dsn(
        &args(),
        &ordered(&bucket).await,
        "",
        &plain(&bucket),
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
            snapshot(
                &store,
                "cart",
                name,
                "CREATE TABLE items(id INTEGER, note TEXT); INSERT INTO items VALUES(1, 'hello')",
                SegmentId {
                    generation: 1,
                    txid: 1,
                },
            )
            .await;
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
            poll_dsn(
                &other,
                &store,
                "",
                &plain(&store),
                &mut |_| Ok(()),
                1,
                1 << 30,
                &db.dsn
            )
            .await
            .unwrap_err()
        )
        .contains("another bucket or app")
    );
    db.cleanup().await;
}
/// With its key, its rows; one of its objects without the app's keys stops
/// the poll, and no actor of the batch is written.
#[tokio::test]
async fn a_sealed_app_is_written_with_its_key_alone() {
    use wasmkeep_cluster::state_root::StateRoot;
    use wasmkeep_server::state_keys::Use;
    let Some(db) = Database::new().await else {
        return;
    };
    let source: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let at = SegmentId {
        generation: 1,
        txid: 1,
    };
    for name in ["a", "b"] {
        let sql = format!("CREATE TABLE items(v TEXT);INSERT INTO items VALUES('{name}')");
        snapshot(&source, "c", name, &sql, at).await;
    }
    let first = Key::from(format!("state/t/a/actors/c/a/{}", snapshot_key(at)));
    let plain = source.get(&first).await.unwrap().bytes().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = StateRoot::new("", "t", "a");
    let (key, _) = poll_tests::sealed::secrets_key(dir.path(), "key");
    poll_tests::sealed::seal_app(&source, &root, &key, Use::Sealed).await;
    let poll = async |source: &Arc<dyn ObjectStore>| {
        let opener = history::Opener::new(source, &root, vec![key.clone()]);
        opener.look().await?;
        let args = args();
        let last = &mut |_: &str| Ok(());
        poll_dsn(&args, source, "", &opener, last, 10, 1 << 30, &db.dsn).await
    };

    // Its keys gone, and one actor plain.
    let lost = ordered(&source).await;
    lost.put(&first, plain.into()).await.unwrap();
    let folder = Key::from("formats/t/a/state-keys");
    let keys: Vec<_> = lost.list(Some(&folder)).try_collect().await.unwrap();
    for one in keys {
        lost.delete(&one.location).await.unwrap();
    }
    let e = poll(&lost).await.unwrap_err();
    assert!(e.to_string().contains("is sealed"), "{e:#}");
    assert_eq!(seq(&db).await, 0);

    let noted = async |key: &str| {
        let of = "SELECT value FROM _wk_notes WHERE key=$1";
        let row = db.client.query_opt(of, &[&key]).await.unwrap();
        row.map(|row| row.get::<_, String>(0))
    };
    // Said, and remembered: a key was given, and nothing says "sealed".
    assert!(
        noted(WARNED)
            .await
            .unwrap()
            .contains("a secrets key was given")
    );
    assert_eq!(noted(STANDS).await, None);
    assert_eq!(poll(&source).await.unwrap(), 0);
    assert_eq!(noted(WARNED).await, None);
    assert_eq!(noted(STANDS).await.unwrap(), "[0,0,false]");
    // Gone since: this schema saw it.
    let e = poll(&lost).await.unwrap_err();
    assert!(e.to_string().contains("no longer says so"), "{e:#}");
    // Nor is a denied look a line that went back.
    let denied: Arc<dyn ObjectStore> = Arc::new(poll_tests::CountingGets::denying(&source));
    let opener = history::Opener::new(&denied, &root, Vec::new());
    opener.look().await.unwrap();
    let last = &mut |_: &str| Ok(());
    let keyless = args();
    let e = poll_dsn(&keyless, &denied, "", &opener, last, 10, 1 << 30, &db.dsn);
    let e = e.await.unwrap_err().to_string();
    assert!(e.contains("may not read formats/t/a/state-keys/"), "{e}");
    assert!(!e.contains("went back") && !e.contains("deleted"), "{e}");
    let rows = db.client.query("SELECT v FROM c_items ORDER BY v", &[]);
    let rows: Vec<String> = rows.await.unwrap().iter().map(|r| r.get(0)).collect();
    assert_eq!(rows, ["a", "b"]);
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
        &plain(&store),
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

#[tokio::test]
async fn trial_refuses_postgres_before_reading_the_dsn() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &"apps/t/a/current".into(),
            b"wasmkeep-trial 1 run-1 123 abc 4\n".to_vec().into(),
        )
        .await
        .unwrap();
    let mut command = args();
    command.dsn_env = None;
    let why = crate::feed::poll(&command, &store, "").await.unwrap_err();
    assert!(why.to_string().contains("trial"), "{why:#}");
    // An app that is being restored or was deleted is no error, a trial or not.
    for marker in ["restoring", "deleted"] {
        let path = object_store::path::Path::from(format!("apps/t/a/{marker}"));
        store.put(&path, b"x".to_vec().into()).await.unwrap();
        assert_eq!(crate::feed::poll(&command, &store, "").await.unwrap(), 2);
        store.delete(&path).await.unwrap();
    }
}
