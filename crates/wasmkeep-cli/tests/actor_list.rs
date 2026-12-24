//! `wasmkeep actor list`, run as a binary against a real S3 API: the
//! inventory a sharded map's `check` takes after a restore (ADR 0049,
//! section 9), read from the bucket's listing alone. And what `actor delete`
//! reads from it before it deletes a map's keeper.
//!
//! Skipped unless `WASMKEEP_TEST_S3_BUCKET` names a bucket; endpoint and
//! credentials come from `AWS_*` (see `scripts/s3-suites.sh`). Each run
//! writes under its own prefix.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::process::{Command, Output};
use std::sync::Arc;

use futures_util::TryStreamExt;
use futures_util::future::join_all;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};
use tokio::runtime::Runtime;
use wasmkeep_cluster::state_root::{Family, StateRoot};

/// Only keys we created, even on a partial setup or a failed assertion.
struct Fixtures<'a> {
    rt: &'a Runtime,
    store: &'a Arc<dyn ObjectStore>,
    created: Vec<Path>,
}

impl Fixtures<'_> {
    fn put(&mut self, puts: &[(Path, PutPayload)]) -> object_store::Result<()> {
        for chunk in puts.chunks(32) {
            // Drain the whole chunk before returning an error.
            let writes = chunk.iter().map(|(path, body)| {
                self.store
                    .put_opts(path, body.clone(), PutMode::Create.into())
            });
            let results = self.rt.block_on(join_all(writes));
            let mut error = None;
            for ((path, _), result) in chunk.iter().zip(results) {
                match result {
                    Ok(_) => self.created.push(path.clone()),
                    Err(e) => error = Some(e),
                }
            }
            if let Some(e) = error {
                return Err(e);
            }
        }
        Ok(())
    }
}

impl Drop for Fixtures<'_> {
    fn drop(&mut self) {
        let mut failed = false;
        for chunk in self.created.chunks(32) {
            let results = self
                .rt
                .block_on(join_all(chunk.iter().map(|path| self.store.delete(path))));
            for result in results {
                if let Err(e) = result {
                    eprintln!("fixture cleanup failed: {e}");
                    failed = true;
                }
            }
        }
        assert!(
            !failed || std::thread::panicking(),
            "fixture cleanup failed"
        );
    }
}

#[test]
fn partial_setup_leaves_only_the_preexisting_key() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let existing = Path::from("test/existing");
    rt.block_on(store.put(&existing, "old".into())).unwrap();
    {
        let mut fixtures = Fixtures {
            rt: &rt,
            store: &store,
            created: Vec::new(),
        };
        assert!(
            fixtures
                .put(&[
                    (existing, "replacement".into()),
                    (Path::from("test/new"), "new".into())
                ])
                .is_err()
        );
    }
    assert_eq!(
        rt.block_on(keys(&store, "test")),
        [("test/existing".into(), 3)]
    );
}

fn list(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(["actor", "list"])
        .args(args)
        .output()
        .unwrap()
}

/// Its standard output, the command having succeeded.
fn ok(out: &Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn json(out: &Output) -> serde_json::Value {
    serde_json::from_str(&ok(out)).unwrap()
}

/// Every key under `prefix`, with its size: what a read-only command
/// leaves as it found it.
async fn keys(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<(String, u64)> {
    let mut keys: Vec<(String, u64)> = store
        .list(Some(&Path::from(prefix)))
        .map_ok(|m| (m.location.to_string(), m.size))
        .try_collect()
        .await
        .unwrap();
    keys.sort();
    keys
}

/// The actors of a class are the folders of its history, written as a
/// node writes them (each name encoded, then the object path's own
/// escaping); other classes, other apps and a shortened name stay out, a
/// listing longer than one page is read whole, and nothing is written.
#[test]
fn list_reads_the_actors_of_a_class_from_a_real_bucket() {
    let Ok(bucket) = std::env::var("WASMKEEP_TEST_S3_BUCKET") else {
        eprintln!("WASMKEEP_TEST_S3_BUCKET not set; skipping");
        return;
    };
    let prefix = format!("actor-list-{:016x}/team%blue", getrandom::u64().unwrap());
    let url = format!("s3://{bucket}/{prefix}");
    let store: Arc<dyn ObjectStore> = Arc::new(
        object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(&bucket)
            .build()
            .unwrap(),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let shop = StateRoot::new(&prefix, "acme", "shop");
    let blog = StateRoot::new(&prefix, "acme", "blog");
    // An actor's history: one object in its folder, as a node uploads it.
    let history = |root: &StateRoot, class: &str, name: &str| {
        let encoded = wasmkeep_storage::encode_segment(name);
        let key = root.bucket_key(
            Family::History,
            &format!(
                "{class}/{encoded}/wal/0000000000000001-0000000000000001-0000000000000000.ltx"
            ),
        );
        (Path::from(key), PutPayload::from_static(b"ltx"))
    };
    let mut puts = Vec::new();
    for name in [
        "room/a%b", "users", "users.0", "users.1", "users.2", "users.10", "users.02", "users.x",
        "Room", "people.7",
    ] {
        puts.push(history(&shop, "kv", name));
    }
    // Past the first page of a listing (1,000 keys on S3): every page is read.
    let bulk: Vec<String> = (0..1_001).map(|n| format!("bulk-{n:04}")).collect();
    for name in &bulk {
        puts.push(history(&shop, "big", name));
    }
    puts.push(history(&shop, "other", "users.5"));
    puts.push(history(&blog, "kv", "users.99"));
    puts.push(history(&shop, "long", &"x".repeat(400)));
    let mut fixtures = Fixtures {
        rt: &rt,
        store: &store,
        created: Vec::new(),
    };
    fixtures.put(&puts).unwrap();
    let before = rt.block_on(keys(&store, &prefix));
    assert_eq!(before.len(), 10 + 1_001 + 3);

    // The class's actors, in name order, decoded.
    let all = [
        "Room", "people.7", "room/a%b", "users", "users.0", "users.02", "users.1", "users.10",
        "users.2", "users.x",
    ];
    let out = list(&["acme/shop", "kv", "--bucket", &url]);
    assert_eq!(ok(&out).lines().collect::<Vec<_>>(), all);
    let j = json(&list(&["acme/shop", "kv", "--bucket", &url, "--json"]));
    assert_eq!(j, serde_json::json!({ "class": "kv", "actors": all }));

    // A map's shards, by number, and the highest.
    let out = list(&["acme/shop", "kv", "--bucket", &url, "--map", "users"]);
    assert_eq!(
        ok(&out).lines().collect::<Vec<_>>(),
        ["users.0", "users.1", "users.2", "users.10", "highest: 10"]
    );
    let j = json(&list(&[
        "acme/shop",
        "kv",
        "--bucket",
        &url,
        "--map",
        "users",
        "--json",
    ]));
    assert_eq!(
        j,
        serde_json::json!({ "class": "kv", "map": "users", "shards": ["users.0", "users.1", "users.2", "users.10"], "highest": 10 })
    );
    let out = list(&["acme/shop", "kv", "--bucket", &url, "--map", "nothing"]);
    assert_eq!(
        ok(&out),
        "highest: none (no shard of nothing in the bucket)\n"
    );
    let j = json(&list(&[
        "acme/shop",
        "kv",
        "--bucket",
        &url,
        "--map",
        "nothing",
        "--json",
    ]));
    assert_eq!(j["shards"], serde_json::json!([]));
    assert!(j["highest"].is_null(), "{j}");

    // Another app's actors of the same class stay out of it, and back.
    let out = list(&["acme/blog", "kv", "--bucket", &url]);
    assert_eq!(ok(&out), "users.99\n");

    // A listing of more than one page.
    let out = list(&["acme/shop", "big", "--bucket", &url]);
    assert_eq!(ok(&out).lines().collect::<Vec<_>>(), bulk);

    // A class with no history: nothing, and no error.
    let out = list(&["acme/shop", "empty", "--bucket", &url]);
    assert_eq!(ok(&out), "");
    let out = list(&["acme/shop", "empty", "--bucket", &url, "--map", "users"]);
    assert_eq!(
        ok(&out),
        "highest: none (no shard of users in the bucket)\n"
    );

    // A name shortened with a hash cannot be read back: an error, never a
    // shorter list.
    let out = list(&["acme/shop", "long", "--bucket", &url]);
    assert!(
        !out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("shortened with a hash"), "{err}");

    // It reads only.
    assert_eq!(rt.block_on(keys(&store, &prefix)), before);
}

/// The only snapshot of an actor of class `kv` whose database `sql` made.
fn snapshot(name: &str, sql: &[&str]) -> PutPayload {
    let dir = tempfile::tempdir().unwrap();
    let state = wasmkeep_storage::StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: "acme".into(),
    };
    let config = wasmkeep_storage::StorageConfig::new(dir.path());
    let mut db = wasmkeep_storage::Storage::new(config, state)
        .open("kv", name)
        .unwrap();
    for sql in sql {
        db.exec(sql, &[]).unwrap();
    }
    db.start_capture().unwrap();
    db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap().into()
}

/// The keeper of a map with a shard that is still there is not deleted, however
/// many objects come before that shard in the listing, nor while a restore of that
/// shard waits.
#[test]
fn a_keeper_is_not_deleted_before_its_shards_on_a_real_bucket() {
    let Ok(bucket) = std::env::var("WASMKEEP_TEST_S3_BUCKET") else {
        eprintln!("WASMKEEP_TEST_S3_BUCKET not set; skipping");
        return;
    };
    let rt = Runtime::new().unwrap();
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .build()
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);
    let prefix = format!(
        "actor-delete-{}",
        wasmkeep_cluster::control::new_request_id()
    );
    let root = StateRoot::new(&prefix, "acme", "shop");
    let at = |name: &str, object: &str| {
        let name = wasmkeep_storage::encode_segment(name);
        Path::from(root.bucket_key(Family::History, &format!("kv/{name}/{object}")))
    };
    let object =
        wasmkeep_cluster::replication::snapshot_key(wasmkeep_cluster::replication::SegmentId {
            generation: 1,
            txid: 1,
        });
    let keeper = [
        "CREATE TABLE wasmkeep_shard_keeper (id INTEGER)",
        "INSERT INTO wasmkeep_shard_keeper VALUES (1)",
    ];
    let mut puts = vec![(at("Users", &object), snapshot("Users", &keeper))];
    let shard = snapshot("Users.9", &["CREATE TABLE t (a)"]);
    puts.push((at("Users.9", &object), shard));
    // More than a page of an actor that is no shard, between the two.
    puts.extend((0..1_005).map(|n| (at("Users.1x", &format!("{n:04}")), "x".into())));
    let mut fixtures = Fixtures {
        rt: &rt,
        store: &store,
        created: Vec::new(),
    };
    fixtures.put(&puts).unwrap();
    let url = format!("s3://{bucket}/{prefix}");
    let delete = |more: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["actor", "delete", "kv/Users", "--app", "acme/shop"])
            .args(["--bucket", &url, "--no-wait"])
            .args(more)
            .output()
            .unwrap()
    };
    let requests = || {
        let all = rt.block_on(keys(&store, &prefix)).into_iter();
        all.filter(|(key, _)| key.contains("/deletes/")).count()
    };
    let refused = delete(&[]);
    let said = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(!refused.status.success(), "{said}");
    assert!(said.contains("kv/Users.9 is still there"), "{said}");
    assert_eq!(requests(), 0);
    // The shard is gone, and a restore of it waits, then ends.
    rt.block_on(store.delete(&at("Users.9", &object))).unwrap();
    let relative = StateRoot::new("", "acme", "shop");
    let id = "0123456789abcdef";
    let request = wasmkeep_cluster::control::checked_restore_key(&relative, "kv", "Users.9", id);
    let request = root.whole(&request.unwrap());
    rt.block_on(store.put(&Path::from(request.as_str()), "".into()))
        .unwrap();
    let refused = delete(&[]);
    let said = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(!refused.status.success(), "{said}");
    assert!(said.contains("brings back kv/Users.9 has not"), "{said}");
    assert_eq!(requests(), 0);
    ok(&delete(&["--accept-orphans"]));
    assert_eq!(requests(), 1);
    let ended = Path::from(format!("{request}.refused"));
    rt.block_on(store.put(&ended, "".into())).unwrap();
    ok(&delete(&[]));
    assert_eq!(requests(), 2);
    for (key, _) in rt.block_on(keys(&store, &prefix)) {
        rt.block_on(store.delete(&Path::from(key))).unwrap();
    }
    fixtures.created.clear();
}
