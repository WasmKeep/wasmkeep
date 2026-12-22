//! The commands that read an app's history without a lease, on an app that is
//! encrypted in the bucket (ADR 0051), as an operator runs them: with its
//! secrets key, without one, and with another.
#![allow(clippy::unwrap_used)] // test code

use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;

use futures_util::TryStreamExt as _;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_server::state_keys::Use;
use wasmkeep_storage::{SqlValue, StateDir, Storage, StorageConfig};

#[path = "support/sealed_app.rs"]
mod sealed_app;
use sealed_app::{seal_app, secrets_key};

/// What the actor stores.
const MARKER: &str = "the-patients-name";

/// Runs a command with `dir` for its temporary files.
fn wasmkeep(dir: &Path, args: &[&str]) -> (Output, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(args)
        .env("TMPDIR", dir)
        .output()
        .unwrap();
    let text = [out.stdout.clone(), out.stderr.clone()].concat();
    let text = String::from_utf8(text).unwrap();
    // The commands' own words, to read with --no-capture.
    println!("$ wasmkeep {}\n{text}", args.join(" "));
    (out, text)
}

fn left(dir: &Path) -> Vec<std::path::PathBuf> {
    let read = std::fs::read_dir(dir).unwrap();
    read.map(|entry| entry.unwrap().path()).collect()
}

/// One actor, `cart/alice`, at its first snapshot.
async fn write_actor(store: &Arc<dyn ObjectStore>, root: &StateRoot) {
    let dir = tempfile::tempdir().unwrap();
    let place = StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: root.tenant().into(),
    };
    let storage = Storage::new(StorageConfig::new(dir.path()), place);
    let mut db = storage.open("cart", "alice").unwrap();
    db.exec("CREATE TABLE items(name TEXT)", &[]).unwrap();
    let value = SqlValue::Text(MARKER.into());
    db.exec("INSERT INTO items VALUES(?)", &[value]).unwrap();
    db.start_capture().unwrap();
    let ltx = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let object = snapshot_key(SegmentId {
        generation: 1,
        txid: 1,
    });
    let at = root.bucket_key(Family::History, &format!("cart/alice/{object}"));
    let at = object_store::path::Path::from(at);
    store.put(&at, ltx.into()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_a_sealed_app_is_read_with_its_key_alone() {
    let Ok(bucket) = std::env::var("WASMKEEP_TEST_S3_BUCKET") else {
        eprintln!("WASMKEEP_TEST_S3_BUCKET not set; skipping");
        return;
    };
    let id = wasmkeep_cluster::control::new_request_id();
    let prefix = format!("sealed-readers-{id}");
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .build()
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);
    let url = format!("s3://{bucket}/{prefix}");
    let files = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(files.path(), "key");
    let (_, other) = secrets_key(files.path(), "other");
    let [file, other] = [&file, &other].map(|f| f.to_str().unwrap());

    let plain = StateRoot::new(&prefix, "acme", "plain");
    let sealed = StateRoot::new(&prefix, "acme", "shop");
    for root in [&plain, &sealed] {
        write_actor(&store, root).await;
    }
    seal_app(&store, &sealed, &key, Use::SealedOnly).await;

    // What each prints on the app, and the paths it writes at.
    let work = tempfile::tempdir().unwrap();
    let at = |name: &str| work.path().join(name).to_str().unwrap().to_owned();
    let (db, out, state, tmp) = (at("a.db"), at("out"), at("state"), at("tmp"));
    std::fs::create_dir(&tmp).unwrap();
    let tmp = Path::new(&tmp);
    let commands = |app: &str| {
        let args = [
            format!("actor export {app} cart/alice --output {db}"),
            format!("actor history {app} cart/alice --deep"),
            format!("feed {app} --to parquet --out {out} --state {state}"),
        ]
        .map(|line| line.split(' ').map(str::to_owned).collect::<Vec<_>>());
        let query = "SELECT name FROM items";
        let sql = ["actor", "sql", app, "cart/alice", query].map(str::to_owned);
        let mut all = args.to_vec();
        all.push(sql.to_vec());
        for args in &mut all {
            args.extend(["--bucket".into(), url.clone()]);
        }
        all
    };
    let run = |args: &[String], more: &[&str]| {
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        wasmkeep(tmp, &[&args[..], more].concat())
    };

    for args in commands("acme/shop") {
        for given in [&[][..], &["--secrets-key", other]] {
            let (ran, text) = run(&args, given);
            assert_eq!(ran.status.code(), Some(1), "{text}");
            assert!(ran.stdout.is_empty(), "{text}");
            assert!(text.contains(key.id()), "{text}");
            assert!(text.contains("--secrets-key"), "{text}");
            assert!(!text.contains(MARKER), "{text}");
            assert_eq!(left(work.path()), [tmp], "a file was written");
            assert!(left(tmp).is_empty(), "a file was left");
        }
    }
    // The key file's own rule, as `serve --secrets-key` has it.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let open = files.path().join("open");
        std::fs::copy(file, &open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o644)).unwrap();
        let given = ["--secrets-key", open.to_str().unwrap()];
        for args in commands("acme/shop") {
            let (ran, text) = run(&args, &given);
            assert!(
                !ran.status.success() && text.contains("chmod 600"),
                "{text}"
            );
        }
    }

    // With the key, what an app that is not sealed says of the same actor.
    for (args, same) in commands("acme/shop")
        .iter()
        .zip(commands("acme/plain").iter())
    {
        let mut said = Vec::new();
        for (args, more) in [(args, &["--secrets-key", file][..]), (same, &[])] {
            let (ran, text) = run(args, more);
            assert!(ran.status.success(), "{text}");
            #[cfg(unix)]
            if args[1] == "export" || (args[0] == "feed" && !more.is_empty()) {
                use std::os::unix::fs::PermissionsExt as _;
                let written = if args[1] == "export" { &db } else { &out };
                let mode = std::fs::metadata(written).unwrap().permissions().mode();
                assert_eq!(mode & 0o077, 0, "{written}");
            }
            if args[1] == "export" {
                let read =
                    wasmkeep_storage::readonly::query(Path::new(&db), "SELECT name FROM items");
                assert_eq!(read.unwrap().values[0][0], SqlValue::Text(MARKER.into()));
                std::fs::remove_file(&db).unwrap();
            }
            if args[0] == "feed" {
                for dir in [&out, &state] {
                    std::fs::remove_dir_all(dir).unwrap();
                }
            }
            // Objects are listed with their own dates and sizes.
            let line = |l: &&str| !l.contains("landed_at") && !l.contains("\"bytes\"");
            said.push(text.lines().filter(line).collect::<Vec<_>>().join("\n"));
            assert!(left(tmp).is_empty(), "a file was left");
        }
        assert_eq!(said[0], said[1]);
        assert_eq!(said[0].contains(MARKER), args[1] == "sql", "{}", said[0]);
    }

    let root = object_store::path::Path::from(prefix.as_str());
    let listed: Vec<_> = store.list(Some(&root)).try_collect().await.unwrap();
    for one in listed {
        store.delete(&one.location).await.unwrap();
    }
}
