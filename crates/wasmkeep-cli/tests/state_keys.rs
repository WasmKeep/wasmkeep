//! `wasmkeep state` and a change of secrets key, on an app with data keys
//! (ADR 0051), through the bucket: the commands as an operator runs them.
#![allow(clippy::unwrap_used)] // test code

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use futures_util::TryStreamExt as _;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_server::sealed::{ObjectName, seal};
use wasmkeep_server::secret_store::SecretStore;
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{Current, StateKeys, Use};

fn wasmkeep(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
        .args(args)
        .output()
        .unwrap()
}

/// What a command printed, and whether it went well.
fn said(args: &[&str]) -> (bool, String) {
    let out = wasmkeep(args);
    let text = [out.stdout, out.stderr].concat();
    let text = String::from_utf8(text).unwrap();
    // The commands' own words, to read with --no-capture.
    println!("$ wasmkeep {}\n{text}", args.join(" "));
    (out.status.success(), text)
}

struct Cluster {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    url: String,
    dir: tempfile::TempDir,
}

impl Cluster {
    /// `None` without a bucket to test on.
    fn new() -> Option<Self> {
        let Ok(bucket) = std::env::var("WASMKEEP_TEST_S3_BUCKET") else {
            eprintln!("WASMKEEP_TEST_S3_BUCKET not set; skipping");
            return None;
        };
        let id = wasmkeep_cluster::control::new_request_id();
        let prefix = format!("state-keys-{id}");
        let store = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(&bucket)
            .build()
            .unwrap();
        Some(Self {
            store: Arc::new(store),
            url: format!("s3://{bucket}/{prefix}"),
            prefix,
            dir: tempfile::tempdir().unwrap(),
        })
    }

    /// A new secrets key, and its file.
    fn secrets_key(&self, name: &str) -> (SecretsKey, PathBuf) {
        let path = self.dir.path().join(name);
        let key = SecretsKey::generate().unwrap();
        key.write_new(&path).unwrap();
        (key, path)
    }

    fn app(&self, app: &str) -> StateKeys {
        StateKeys::new(Arc::clone(&self.store), &self.prefix, "acme", app)
    }

    /// An app sealed under `key`, as `state seal` will leave it.
    async fn sealed(&self, app: &str, key: &SecretsKey) -> StateKeys {
        // Every app that is sealed has a floor by then.
        let floors = ObjectStoreBucket::new(Arc::clone(&self.store), self.prefix.clone());
        let floor = floor::relative_key("acme", app);
        let raised = floor::raise(&floors, &floor, floor::ABSENT).await;
        raised.unwrap();
        let app = self.app(app);
        let keys = std::slice::from_ref(key);
        app.first(keys).await.unwrap();
        let [from, to] = [Use::Unused, Use::Sealed].map(|used| Current {
            number: 0,
            oldest: 0,
            used,
        });
        app.advance(keys, from, to).await.unwrap();
        app
    }

    async fn clean(&self) {
        let root = object_store::path::Path::from(self.prefix.as_str());
        let listed: Vec<_> = self.store.list(Some(&root)).try_collect().await.unwrap();
        for one in listed {
            self.store.delete(&one.location).await.unwrap();
        }
    }
}

fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// `state status` with and without a key, in words and in JSON; no key in any
/// of it, nor of the secrets key's file.
#[tokio::test(flavor = "multi_thread")]
async fn s3_a_status_never_shows_a_key() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let (key, file) = cluster.secrets_key("key");
    let app = cluster.sealed("shop", &key).await;
    let keys = std::slice::from_ref(&key);
    let first = app.read(keys, 0).await.unwrap();
    app.rotate(keys, 0).await.unwrap();
    let root = StateRoot::new(&cluster.prefix, "acme", "shop");
    for (n, sealed) in [(1, false), (2, true)] {
        let object = format!("wal/{n:016x}");
        let name = ObjectName::history(&root, "cart", "78", &object);
        let mut body = b"LTX1 and a file".to_vec();
        if sealed {
            body = seal(&first, &name, body).unwrap();
        }
        let at = root.bucket_key(Family::History, &format!("cart/78/{object}"));
        let at = object_store::path::Path::from(at);
        cluster.store.put(&at, body.into()).await.unwrap();
    }
    let of = ["--bucket", &cluster.url, "--app", "acme/shop"];
    let status = |more: &[&str]| said(&[&["state", "status"], &of[..], more].concat());
    let with_key = ["--secrets-key", text(&file)];

    let mut shown = Vec::new();
    let (good, blind) = status(&[]);
    assert!(good && blind.contains("acme/shop: sealed;"), "{blind}");
    assert!(blind.contains("age unknown") && blind.contains("Not checked:"));
    let (good, whole) = status(&[&with_key[..], &["--history"]].concat());
    assert!(good && whole.contains("(authentic)"), "{whole}");
    assert!(whole.contains("data key 1 (current): age 0 min"), "{whole}");
    assert!(whole.contains("history: 2 object(s), 1 plain"), "{whole}");
    assert!(whole.contains("sealed under data key 0: 1"), "{whole}");
    assert!(!whole.contains("Not checked:"), "{whole}");
    let (good, json) = status(&[&with_key[..], &["--history", "--json"]].concat());
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert!(good && parsed["sealed"] == true, "{json}");
    assert_eq!(parsed["history"]["plain"], 1);
    assert_eq!(parsed["data_keys"][0]["wrapped_under"][0]["state"], "opens");
    shown.extend([blind, whole, json]);

    // Damaged: said, and an error, with a key and without.
    let line = format!("{}/formats/acme/shop/state-keys/current", cluster.prefix);
    let line = object_store::path::Path::from(line);
    cluster.store.delete(&line).await.unwrap();
    for more in [&[][..], &with_key[..], &["--json"]] {
        let (good, lost) = status(more);
        assert!(!good && lost.contains("current is missing"), "{lost}");
        shown.push(lost);
    }
    let (good, none) = said(&[
        "state",
        "status",
        "--bucket",
        &cluster.url,
        "--app",
        "acme/none",
    ]);
    assert!(good && none.contains("acme/none: not sealed"), "{none}");

    // A data key is known here by what `ring` cannot show: the hex of the
    // wrapped copies and of the key file must not be there, nor `Debug` bytes.
    let file = std::fs::read_to_string(&file).unwrap();
    let mut secret = vec![file.trim().to_owned()];
    let folder = format!("{}/formats/acme/shop/state-keys", cluster.prefix);
    let folder = object_store::path::Path::from(folder);
    let listed = cluster.store.list(Some(&folder));
    for one in listed.try_collect::<Vec<_>>().await.unwrap() {
        if one.location.extension() == Some(key.id()) {
            let body = cluster.store.get(&one.location).await.unwrap();
            let body = body.bytes().await.unwrap();
            let body = std::str::from_utf8(&body).unwrap();
            secret.extend(body.lines().skip(2).map(str::to_owned));
        }
    }
    assert_eq!(secret.len(), 1 + 2 * 2);
    for secret in secret {
        for at in 0..secret.len() - 16 {
            let part = &secret[at..at + 16];
            assert!(!shown.iter().any(|shown| shown.contains(part)), "a key");
        }
    }
    cluster.clean().await;
}

/// A change of secrets key over every app under the prefix: one with secrets
/// and data keys, one with data keys alone, one deleted. The finish is refused
/// while the old key is all that opens one, as after an older `rotate-key`.
#[tokio::test(flavor = "multi_thread")]
async fn s3_a_change_of_secrets_key_keeps_every_data_key() {
    let Some(cluster) = Cluster::new() else {
        return;
    };
    let (old, old_file) = cluster.secrets_key("old");
    let (new, new_file) = cluster.secrets_key("new");
    let [old, new] = [[old], [new]];
    let secrets = SecretStore::new(Arc::clone(&cluster.store), &cluster.prefix, "acme", "both");
    let set = async |keys: &[SecretsKey]| {
        let both = [old[0].clone(), new[0].clone()];
        let changed = secrets.change(&both, &keys[0], |s| s.set("api", "A", "v"));
        changed.await.unwrap().unwrap()
    };
    set(&old).await;
    let mut apps = Vec::new();
    for app in ["both", "bare", "gone"] {
        apps.push(cluster.sealed(app, &old[0]).await);
    }
    apps[1].rotate(&old, 0).await.unwrap();
    let tombstone = format!("{}/apps/acme/gone/deleted", cluster.prefix);
    let tombstone = object_store::path::Path::from(tombstone);
    cluster.store.put(&tombstone, "x".into()).await.unwrap();

    let all = ["secrets", "rotate-key", "--bucket", &cluster.url, "--all"];
    let keep = ["--new-key", text(&new_file)];
    let finish = [&all[..], &keep, &["--finish"]].concat();
    // What an older `rotate-key` does: the secrets, and nothing else.
    set(&new).await;
    let (good, refused) = said(&finish);
    assert!(!good && refused.contains("KEEP THE OLD KEY"), "{refused}");
    assert!(
        refused.contains("3 of 3 app(s) did not finish"),
        "{refused}"
    );
    for app in &apps {
        app.read(&old, 0).await.unwrap();
    }

    let nodes = ["--key", text(&old_file), "--nodes-have-new-key"];
    let (good, rotated) = said(&[&all[..], &keep, &nodes].concat());
    assert!(good, "{rotated}");
    assert!(
        rotated.contains("acme/bare: 2 data key(s) wrapped"),
        "{rotated}"
    );
    assert!(rotated.contains("NOT WITH AN OLDER ONE"), "{rotated}");
    for app in &apps {
        app.read(&new, 0).await.unwrap();
        app.read(&old, 0).await.unwrap();
    }

    let (good, finished) = said(&finish);
    assert!(good, "{finished}");
    assert!(
        finished.contains("Backups made before this change"),
        "{finished}"
    );
    for app in &apps {
        app.read(&new, 0).await.unwrap();
        assert!(app.read(&old, 0).await.is_err());
        assert!(app.read_current(&new).await.unwrap().is_some());
    }
    cluster.clean().await;
}

/// The last step without the permission to delete, as S3 says it: a 200 to a
/// delete of several objects, with an error for the one. The command names the
/// permission and the way on, every data key still opens with both keys, and
/// with the permission it ends. By a policy of moto's bucket, in
/// `scripts/s3-suites.sh`, last.
#[tokio::test(flavor = "multi_thread")]
async fn moto_a_finish_that_may_not_delete_says_what_to_do() {
    if std::env::var_os("WASMKEEP_TEST_MOTO_POLICY").is_none() {
        eprintln!("WASMKEEP_TEST_MOTO_POLICY not set; skipping");
        return;
    }
    let cluster = Cluster::new().unwrap();
    let (old, old_file) = cluster.secrets_key("old");
    let (new, new_file) = cluster.secrets_key("new");
    let [old, new] = [[old], [new]];
    let app = cluster.sealed("shop", &old[0]).await;
    app.wrap_again(&old, &new[0]).await.unwrap();
    let bucket = std::env::var("WASMKEEP_TEST_S3_BUCKET").unwrap();
    let endpoint = std::env::var("AWS_ENDPOINT").unwrap();
    let policy = async |body: Option<String>| {
        let url = format!("{}/{bucket}?policy", endpoint.trim_end_matches('/'));
        let http = reqwest::Client::new();
        let sent = match body {
            Some(body) => http.put(url).body(body),
            None => http.delete(url),
        };
        let answer = sent.send().await.unwrap();
        assert!(answer.status().is_success(), "{}", answer.status());
    };
    let folder = format!("{}/formats/acme/shop/state-keys", cluster.prefix);
    let deny = serde_json::json!({"Version": "2012-10-17", "Statement": [{
        "Effect": "Deny", "Principal": "*", "Action": "s3:DeleteObject",
        "Resource": format!("arn:aws:s3:::{bucket}/{folder}/*"),
    }]});
    let finish = [
        "secrets",
        "rotate-key",
        "--finish",
        "--bucket",
        &cluster.url,
        "--app",
        "acme/shop",
        "--new-key",
        text(&new_file),
    ];
    policy(Some(deny.to_string())).await;
    let (good, stopped) = said(&finish);
    policy(None).await;
    assert!(!good, "{stopped}");
    for part in [
        &*format!("may not delete {folder}/"),
        "0 copy(ies) of data keys were deleted",
        "KEEP BOTH KEY FILES",
        "run it again with the same --new-key",
        &*format!("formats/acme/shop/state-keys-retired/{}", old[0].id()),
        "Keep every key file, the old one too",
    ] {
        assert!(stopped.contains(part), "{part}: {stopped}");
    }
    for keys in [&old, &new] {
        app.read(keys, 0).await.unwrap();
    }
    // The other way is refused until this one has ended, as it says.
    let mut other = finish;
    *other.last_mut().unwrap() = text(&old_file);
    let (good, refused) = said(&other);
    assert!(
        !good && refused.contains("KEEP BOTH KEY FILES"),
        "{refused}"
    );
    let (good, ended) = said(&finish);
    assert!(good, "{ended}");
    app.read(&new, 0).await.unwrap();
    assert!(app.read(&old, 0).await.is_err());
    cluster.clean().await;
}
