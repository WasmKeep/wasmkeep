//! The feed of an app that is encrypted in the bucket (ADR 0051).
use super::*;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::state_keys::Use;

#[path = "../../../tests/support/sealed_app.rs"]
mod sealed_app;
pub(in crate::feed) use sealed_app::{seal_app, secrets_key};

fn app() -> StateRoot {
    StateRoot::new("", "t", "a")
}

fn with_keys(mut args: Args, files: &[&Path]) -> Args {
    args.secrets_keys = files.iter().map(|f| f.to_path_buf()).collect();
    args
}

/// The `value` of every row of `items`, by class.
fn values(out: &Path, class: &str) -> BTreeSet<String> {
    let dir = out.join("tables").join(class).join("items");
    let read = files(&dir).into_keys().flat_map(|file| rows(&file));
    read.map(|row| row["value"].to_string()).collect()
}

fn snapshot_of(class: &str, name: &str) -> Key {
    let id = SegmentId {
        generation: 1,
        txid: 1,
    };
    Key::from(format!(
        "state/t/a/actors/{class}/{name}/{}",
        snapshot_key(id)
    ))
}

async fn body(store: &Arc<dyn ObjectStore>, key: &Key) -> Vec<u8> {
    let found = store.get(key).await.unwrap();
    found.bytes().await.unwrap().to_vec()
}

#[tokio::test]
async fn a_sealed_app_is_polled_with_its_key_and_leaves_no_file_without() {
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    let (_, other) = secrets_key(dir.path(), "other");
    seal_app(&store, &app(), &key, Use::SealedOnly).await;
    let (out, state) = (dir.path().join("out"), dir.path().join("state"));

    let postgres = || Args {
        to: Target::Postgres,
        out: None,
        state: None,
        // Not set, and not asked for: the app is refused before.
        dsn_env: Some("WASMKEEP_TEST_NO_SUCH_DSN".into()),
        ..args(&out, &state)
    };
    for given in [&[][..], &[other.as_path()]] {
        for args in [args(&out, &state), postgres()] {
            let e = poll(&with_keys(args, given), &store, "").await.unwrap_err();
            let e = format!("{e:#}");
            assert!(e.contains(key.id()) && e.contains("--secrets-key"), "{e}");
            assert!(!out.exists() && !state.exists());
        }
    }
    let args = with_keys(args(&out, &state), &[&other, &file]);
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    projection(&out);
    assert_eq!(values(&out, "c"), ["2", "3"].map(String::from).into());
    assert_eq!(values(&out, "d"), ["5"].map(String::from).into());
}

/// 0600 and 0700, compaction included; a directory that is there keeps its
/// mode. An app that is not sealed is written as before.
#[cfg(unix)]
#[tokio::test]
async fn the_files_of_a_sealed_app_are_private() {
    use std::os::unix::fs::PermissionsExt as _;
    fn modes(path: &Path, found: &mut BTreeSet<(bool, u32)>) {
        let meta = std::fs::metadata(path).unwrap();
        found.insert((meta.is_dir(), meta.permissions().mode() & 0o777));
        if meta.is_dir() {
            for entry in std::fs::read_dir(path).unwrap() {
                modes(&entry.unwrap().path(), found);
            }
        }
    }
    let of = |paths: &[&Path]| {
        let mut found = BTreeSet::new();
        paths.iter().for_each(|path| modes(path, &mut found));
        found
    };
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o022));
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    let (out, state) = (dir.path().join("out"), dir.path().join("state"));
    assert_eq!(poll(&args(&out, &state), &store, "").await.unwrap(), 0);
    assert_eq!(
        of(&[&out]),
        [(false, 0o644), (true, 0o755)].into(),
        "as before"
    );

    // A key given is enough, before the app is sealed and after.
    let private = BTreeSet::from([(false, 0o600), (true, 0o700)]);
    let (out, state) = (dir.path().join("out2"), dir.path().join("state2"));
    let args = with_keys(args(&out, &state), &[&file]);
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert_eq!(of(&[&out, &state]), private);
    seal_app(&store, &app(), &key, Use::Sealed).await;
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o022));
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert_eq!(of(&[&out, &state]), private);
    // Another process, which does not ask the bucket.
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o022));
    compact::compact(&out, &state, &mut |_| Ok(())).unwrap();
    assert_eq!(of(&[&out, &state]), private);
    projection(&out);
}

#[tokio::test]
async fn an_altered_actor_is_left_and_the_others_are_written() {
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    seal_app(&store, &app(), &key, Use::Sealed).await;
    let at = snapshot_of("c", "a");
    let mut altered = body(&store, &at).await;
    altered[200] ^= 1;
    store.put(&at, altered.into()).await.unwrap();
    let (out, state) = (dir.path().join("out"), dir.path().join("state"));
    let args = with_keys(args(&out, &state), &[&file]);
    assert_eq!(poll(&args, &store, "").await.unwrap(), 2);
    assert_eq!(values(&out, "c"), ["3"].map(String::from).into());
    assert_eq!(values(&out, "d"), ["5"].map(String::from).into());
}

/// One sealed object, in an app that nothing says is sealed: the poll stops
/// and publishes nothing of any actor.
#[tokio::test]
async fn a_sealed_object_without_the_apps_keys_stops_the_poll() {
    let store = fixture().await;
    let plain = body(&store, &snapshot_of("c", "a")).await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    seal_app(&store, &app(), &key, Use::Sealed).await;
    store
        .put(&snapshot_of("c", "a"), plain.into())
        .await
        .unwrap();
    let folder = Key::from("formats/t/a/state-keys");
    let keys: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    assert_eq!(keys.len(), 3);
    for one in keys {
        store.delete(&one.location).await.unwrap();
    }
    for given in [&[][..], &[file.as_path()]] {
        let (out, state) = (dir.path().join("out"), dir.path().join("state"));
        let args = with_keys(args(&out, &state), given);
        let e = poll(&args, &store, "").await.unwrap_err().to_string();
        assert!(e.contains("is sealed"), "{e}");
        assert!(e.contains("formats/t/a/state-keys/"), "{e}");
        assert!(!out.join("tables").exists() && !out.join("_wk_states").exists());
    }
}

/// Credentials for the app's history alone, as before: the poll writes, warns
/// at the first one, and again only after one that could check.
#[tokio::test]
async fn a_poll_that_may_not_read_how_the_app_stands_warns_once() {
    let inner = fixture().await;
    let store: Arc<dyn ObjectStore> = Arc::new(CountingGets::denying(&inner));
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    let (out, state) = (dir.path().join("out"), dir.path().join("state"));
    let given = with_keys(args(&out, &state), &[&file]);
    let e = poll(&given, &store, "").await.unwrap_err().to_string();
    assert!(e.contains("may not read formats/t/a/state-keys/"), "{e}");
    assert!(!out.exists() && !state.exists());

    let warned = || {
        let db = Connection::open(state.join("state.db")).unwrap();
        note(&db, WARNED).unwrap()
    };
    let args = args(&out, &state);
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    projection(&out);
    let first = warned().unwrap();
    assert!(first.contains("was not checked"), "{first}");
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert_eq!(warned(), Some(first));
    assert_eq!(poll(&args, &inner, "").await.unwrap(), 0);
    assert_eq!(warned(), None);

    // A sealed object: the app is refused, and nothing new is written.
    seal_app(&inner, &app(), &key, Use::Sealed).await;
    let before = files(&out);
    let e = poll(&args, &store, "").await.unwrap_err().to_string();
    assert!(e.contains("is sealed") && e.contains("may not read"), "{e}");
    assert_eq!(files(&out), before);
}

/// The feed's own state knows how the app stood: an older line, or none, is
/// refused before anything is read, with a key and without.
#[tokio::test]
async fn a_feed_refuses_an_app_that_went_back() {
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    let keys = seal_app(&store, &app(), &key, Use::Sealed).await;
    let line = Key::from("formats/t/a/state-keys/current");
    let old = body(&store, &line).await;
    let own = std::slice::from_ref(&key);
    let from = keys.current().await.unwrap().unwrap();
    let only = Current {
        used: Use::SealedOnly,
        ..from
    };
    keys.advance(own, from, only).await.unwrap();
    let last = body(&store, &line).await;

    let (out, state) = (dir.path().join("out"), dir.path().join("state"));
    let given = with_keys(args(&out, &state), &[&file]);
    assert_eq!(poll(&given, &store, "").await.unwrap(), 0);
    let before = files(&out);
    store.put(&line, old.into()).await.unwrap();
    let e = poll(&given, &store, "").await.unwrap_err().to_string();
    assert!(
        e.contains("went back") && e.contains("no plain object"),
        "{e}"
    );
    // It gives the argument to paste, for this line and no other.
    let (_, pasted) = e.split_once("--accept-current ").unwrap();
    assert_eq!(pasted, "0:0:sealed", "{e}");
    let accepting = |line: &str| Args {
        accept_current: Some(line.into()),
        ..with_keys(args(&out, &state), &[&file])
    };
    for other in ["0:0:sealed-only", "1:0:sealed", ""] {
        let e = poll(&accepting(other), &store, "").await.unwrap_err();
        assert!(e.to_string().contains("not the line that was given"), "{e}");
    }
    // Accepted once: from then on it is what the feed knows, and the argument
    // that was left accepts nothing.
    assert_eq!(poll(&accepting(pasted), &store, "").await.unwrap(), 0);
    let e = poll(&accepting(pasted), &store, "").await.unwrap_err();
    assert!(e.to_string().contains("nothing to accept"), "{e}");
    assert_eq!(poll(&given, &store, "").await.unwrap(), 0);
    // Nobody could look: that is what is said, and not that it went back.
    let denied: Arc<dyn ObjectStore> = Arc::new(CountingGets::denying(&store));
    let e = poll(&args(&out, &state), &denied, "").await.unwrap_err();
    let e = e.to_string();
    assert!(e.contains("may not read formats/t/a/state-keys/"), "{e}");
    assert!(!e.contains("went back") && !e.contains("deleted"), "{e}");
    // All of it deleted, and the history in the clear: not to be accepted.
    let bare = fixture().await;
    for args in [args(&out, &state), accepting("0:0:sealed")] {
        let e = poll(&args, &bare, "").await.unwrap_err().to_string();
        assert!(e.contains("no longer says so"), "{e}");
        assert!(e.contains("start a new feed"), "{e}");
    }
    assert_eq!(files(&out), before);
    // Forward is no matter, and a new feed knows nothing.
    store.put(&line, last.into()).await.unwrap();
    keys.rotate(own, 0).await.unwrap();
    assert_eq!(poll(&given, &store, "").await.unwrap(), 0);
    let (out, state) = (dir.path().join("out2"), dir.path().join("state2"));
    let first = Args {
        accept_current: Some("0:0:sealed".into()),
        ..with_keys(args(&out, &state), &[&file])
    };
    let e = poll(&first, &bare, "").await.unwrap_err();
    assert!(e.to_string().contains("nothing to accept"), "{e}");
    assert_eq!(poll(&args(&out, &state), &bare, "").await.unwrap(), 0);
}
