//! The feed of an app that is encrypted in the bucket (ADR 0051).
use super::*;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::state_keys::Use;

pub(in crate::feed) use crate::sealed_app::{seal_app, secrets_key};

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

/// The modes below `paths`, themselves included: whether it is a directory, and
/// what it lets whom do.
#[cfg(unix)]
fn modes(paths: &[&Path]) -> BTreeSet<(bool, u32)> {
    modes_beside(paths, None)
}

/// The same while a poll runs. Other threads read actors into `scratch`, where
/// SQLite makes files beside each copy and removes them: one that is gone when it
/// is looked at counts for nothing. Anywhere else a file that goes is an error.
#[cfg(unix)]
fn modes_beside(paths: &[&Path], scratch: Option<&Path>) -> BTreeSet<(bool, u32)> {
    use std::os::unix::fs::PermissionsExt as _;
    fn add(
        path: &Path,
        scratch: Option<&Path>,
        found: &mut BTreeSet<(bool, u32)>,
    ) -> std::io::Result<()> {
        let named =
            |e: std::io::Error| std::io::Error::new(e.kind(), format!("{}: {e}", path.display()));
        let meta = std::fs::metadata(path).map_err(named)?;
        found.insert((meta.is_dir(), meta.permissions().mode() & 0o777));
        if meta.is_dir() {
            for entry in std::fs::read_dir(path).map_err(named)? {
                let path = entry?.path();
                match add(&path, scratch, found) {
                    Err(e)
                        if e.kind() == std::io::ErrorKind::NotFound
                            && scratch.is_some_and(|scratch| path.starts_with(scratch)) => {}
                    added => added?,
                }
            }
        }
        Ok(())
    }
    let mut found = BTreeSet::new();
    for path in paths {
        add(path, scratch, &mut found).unwrap();
    }
    found
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[cfg(unix)]
fn private() -> BTreeSet<(bool, u32)> {
    [(false, 0o600), (true, 0o700)].into()
}

/// 0600 and 0700, compaction included, and the process keeps its umask. An app
/// that is not sealed is written as before.
#[cfg(unix)]
#[tokio::test]
async fn the_files_of_a_sealed_app_are_private() {
    let umask = || rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o022));
    umask();
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    let (out, state) = (dir.path().join("out"), dir.path().join("state"));
    let plain = args(&out, &state);
    assert_eq!(poll(&plain, &store, "").await.unwrap(), 0);
    let before = BTreeSet::from([(false, 0o644), (true, 0o755)]);
    assert_eq!(modes(&[&out]), before, "as before");
    compact::compact(&out, &state, &mut |_| Ok(())).unwrap();
    assert_eq!(modes(&[&out]), before, "as before");

    // A key given is enough, before the app is sealed and after.
    let (out, state) = (dir.path().join("out2"), dir.path().join("state2"));
    let without = args(&out, &state);
    let args = with_keys(args(&out, &state), &[&file]);
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert_eq!(modes(&[&out, &state]), private());
    // And holds for a poll without one, while the app can be read so.
    assert_eq!(poll(&without, &store, "").await.unwrap(), 0);
    compact::compact(&out, &state, &mut |_| Ok(())).unwrap();
    assert_eq!(modes(&[&out, &state]), private());
    seal_app(&store, &app(), &key, Use::Sealed).await;
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert_eq!(modes(&[&out, &state]), private());
    // Another process, which does not ask the bucket.
    compact::compact(&out, &state, &mut |_| Ok(())).unwrap();
    assert_eq!(modes(&[&out, &state]), private());
    // A feed that noted nothing yet says it by its newest file.
    let db = Connection::open(state.join("state.db")).unwrap();
    set_note(&db, "private", None).unwrap();
    drop(db);
    compact::compact(&out, &state, &mut |_| Ok(())).unwrap();
    assert_eq!(modes(&[&out, &state]), private());
    projection(&out);
    assert_eq!(umask().as_raw_mode() & 0o777, 0o022);
}

/// The rights are the feed's own at every step, also where a directory gives
/// what is created in it other ones than the umask would.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn the_files_of_a_sealed_app_are_private_whatever_the_default_rights() {
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    seal_app(&store, &app(), &key, Use::Sealed).await;
    // The feed's own directories are new, or there and open.
    for there in [false, true] {
        let parent = dir.path().join(format!("{there}"));
        std::fs::create_dir(&parent).unwrap();
        let open = crate::default_rights::open_to_all(&parent);
        if !crate::skips::need(open, "a file system with default rights") {
            return;
        }
        let (out, state) = (parent.join("out"), parent.join("state"));
        if there {
            std::fs::create_dir(&out).unwrap();
            std::fs::create_dir(&state).unwrap();
        }
        std::fs::write(parent.join("probe"), b"").unwrap();
        assert_eq!(
            modes(&[&parent.join("probe")]),
            [(false, 0o666)].into(),
            "the default rights count"
        );
        let within = |scratch: Option<&Path>| {
            let mut found = BTreeSet::new();
            for dir in [&out, &state] {
                for entry in std::fs::read_dir(dir).unwrap() {
                    found.extend(modes_beside(&[&entry.unwrap().path()], scratch));
                }
                if !there {
                    found.extend(modes_beside(&[dir], scratch));
                }
            }
            found
        };
        let scratch = state.join("scratch");
        let mut steps = 0;
        let mut look = |step: &str| {
            steps += 1;
            let found = within(Some(&scratch));
            assert!(found.is_subset(&private()), "{step}: {found:?}");
            Ok(())
        };
        let args = with_keys(args(&out, &state), &[&file]);
        let polled = poll_with_checkpoint(&args, &store, "", &mut look).await;
        assert_eq!(polled.unwrap(), 0);
        // Nothing of the poll is at work any more.
        assert_eq!(within(None), private());
        compact::compact(&out, &state, &mut look).unwrap();
        assert!(steps > 10, "{steps}");
        assert_eq!(within(None), private());
        projection(&out);
    }
}

/// What an earlier release wrote open is named, with the command that closes
/// it, and left as it is; `compact` writes private files all the same.
#[cfg(unix)]
#[tokio::test]
async fn files_that_are_open_are_named_and_left() {
    let store = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let (_, file) = secrets_key(dir.path(), "key");
    let (out, state) = (dir.path().join("it's out"), dir.path().join("state"));
    let args = with_keys(args(&out, &state), &[&file]);
    assert!(
        rights::open_to_others(&[&out, &state]).is_empty(),
        "none yet"
    );
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert!(rights::open_to_others(&[&out, &state]).is_empty());

    // A closed directory closes what is in it.
    let states = out.join("_wk_states");
    let newest = std::fs::read_dir(&states).unwrap().next().unwrap();
    let newest = newest.unwrap().path();
    set_mode(&newest, 0o644);
    assert!(rights::open_to_others(&[&out, &state]).is_empty());

    set_mode(&out, 0o755);
    let said = rights::open_to_others(&[&out, &state]);
    assert_eq!(said.len(), 1, "{said:?}");
    let shown = dir.path().display().to_string();
    let command = format!(r"chmod -R -- go= '{shown}/it'\''s out'");
    assert!(said[0].ends_with(&command), "{said:?}");
    assert_eq!(poll(&args, &store, "").await.unwrap(), 0);
    assert_eq!(modes(&[&newest]), [(false, 0o644)].into(), "left");

    // The newest file is open, and says nothing of what the feed noted.
    compact::compact(&out, &state, &mut |_| Ok(())).unwrap();
    assert!(!newest.exists());
    let said = rights::open_to_others(&[&out, &state]);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("the files in it are not"), "{said:?}");
    let ran = std::process::Command::new("sh")
        .args(["-c", said[0].split_once("run: ").unwrap().1])
        .status();
    assert!(ran.unwrap().success());
    assert!(rights::open_to_others(&[&out, &state]).is_empty());
    assert_eq!(modes(&[&out, &state]), private());
}

/// What a stopped command left with other rights is not written over.
#[cfg(unix)]
#[test]
fn a_file_left_half_written_is_made_anew() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("x.partial");
    std::fs::write(&path, b"left").unwrap();
    set_mode(&path, 0o644);
    drop(Rights::Private.create_anew(&path).unwrap());
    assert_eq!(modes(&[&path]), [(false, 0o600)].into());
    assert_eq!(std::fs::read(&path).unwrap(), b"");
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
