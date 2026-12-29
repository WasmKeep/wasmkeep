#![allow(clippy::unwrap_used)] // test code

use object_store::memory::InMemory;

use super::*;

#[test]
fn bucket_diagnostics_keep_categories_without_provider_text() {
    const MARKER: &str = "synthetic-provider-private-marker";
    let source = || std::io::Error::other(MARKER).into();
    let path = || format!("https://provider.invalid/object?token={MARKER}");
    let cases = [
        (
            object_store::Error::Generic {
                store: MARKER,
                source: source(),
            },
            "provider request failed",
        ),
        (
            object_store::Error::NotFound {
                path: path(),
                source: source(),
            },
            "object not found",
        ),
        (
            object_store::Error::PermissionDenied {
                path: path(),
                source: source(),
            },
            "permission denied",
        ),
        (
            object_store::Error::Unauthenticated {
                path: path(),
                source: source(),
            },
            "authentication failed",
        ),
        (
            object_store::Error::AlreadyExists {
                path: path(),
                source: source(),
            },
            "object already exists",
        ),
        (
            object_store::Error::Precondition {
                path: path(),
                source: source(),
            },
            "request precondition failed",
        ),
        (
            object_store::Error::NotModified {
                path: path(),
                source: source(),
            },
            "object not modified",
        ),
        (
            object_store::Error::NotSupported { source: source() },
            "operation not supported",
        ),
        (
            object_store::Error::NotImplemented {
                operation: MARKER.into(),
                implementer: MARKER.into(),
            },
            "operation not implemented",
        ),
        (
            object_store::Error::UnknownConfigurationKey {
                store: MARKER,
                key: MARKER.into(),
            },
            "invalid provider configuration",
        ),
    ];
    for (provider, category) in cases {
        let error = bucket(provider);
        let display = error.to_string();
        assert!(!display.contains(MARKER), "provider text reached Display");
        assert!(
            !format!("{error:?}").contains(MARKER),
            "provider text retained in Debug"
        );
        assert_eq!(display, format!("bucket: {category}"));
    }
}

/// The real S3 client's errors, so a change to how it words or nests
/// them fails here instead of silently dropping the reason.
#[tokio::test]
async fn a_failed_request_says_why_without_the_providers_text() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    const MARKER: &str = "synthetic-provider-private-marker";

    async fn failure(endpoint: String) -> String {
        let store = object_store::aws::AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_region("r")
            .with_bucket_name(MARKER)
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_client_options(
                object_store::ClientOptions::new()
                    .with_allow_http(true)
                    .with_timeout(Duration::from_millis(500)),
            )
            .build()
            .unwrap();
        let e = store.get(&StorePath::from(MARKER)).await.unwrap_err();
        let error = bucket(e);
        assert!(!format!("{error} {error:?}").contains(MARKER), "{error:?}");
        error.to_string()
    }

    for (answer, expected) in [
        (
            Some(format!(
                "HTTP/1.1 503 Slow Down\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{MARKER}",
                MARKER.len()
            )),
            "bucket: provider request failed: HTTP 503",
        ),
        (
            Some("HTTP/1.1 301 Moved\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into()),
            "bucket: provider request failed: redirected, which usually means a wrong region",
        ),
        (None, "bucket: provider request failed: timed out"),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut io, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = io.read(&mut request).await;
            match answer {
                Some(answer) => {
                    let _ = io.write_all(answer.as_bytes()).await;
                    let _ = io.shutdown().await;
                }
                None => std::future::pending().await,
            }
        });
        assert_eq!(failure(endpoint).await, expected);
        server.abort();
    }
    // Nothing listens on a port just given back.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    assert_eq!(
        failure(endpoint).await,
        "bucket: provider request failed: cannot connect to the endpoint"
    );
}

fn app(store: &Arc<dyn ObjectStore>) -> SecretStore {
    SecretStore::new(Arc::clone(store), "prod", "acme", "shop")
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn set_one(s: &mut SecretSet, name: &str, value: &str) -> Result<(), SecretsError> {
    s.set("api", name, value)
}

#[test]
fn changes_build_on_each_other_and_move_current() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        let keys = std::slice::from_ref(&key);
        let app = app(&store);
        assert_eq!(app.read_current(keys).await.unwrap().0, None);
        let one = app
            .change(keys, &key, |s| set_one(s, "A", "1"))
            .await
            .unwrap()
            .unwrap();
        let two = app
            .change(keys, &key, |s| set_one(s, "B", "2"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((one, two), (1, 2));
        let (seq, set) = app.read_current(keys).await.unwrap();
        assert_eq!(seq, Some(2));
        assert_eq!(set.class("api").unwrap().len(), 2);
        // A refused change writes nothing.
        let refused = app
            .change(keys, &key, |_| Err::<(), _>("no"))
            .await
            .unwrap();
        assert_eq!(refused, Err("no"));
        assert_eq!(app.list().await.unwrap().len(), 2);
    });
}

#[test]
fn an_object_left_by_a_dead_command_is_skipped() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        let keys = std::slice::from_ref(&key);
        let app = app(&store);
        app.change(keys, &key, |s| set_one(s, "A", "1"))
            .await
            .unwrap()
            .unwrap();
        // A command that created seq 2 and died before moving current.
        let orphan = secrets::seal(&key, &app.place(), 2, &SecretSet::default()).unwrap();
        store
            .put(&app.path(&secrets::object_name(2)), orphan.into())
            .await
            .unwrap();
        let seq = app
            .change(keys, &key, |s| set_one(s, "B", "2"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(seq, 3, "the orphan's seq is never reused");
        assert_eq!(
            app.read_current(keys)
                .await
                .unwrap()
                .1
                .class("api")
                .unwrap()
                .len(),
            2
        );
    });
}

#[test]
fn concurrent_changes_all_land() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        let changes = (0..8).map(|i| {
            let (app, key) = (app(&store), key.clone());
            tokio::spawn(async move {
                app.change(std::slice::from_ref(&key), &key, |s| {
                    set_one(s, &format!("N{i}"), "v")
                })
                .await
                .unwrap()
                .unwrap()
            })
        });
        for c in changes.collect::<Vec<_>>() {
            c.await.unwrap();
        }
        let set = app(&store)
            .read_current(std::slice::from_ref(&key))
            .await
            .unwrap()
            .1;
        assert_eq!(set.class("api").unwrap().len(), 8);
    });
}

#[test]
fn a_reset_needs_no_old_key_and_a_new_key_is_needed_after() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (lost, new) = (
            SecretsKey::generate().unwrap(),
            SecretsKey::generate().unwrap(),
        );
        let app = app(&store);
        app.change(std::slice::from_ref(&lost), &lost, |s| set_one(s, "A", "1"))
            .await
            .unwrap()
            .unwrap();
        let mut fresh = SecretSet::default();
        fresh.set("api", "A", "2").unwrap();
        assert_eq!(app.reset(&new, &fresh).await.unwrap(), 2);
        assert!(app.read_current(std::slice::from_ref(&lost)).await.is_err());
        assert_eq!(
            app.read_current(std::slice::from_ref(&new))
                .await
                .unwrap()
                .1,
            fresh
        );
    });
}

/// Seals `n` changes with `with`, opened with `keys`.
async fn seal_n(app: &SecretStore, keys: &[SecretsKey], with: &SecretsKey, names: &[&str]) {
    for name in names {
        app.change(keys, with, |s| set_one(s, name, "v"))
            .await
            .unwrap()
            .unwrap();
    }
}

/// The rotation itself: re-seals the current set under `new`.
async fn rotate(app: &SecretStore, old: &SecretsKey, new: &SecretsKey) -> u64 {
    app.change(&[old.clone(), new.clone()], new, |_| {
        Ok::<(), SecretsError>(())
    })
    .await
    .unwrap()
    .unwrap()
}

async fn put_raw(store: &Arc<dyn ObjectStore>, app: &SecretStore, seq: u64, bytes: Vec<u8>) {
    store
        .put(&app.path(&secrets::object_name(seq)), bytes.into())
        .await
        .unwrap();
}

async fn sealed_ids(store: &Arc<dyn ObjectStore>, app: &SecretStore) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    for l in app.list().await.unwrap() {
        let bytes = store
            .get(&app.path(&secrets::object_name(l.seq)))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        out.push((
            l.seq,
            secrets::sealed_with(&bytes).unwrap_or_else(|_| "unparseable".into()),
        ));
    }
    out
}

fn retired(deleted: usize, left: usize) -> Retired {
    Retired { deleted, left }
}

/// The time of the newest object, as the bucket wrote it.
async fn newest(app: &SecretStore) -> u64 {
    app.list()
        .await
        .unwrap()
        .iter()
        .map(|l| l.written_ms)
        .max()
        .unwrap()
}

const GRACE: Duration = STALE_AFTER;
const PAST_GRACE: u64 = 60_000;
const PAST_RETENTION: u64 = 7_200_000;

#[test]
fn retiring_a_key_deletes_every_object_it_sealed() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        seal_n(&app, std::slice::from_ref(&old), &old, &["A", "B"]).await;
        let now = newest(&app).await + PAST_GRACE;
        // Not sealed with the key to keep yet: refused, nothing deleted.
        assert!(
            app.retire_other_keys(&new, now, RETENTION, GRACE)
                .await
                .is_err()
        );
        assert_eq!(app.list().await.unwrap().len(), 2);
        assert_eq!(rotate(&app, &old, &new).await, 3);
        app.delete_old_at(u64::MAX, RETENTION).await.unwrap();
        assert!(
            app.read(std::slice::from_ref(&old), 2).await.is_ok(),
            "the old key still opens the same set until the key is retired"
        );
        let now = newest(&app).await + PAST_GRACE;
        assert_eq!(
            app.retire_other_keys(&new, now, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(1, 0)
        );
        assert_eq!(sealed_ids(&store, &app).await, [(3, new.id().to_owned())]);
        let (seq, set) = app.read_current(std::slice::from_ref(&new)).await.unwrap();
        assert_eq!(seq, Some(3));
        assert_eq!(set.class("api").unwrap().len(), 2);
        assert!(app.read_current(std::slice::from_ref(&old)).await.is_err());
        // Again: nothing left to do.
        assert_eq!(
            app.retire_other_keys(&new, now, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(0, 0)
        );
    });
}

#[test]
fn the_one_before_current_stays_through_the_grace() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        seal_n(&app, std::slice::from_ref(&old), &old, &["A", "B"]).await;
        rotate(&app, &old, &new).await;
        let moved = newest(&app).await;
        // Just after the move: seq 1 goes, the one before current stays.
        assert_eq!(
            app.retire_other_keys(&new, moved, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(1, 1)
        );
        assert!(app.read(std::slice::from_ref(&old), 2).await.is_ok());
        assert_eq!(
            app.retire_other_keys(&new, moved + PAST_GRACE, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(1, 0)
        );
        assert_eq!(app.list().await.unwrap().len(), 1);
    });
}

#[test]
fn objects_the_kept_key_sealed_below_current_stay() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        seal_n(&app, std::slice::from_ref(&old), &old, &["A", "B"]).await;
        rotate(&app, &old, &new).await;
        seal_n(&app, std::slice::from_ref(&new), &new, &["C"]).await;
        let now = newest(&app).await + PAST_GRACE;
        assert_eq!(
            app.retire_other_keys(&new, now, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(2, 0)
        );
        let id = new.id().to_owned();
        assert_eq!(sealed_ids(&store, &app).await, [(3, id.clone()), (4, id)]);
    });
}

#[test]
fn an_old_key_object_above_current_goes_once_past_the_retention() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        seal_n(&app, std::slice::from_ref(&old), &old, &["A"]).await;
        rotate(&app, &old, &new).await;
        // A command that sealed seq 3 with the old key and stopped (or
        // is still running) before moving current.
        let orphan = secrets::seal(&old, &app.place(), 3, &SecretSet::default()).unwrap();
        put_raw(&store, &app, 3, orphan).await;
        let written = newest(&app).await;
        assert_eq!(
            app.retire_other_keys(&new, written + PAST_GRACE, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(1, 1)
        );
        assert_eq!(app.list().await.unwrap().len(), 2);
        // Past the retention, a re-run deletes it and finishes.
        assert_eq!(
            app.retire_other_keys(&new, written + PAST_RETENTION, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(1, 0)
        );
        assert_eq!(sealed_ids(&store, &app).await, [(2, new.id().to_owned())]);
    });
}

#[test]
fn current_moving_during_the_retirement_deletes_nothing_from_the_new_one() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        seal_n(&app, std::slice::from_ref(&old), &old, &["A", "B"]).await;
        assert_eq!(rotate(&app, &old, &new).await, 3);
        // Current is read at 3, then a change sealed with the old key
        // moves it to 4 before the listing.
        let both = [old.clone(), new.clone()];
        seal_n(&app, &both, &old, &["C"]).await;
        assert_eq!(app.current().await.unwrap().unwrap().0, 4);
        let now = newest(&app).await + PAST_GRACE;
        assert_eq!(
            app.retire_from(&new, Some(3), now, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(2, 1)
        );
        // The set current names now is still there, and opens.
        let (seq, set) = app.read_current(std::slice::from_ref(&old)).await.unwrap();
        assert_eq!(seq, Some(4));
        assert_eq!(set.class("api").unwrap().len(), 3);
    });
}

#[test]
fn unparseable_and_oversized_objects_are_left_and_counted() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        put_raw(&store, &app, 1, b"not a sealed object\n".to_vec()).await;
        put_raw(&store, &app, 2, vec![b'x'; secrets::MAX_OBJECT + 1]).await;
        seal_n(&app, std::slice::from_ref(&new), &new, &["A"]).await;
        assert_eq!(app.current().await.unwrap().unwrap().0, 3);
        let now = newest(&app).await + PAST_RETENTION;
        assert_eq!(
            app.retire_other_keys(&new, now, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(0, 2)
        );
        assert_eq!(app.list().await.unwrap().len(), 3);
    });
}

#[test]
fn without_current_other_key_objects_are_counted() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        let new = SecretsKey::generate().unwrap();
        let app = app(&store);
        let sealed = secrets::seal(&old, &app.place(), 1, &SecretSet::default()).unwrap();
        put_raw(&store, &app, 1, sealed).await;
        let mine = secrets::seal(&new, &app.place(), 2, &SecretSet::default()).unwrap();
        put_raw(&store, &app, 2, mine).await;
        let now = newest(&app).await + PAST_RETENTION;
        assert_eq!(
            app.retire_other_keys(&new, now, RETENTION, GRACE)
                .await
                .unwrap(),
            retired(0, 1)
        );
        assert_eq!(app.list().await.unwrap().len(), 2);
    });
}

#[test]
fn old_objects_go_after_the_window_and_the_one_before_current_stays() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        let keys = std::slice::from_ref(&key);
        let app = app(&store);
        for i in 0..4 {
            app.change(keys, &key, |s| set_one(s, &format!("N{i}"), "v"))
                .await
                .unwrap()
                .unwrap();
        }
        let now = app.list().await.unwrap().last().unwrap().written_ms;
        // Within the window: nothing goes.
        assert_eq!(app.delete_old_at(now, RETENTION).await.unwrap(), 0);
        // Past it: 1 and 2 go; 3 (before current) and 4 (current) stay.
        assert_eq!(
            app.delete_old_at(now + 7_200_000, RETENTION).await.unwrap(),
            2
        );
        let left: Vec<u64> = app.list().await.unwrap().iter().map(|l| l.seq).collect();
        assert_eq!(left, [3, 4]);
        assert_eq!(app.read_current(keys).await.unwrap().0, Some(4));
    });
}

/// The tidy-up after a change, by an operator whose clock is two hours ahead
/// of the bucket's, beside a second command that has created its object and
/// not yet made it current: the object stays, and `current` names it after.
#[test]
fn a_clock_that_runs_ahead_deletes_nothing_that_was_just_written() {
    block_on(async {
        let store = crate::apps::skewed::Skewed::behind(7_200_000);
        let key = SecretsKey::generate().unwrap();
        let keys = std::slice::from_ref(&key);
        let app = app(&store);
        seal_n(&app, keys, &key, &["A", "B"]).await;
        // The second command, between its two writes.
        let mut set = app.read_current(keys).await.unwrap().1;
        set_one(&mut set, "C", "v").unwrap();
        let sealed = secrets::seal(&key, &app.place(), 3, &set).unwrap();
        put_raw(&store, &app, 3, sealed).await;
        // Old enough, though, by the clock of this machine.
        let written = app.list().await.unwrap().last().unwrap().written_ms;
        let here = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        assert!(here - Duration::from_millis(written) > RETENTION);

        assert_eq!(app.delete_old(RETENTION).await.unwrap(), 0);
        let left: Vec<u64> = app.list().await.unwrap().iter().map(|l| l.seq).collect();
        assert_eq!(left, [1, 2, 3]);
        let body = PutPayload::from(format!("{}\n", secrets::object_name(3)).into_bytes());
        store.put(&app.path("current"), body).await.unwrap();
        let (seq, read) = app.read_current(keys).await.unwrap();
        assert_eq!((seq, read), (Some(3), set));
        // The probe is gone, and was outside the app.
        let probes = StorePath::from("prod/probe");
        let probes: Vec<_> = store.list(Some(&probes)).try_collect().await.unwrap();
        assert!(probes.is_empty(), "{probes:?}");
    });
}

#[tokio::test]
async fn current_and_retirement_reads_reject_oversized_objects() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app(&store);
    assert!(app.current().await.unwrap().is_none());
    store
        .put(&app.path("current"), b"0000000000000001\n".to_vec().into())
        .await
        .unwrap();
    let (seq, version) = app.current().await.unwrap().unwrap();
    assert_eq!(seq, 1);
    assert!(version.e_tag.is_some());
    store
        .put(&app.path("current"), vec![b'x'; 18].into())
        .await
        .unwrap();
    assert!(matches!(
        app.current().await,
        Err(SecretStoreError::Corrupt(_))
    ));
    let path = app.path(&secrets::object_name(1));
    store
        .put(&path, vec![0; secrets::MAX_OBJECT + 1].into())
        .await
        .unwrap();
    assert!(matches!(app.fetch(&path).await.unwrap(), Fetched::TooLarge));
}

#[test]
fn an_oversized_or_missing_object_is_refused_unread() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        let app = app(&store);
        store
            .put(
                &app.path(&secrets::object_name(1)),
                vec![b'a'; secrets::MAX_OBJECT + 1].into(),
            )
            .await
            .unwrap();
        assert!(matches!(
            app.read(std::slice::from_ref(&key), 1).await,
            Err(SecretStoreError::Sealed(_, SecretsError::TooLarge))
        ));
        assert!(matches!(
            app.read(std::slice::from_ref(&key), 9).await,
            Err(SecretStoreError::Missing(_))
        ));
    });
}

#[test]
fn apps_with_secrets_are_found_under_the_prefix() {
    block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        for (t, a) in [("acme", "shop"), ("acme", "blog")] {
            SecretStore::new(Arc::clone(&store), "prod", t, a)
                .change(std::slice::from_ref(&key), &key, |s| set_one(s, "A", "1"))
                .await
                .unwrap()
                .unwrap();
        }
        store
            .put(&StorePath::from("prod/apps/acme/plain/current"), "x".into())
            .await
            .unwrap();
        assert_eq!(
            apps_with_secrets(&store, "prod/").await.unwrap(),
            [
                ("acme".to_owned(), "blog".to_owned()),
                ("acme".to_owned(), "shop".to_owned())
            ]
        );
    });
}

/// What became of a switch of `secrets/current` that got no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// It landed.
    Landed,
    /// It landed, and another command's change landed on it.
    Replaced,
    /// It never reached the bucket.
    Dropped,
    /// It never reached the bucket, and the app was deleted and created again.
    Recreated,
    /// The same, and the new app made a change of its own, under the same number.
    RecreatedAndChanged,
}

/// A bucket client that loses the answer to the first `left` switches of
/// `secrets/current`, as a timeout does.
#[derive(Debug)]
struct SwitchLost {
    inner: Arc<dyn ObjectStore>,
    key: SecretsKey,
    fate: Fate,
    left: std::sync::atomic::AtomicU32,
}

impl SwitchLost {
    fn over(inner: &Arc<dyn ObjectStore>, key: &SecretsKey, fate: Fate) -> Arc<dyn ObjectStore> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            key: key.clone(),
            fate,
            left: 1.into(),
        })
    }
}

impl std::fmt::Display for SwitchLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SwitchLost")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SwitchLost {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use std::sync::atomic::Ordering::SeqCst;
        let switch = location.as_ref().ends_with("secrets/current")
            && matches!(opts.mode, PutMode::Update(_) | PutMode::Create);
        if !switch || self.left.load(SeqCst) == 0 {
            return self.inner.put_opts(location, payload, opts).await;
        }
        self.left.fetch_sub(1, SeqCst);
        if matches!(self.fate, Fate::Landed | Fate::Replaced) {
            self.inner.put_opts(location, payload, opts).await?;
        }
        if matches!(self.fate, Fate::Recreated | Fate::RecreatedAndChanged) {
            // `app delete`, then `deploy --recreate`.
            use futures_util::TryStreamExt as _;
            let all: Vec<_> = self.inner.list(None).try_collect().await?;
            for object in all {
                self.inner.delete(&object.location).await?;
            }
            let marker = StorePath::from("prod/apps/acme/shop/recreated");
            self.inner.put(&marker, "another time\n".into()).await?;
        }
        if self.fate == Fate::RecreatedAndChanged {
            app(&self.inner)
                .change(std::slice::from_ref(&self.key), &self.key, |s| {
                    set_one(s, "THEIRS", "t")
                })
                .await
                .unwrap()
                .unwrap();
        }
        if self.fate == Fate::Replaced {
            app(&self.inner)
                .change(std::slice::from_ref(&self.key), &self.key, |s| {
                    set_one(s, "RIVAL", "r")
                })
                .await
                .unwrap()
                .unwrap();
        }
        Err(object_store::Error::Generic {
            store: "test",
            source: "no answer".into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// One change made, then one more whose switch gets no answer.
async fn change_unanswered(
    fate: Fate,
) -> (
    Arc<dyn ObjectStore>,
    SecretsKey,
    Result<u64, SecretStoreError>,
) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    app(&store)
        .change(keys, &key, |s| set_one(s, "A", "1"))
        .await
        .unwrap()
        .unwrap();
    let once = SwitchLost::over(&store, &key, fate);
    let result = app(&store)
        .sending_once(once)
        .change(keys, &key, |s| set_one(s, "B", "2"))
        .await
        .map(Result::unwrap);
    (store, key, result)
}

/// The switch landed, its answer was lost and another command's change
/// replaced it. Whether that change was built on this one cannot be read
/// from the bucket: it is said, and the change is not made a second time.
#[tokio::test]
async fn an_unanswered_switch_that_was_replaced_is_not_made_again() {
    let (store, _, result) = change_unanswered(Fate::Replaced).await;
    assert!(
        matches!(
            result,
            Err(SecretStoreError::Unknown {
                sent: 2,
                current: 3
            })
        ),
        "{result:?}"
    );
    assert_eq!(app(&store).list().await.unwrap().len(), 3);
}

#[tokio::test]
async fn an_unanswered_switch_that_landed_is_done() {
    let (store, key, result) = change_unanswered(Fate::Landed).await;
    assert_eq!(result.unwrap(), 2);
    let (seq, set) = app(&store)
        .read_current(std::slice::from_ref(&key))
        .await
        .unwrap();
    assert_eq!((seq, set.class("api").unwrap().len()), (Some(2), 2));
}

/// Nothing moved `current`: the same switch is sent again, on the same
/// condition.
#[tokio::test]
async fn an_unanswered_switch_that_never_landed_is_sent_again() {
    let (store, _, result) = change_unanswered(Fate::Dropped).await;
    assert_eq!(result.unwrap(), 2);
    assert_eq!(app(&store).list().await.unwrap().len(), 2);
}

/// A switch that the bucket refused was not made: the change starts over,
/// as it does through the client that sends again.
#[tokio::test]
async fn refused_switches_still_start_over_through_the_client_that_sends_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let changes = (0..8).map(|i| {
        let (app, key) = (app(&store).sending_once(Arc::clone(&store)), key.clone());
        tokio::spawn(async move {
            app.change(std::slice::from_ref(&key), &key, |s| {
                set_one(s, &format!("N{i}"), "v")
            })
            .await
            .unwrap()
            .unwrap()
        })
    });
    for c in changes.collect::<Vec<_>>() {
        c.await.unwrap();
    }
    let set = app(&store)
        .read_current(std::slice::from_ref(&key))
        .await
        .unwrap()
        .1;
    assert_eq!(set.class("api").unwrap().len(), 8);
}

/// The app's first secrets change, whose switch gets no answer while the app is deleted and
/// created again.
async fn first_change_unanswered(fate: Fate) -> (Arc<dyn ObjectStore>, SecretsKey, String) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SecretsKey::generate().unwrap();
    let once = SwitchLost::over(&store, &key, fate);
    let result = app(&store)
        .sending_once(once)
        .change(std::slice::from_ref(&key), &key, |s| {
            set_one(s, "OURS", "o")
        })
        .await
        .map(Result::unwrap);
    let said = match result {
        Err(e @ SecretStoreError::Recreated { sent: 1 }) => e.to_string(),
        other => panic!("{other:?}"),
    };
    (store, key, said)
}

/// A number names a sealed object only for as long as the app lives. The object that was
/// sealed went with the app that was deleted: the switch is not sent again, which would
/// leave `current` naming an object that is not there.
#[tokio::test]
async fn an_unanswered_switch_is_not_sent_again_into_an_app_created_again() {
    let (store, _, said) = first_change_unanswered(Fate::Recreated).await;
    assert!(said.contains("deleted"), "{said}");
    assert_eq!(app(&store).current().await.unwrap(), None);
    assert!(app(&store).list().await.unwrap().is_empty());
}

/// The new app's own change, under the same number, is not taken for this one.
#[tokio::test]
async fn another_apps_object_under_the_same_number_is_not_this_change() {
    let (store, key, _) = first_change_unanswered(Fate::RecreatedAndChanged).await;
    let (seq, set) = app(&store)
        .read_current(std::slice::from_ref(&key))
        .await
        .unwrap();
    assert_eq!(seq, Some(1));
    let names: Vec<_> = set.class("api").unwrap().keys().cloned().collect();
    assert_eq!(names, ["THEIRS"]);
}
