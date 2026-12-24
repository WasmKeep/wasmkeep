//! `cluster verify` of an app that is encrypted in the bucket (ADR 0051).
use super::*;
use wasmkeep_server::state_keys::Current;

use crate::sealed_app::seal_app;

const KEYS: &str = "p/q/formats/acme/shop/state-keys/";

fn object(rel: &str) -> Key {
    let folder = root().bucket_key(Family::History, "c/a");
    Key::from(format!("{folder}/{rel}"))
}

/// The bucket of the other tests, every object of its actor encrypted.
async fn sealed(used: Use) -> (Store, SecretsKey, StateKeys) {
    let store = whole_bucket().await;
    let key = SecretsKey::generate().unwrap();
    let keys = seal_app(&store, &root(), &key, used).await;
    (store, key, keys)
}

async fn check_with(store: &Store, deep: bool, keys: &[&SecretsKey]) -> Report {
    let options = Options {
        deep,
        secrets: keys.iter().map(|key| (*key).clone()).collect(),
        ..Options::default()
    };
    let report = verify(Arc::clone(store), PREFIX, &options).await;
    assert_eq!(report.writes_refused, 0, "verify tried to write");
    println!("{}", report.to_text());
    report
}

fn state(report: &Report) -> (&'static str, Option<(u64, u64, u64)>) {
    let encryption = report.apps[0].encryption.as_ref().unwrap();
    let objects = encryption.objects;
    (
        encryption.state,
        objects.map(|n| (n.sealed, n.plain, n.unreadable)),
    )
}

/// The one finding under `unread`, or among the problems, says `words`.
#[track_caller]
fn finding(report: &Report, unread: bool, key: &str, words: &[&str]) {
    let (found, others) = if unread {
        (&report.unread, &report.problems)
    } else {
        (&report.problems, &report.unread)
    };
    assert_eq!((found.len(), others.len()), (1, 0), "{}", report.to_text());
    assert_eq!(found[0].check, "encryption");
    assert_eq!(found[0].key, key);
    for word in words {
        assert!(
            found[0].detail.contains(word),
            "{word}: {}",
            found[0].detail
        );
    }
    assert_eq!(report.exit_code(), if unread { 2 } else { 1 });
}

#[tokio::test]
async fn an_encrypted_app_is_read_with_its_key_and_not_judged_without() {
    for (used, said) in [
        (Use::Sealed, "encrypted"),
        (Use::SealedOnly, "encrypted only"),
    ] {
        let (store, key, _) = sealed(used).await;
        let other = SecretsKey::generate().unwrap();
        for deep in [false, true] {
            let report = check_with(&store, deep, &[&key]).await;
            assert!(report.whole(), "{}", report.to_text());
            assert_eq!(state(&report), (said, Some((4, 0, 0))));
            assert_eq!(report.apps[0].deep_checked, u64::from(deep));
        }
        // Without --deep nothing was to be opened.
        let report = check_with(&store, false, &[]).await;
        assert!(report.whole(), "{}", report.to_text());
        assert_eq!(state(&report), ("encrypted, not opened", Some((4, 0, 0))));

        // With it, or with a key for nothing, there is no verdict.
        for (deep, keys) in [(true, &[][..]), (true, &[&other]), (false, &[&other])] {
            let report = check_with(&store, deep, keys).await;
            finding(
                &report,
                true,
                KEYS,
                &[key.id(), "--secrets-key", "not opened"],
            );
            assert_eq!(state(&report), ("encrypted, not opened", Some((4, 0, 0))));
            assert_eq!(report.apps[0].deep_checked, 0);
            assert_eq!(report.apps[0].restorable, u64::from(!deep));
        }
    }
}

/// The bytes that only the key can tell are wrong, and those that show
/// without it.
#[tokio::test]
async fn a_flipped_byte_is_named() {
    let (store, key, _) = sealed(Use::Sealed).await;
    let at = object(&wal(3));
    let sound = store.get(&at).await.unwrap().bytes().await.unwrap();
    for byte in [40, 70, sound.len() - 1] {
        let mut bytes = sound.to_vec();
        bytes[byte] ^= 1;
        store.put(&at, bytes.into()).await.unwrap();
        let report = check_with(&store, true, &[&key]).await;
        assert_eq!(only(&report), (at.as_ref(), "history"));
        assert!(report.problems[0].detail.contains("does not open"));
        assert_eq!(state(&report).1, Some((4, 0, 0)));
    }
    // Its magic.
    let mut bytes = sound.to_vec();
    bytes[0] ^= 1;
    store.put(&at, bytes.into()).await.unwrap();
    for keys in [&[][..], &[&key]] {
        let report = check_with(&store, false, keys).await;
        assert_eq!(state(&report).1, Some((3, 0, 1)));
        assert!(report.problems[0].detail.contains(at.as_ref()));
        assert_eq!(report.exit_code(), 1);
    }
}

/// The floor of an encrypted app says that it is, for the nodes that may not
/// read its data keys.
#[tokio::test]
async fn an_encrypted_app_whose_floor_does_not_say_so_is_a_problem() {
    use wasmkeep_cluster::app_format::floor;
    let (store, key, _) = sealed(Use::Sealed).await;
    let at = Key::from("p/q/formats/acme/shop/floor");
    let marked = store.get(&at).await.unwrap().bytes().await.unwrap();
    let record = floor::decode_record(Some(&marked)).unwrap().unwrap();
    assert!(record.sealed);
    let plain = floor::encode(record.floor);
    store.put(&at, plain.into()).await.unwrap();
    for keys in [&[][..], &[&key]] {
        let report = check_with(&store, false, keys).await;
        finding(&report, false, at.as_ref(), &["state-sealed", "state seal"]);
        assert_eq!(report.apps[0].floor, Some(record.floor.to_string()));
    }
    store.delete(&at).await.unwrap();
    let report = check_with(&store, false, &[&key]).await;
    finding(&report, false, at.as_ref(), &["state-sealed"]);
    store.put(&at, marked.into()).await.unwrap();
    let report = check_with(&store, false, &[&key]).await;
    assert!(report.whole(), "{}", report.to_text());
}

/// Plain objects while the app is converted, and after.
#[tokio::test]
async fn plain_objects_are_counted_and_refused_once_the_app_takes_none() {
    for (used, whole) in [(Use::Sealed, true), (Use::SealedOnly, false)] {
        let (store, key, _) = sealed(used).await;
        let (at, plain) = (object(&wal(3)), segment(3, 2, 3));
        store.put(&at, plain.into()).await.unwrap();
        for deep in [false, true] {
            let report = check_with(&store, deep, &[&key]).await;
            assert_eq!(report.whole(), whole, "{}", report.to_text());
            assert_eq!(state(&report).1, Some((3, 1, 0)));
            let named = |p: &Problem| p.key == object(&wal(3)).as_ref();
            assert_eq!(report.problems.iter().any(named), deep && !whole);
        }
    }
}

/// Objects under a number that the app no longer takes.
#[tokio::test]
async fn objects_below_the_oldest_number_are_a_problem() {
    let (store, key, keys) = sealed(Use::Sealed).await;
    let own = std::slice::from_ref(&key);
    keys.rotate(own, 0).await.unwrap();
    assert!(check_with(&store, true, &[&key]).await.whole());
    let from = keys.current().await.unwrap().unwrap();
    let to = Current { oldest: 1, ..from };
    keys.advance(own, from, to).await.unwrap();
    let report = check_with(&store, false, &[&key]).await;
    assert_eq!(report.exit_code(), 1);
    assert!(report.problems[0].detail.contains("4 history objects"));
}

/// What says that the app is encrypted, or its keys, are gone: a problem of
/// the app, said once.
#[tokio::test]
async fn an_app_whose_keys_or_line_are_gone_is_a_problem() {
    let (store, key, _) = sealed(Use::Sealed).await;
    let current = Key::from(format!("{KEYS}current"));
    store.delete(&current).await.unwrap();
    for deep in [false, true] {
        let report = check_with(&store, deep, &[&key]).await;
        finding(&report, false, KEYS, &["current is missing"]);
    }
    let report = check_with(&store, true, &[]).await;
    finding(&report, false, KEYS, &["is sealed", "current is missing"]);
    assert_eq!(report.apps[0].restorable, 0);

    let listed: Vec<_> = store
        .list(Some(&Key::from(KEYS)))
        .try_collect()
        .await
        .unwrap();
    for meta in listed {
        store.delete(&meta.location).await.unwrap();
    }
    // Without --deep and without a key too, as a cron job runs it.
    for (deep, keys) in [
        (false, &[&key][..]),
        (false, &[]),
        (true, &[]),
        (true, &[&key]),
    ] {
        let report = check_with(&store, deep, keys).await;
        finding(&report, false, KEYS, &["nothing says that the app is"]);
    }
    for actor in [None, Some(("c".to_owned(), "a".to_owned()))] {
        let options = Options {
            app: Some(("acme".into(), "shop".into())),
            actor,
            ..Options::default()
        };
        let report = verify(Arc::clone(&store), PREFIX, &options).await;
        finding(&report, false, KEYS, &["nothing says that the app is"]);
    }
}

/// Sealed in part, and its data keys gone. With a key every object is looked at;
/// without one the newest of an actor is, which can be a plain one.
#[tokio::test]
async fn an_app_sealed_in_part_whose_keys_are_gone() {
    for (plain, found_without) in [(snap(1), true), (wal(3), false)] {
        let (store, key, _) = sealed(Use::Sealed).await;
        let body = if plain == snap(1) {
            snapshot(1, 1)
        } else {
            segment(3, 2, 3)
        };
        store.put(&object(&plain), body.into()).await.unwrap();
        let listed: Vec<_> = store
            .list(Some(&Key::from(KEYS)))
            .try_collect()
            .await
            .unwrap();
        for meta in listed {
            store.delete(&meta.location).await.unwrap();
        }
        let report = check_with(&store, false, &[&key]).await;
        finding(&report, false, KEYS, &["3 history objects are sealed"]);
        assert_eq!(state(&report), ("not encrypted", Some((3, 1, 0))));
        let report = check_with(&store, false, &[]).await;
        assert_eq!(report.exit_code(), i32::from(found_without));
        if found_without {
            finding(&report, false, KEYS, &["is sealed", &wal(3)]);
        }
        // `--deep` reads all that a restore would.
        let report = check_with(&store, true, &[]).await;
        finding(&report, false, KEYS, &["nothing says that the app is"]);
    }
}

/// An object of a sealed form that this version does not know is no plain one.
#[tokio::test]
async fn an_object_of_a_later_form_is_a_problem() {
    let store = whole_bucket().await;
    let later = [&b"WKSEAL\0\x02"[..], &[7; 200]].concat();
    let at = object(&wal(3));
    store.put(&at, later.into()).await.unwrap();
    let key = SecretsKey::generate().unwrap();
    for keys in [&[][..], &[&key]] {
        let report = check_with(&store, false, keys).await;
        assert_eq!(report.exit_code(), 1);
        assert_eq!(report.problems_total, 1, "{}", report.to_text());
        assert_eq!(report.problems[0].check, "encryption");
        let said = report.to_text();
        assert!(
            said.contains(at.as_ref()) && said.contains("form 2"),
            "{said}"
        );
    }
}

/// Answers with an error every GET under a folder, and, for `state-keys/`, every
/// listing too.
#[derive(Debug)]
struct NoKeys {
    inner: Store,
    at: &'static str,
    error: fn() -> object_store::Error,
}
impl NoKeys {
    fn of(inner: &Store, error: fn() -> object_store::Error) -> Store {
        Arc::new(Self {
            inner: Arc::clone(inner),
            at: "/state-keys/",
            error,
        })
    }
}
impl std::fmt::Display for NoKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NoKeys")
    }
}
#[async_trait::async_trait]
impl ObjectStore for NoKeys {
    async fn put_opts(
        &self,
        _: &Key,
        _: PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("verify wrote")
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("verify wrote")
    }
    async fn get_opts(
        &self,
        path: &Key,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if path.as_ref().contains(self.at) {
            return Err((self.error)());
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("verify deleted")
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        let keys = self.at == "/state-keys/";
        if keys && prefix.is_some_and(|p| p.as_ref().contains("/state-keys")) {
            return futures_util::stream::iter([Err((self.error)())]).boxed();
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("verify copied")
    }
}

/// A request that was refused, or not answered, is something unread: never an
/// app that is not encrypted, and never a problem with the bucket.
#[tokio::test(start_paused = true)]
async fn no_answer_is_no_verdict() {
    let denied = || object_store::Error::PermissionDenied {
        path: "x".into(),
        source: "403".into(),
    };
    let failed = || object_store::Error::Generic {
        store: "S3",
        source: "503".into(),
    };
    let plain = whole_bucket().await;
    let (sealed, key, _) = sealed(Use::Sealed).await;

    // Credentials of before there was anything there to read: noted.
    for deep in [false, true] {
        let report = check_with(&NoKeys::of(&plain, denied), deep, &[]).await;
        assert!(report.whole(), "{}", report.to_text());
        assert_eq!(state(&report), ("not known", None));
        assert_eq!(report.notes.len(), 1);
        assert!(report.notes[0].contains("was not checked"));
    }
    // An encrypted object says that they are not enough.
    for deep in [false, true] {
        let report = check_with(&NoKeys::of(&sealed, denied), deep, &[]).await;
        finding(&report, true, KEYS, &["is sealed", "may not read"]);
    }

    for store in [&plain, &sealed] {
        for deep in [false, true] {
            let report = check_with(&NoKeys::of(store, denied), deep, &[&key]).await;
            finding(&report, true, KEYS, &["may not read"]);
            for keys in [&[][..], &[&key]] {
                let report = check_with(&NoKeys::of(store, failed), deep, keys).await;
                finding(
                    &report,
                    true,
                    KEYS,
                    &["state-keys", "provider request failed"],
                );
                assert_eq!(state(&report), ("not known", None));
            }
        }
    }
}

/// The one object that is looked at may not be read: no verdict.
#[tokio::test(start_paused = true)]
async fn history_that_may_not_be_read_is_no_verdict() {
    let store: Store = Arc::new(NoKeys {
        inner: whole_bucket().await,
        at: "/actors/",
        error: || object_store::Error::PermissionDenied {
            path: "x".into(),
            source: "403".into(),
        },
    });
    let report = check_with(&store, false, &[]).await;
    finding(
        &report,
        true,
        KEYS,
        &["was not checked", "permission denied"],
    );
}

/// An app that is not encrypted costs three small requests more, and its report
/// says nothing new, unless a key was given for it.
#[tokio::test]
async fn an_app_that_is_not_encrypted_is_verified_as_before() {
    let store = whole_bucket().await;
    let report = check_with(&store, true, &[]).await;
    assert!(report.whole());
    assert_eq!(report.apps[0].encryption, None);
    assert!(!report.to_text().contains("encrypted"));
    let key = SecretsKey::generate().unwrap();
    let report = check_with(&store, true, &[&key]).await;
    assert!(report.whole());
    assert_eq!(state(&report), ("not encrypted", Some((0, 4, 0))));
    assert_eq!(
        report.to_json()["apps"][0]["encryption"]["state"],
        "not encrypted"
    );
    // An encrypted one is counted, by the start of each object, and told as that.
    let shallow = check_with(&store, false, &[]).await;
    let (sealed, _, _) = sealed(Use::Sealed).await;
    let counted = check_with(&sealed, false, &[]).await;
    let line = sealed
        .get(&Key::from(format!("{KEYS}current")))
        .await
        .unwrap();
    // The line and four objects, for the one object of the sample; and the
    // floor, which this app had none of before it was encrypted.
    let floor = Key::from("p/q/formats/acme/shop/floor");
    let floor = sealed.get(&floor).await.unwrap();
    assert_eq!(counted.objects_read - shallow.objects_read, 5);
    assert_eq!(
        counted.bytes_read - shallow.bytes_read,
        3 * 32 + line.meta.size + floor.meta.size
    );
}

/// One actor, and a sample, are opened too; nothing is counted then.
#[tokio::test]
async fn one_actor_and_a_sample_are_opened() {
    let (store, key, _) = sealed(Use::SealedOnly).await;
    let of = |actor, sample| Options {
        app: Some(("acme".into(), "shop".into())),
        actor,
        sample,
        deep: true,
        secrets: vec![key.clone()],
    };
    for options in [of(Some(("c".into(), "a".into())), None), of(None, Some(1))] {
        let report = verify(Arc::clone(&store), PREFIX, &options).await;
        assert!(report.whole(), "{}", report.to_text());
        assert_eq!(report.apps[0].deep_checked, 1);
        assert_eq!(state(&report), ("encrypted only", None));
    }
}
