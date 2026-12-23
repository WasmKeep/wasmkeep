//! Backups of an app that is encrypted in the bucket (ADR 0051), and their
//! verification: with its secrets key, without one, and with another.
use super::*;
use futures_util::stream::BoxStream;
use std::path::Path;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::settle::Settle;
use wasmkeep_server::state_keys::{Current, StateKeys, Use};

use crate::sealed_app::{seal_app, secrets_key};

/// What the actor stores.
const MARKER: &str = "the-patients-name";
const ACTOR: &str = "state/acme/shop/actors/counter/alice/";
const KEYS: &str = "formats/acme/shop/state-keys/";

fn root() -> StateRoot {
    StateRoot::new("", "acme", "shop")
}

struct App {
    f: Fixture,
    dir: tempfile::TempDir,
    key: SecretsKey,
    file: PathBuf,
    other: PathBuf,
}

impl App {
    /// An actor of two transactions that stores the marker, not encrypted.
    async fn plain() -> Self {
        let mut f = Fixture::new().await;
        let marked = format!("CREATE TABLE marked AS SELECT '{MARKER}' AS v");
        f.db.exec(&marked, &[]).unwrap();
        f.increment().await;
        let dir = tempfile::tempdir().unwrap();
        let (key, file) = secrets_key(dir.path(), "key");
        let (_, other) = secrets_key(dir.path(), "other");
        Self {
            f,
            dir,
            key,
            file,
            other,
        }
    }

    async fn sealed(used: Use) -> Self {
        let app = Self::plain().await;
        app.seal(used).await;
        app
    }

    async fn seal(&self, used: Use) -> StateKeys {
        seal_app(&self.f.source, &root(), &self.key, used).await
    }

    /// One transaction more, plain.
    async fn increment(&mut self, txid: u64) {
        let sql = format!("UPDATE counts SET n={txid}");
        self.f.db.exec(&sql, &[]).unwrap();
        let changes = self.f.db.take_changes().unwrap().unwrap();
        let bytes = changes.to_ltx(txid, txid, 300).unwrap();
        put(&self.f.source, &segment(txid), bytes, false)
            .await
            .unwrap();
    }

    fn cache(&self) -> PathBuf {
        self.f.args().cache.unwrap()
    }

    async fn create_from(
        &self,
        source: &Store,
        history: History,
        keys: &[&Path],
    ) -> anyhow::Result<String> {
        let mut args = self.f.args();
        args.history = history;
        args.secrets.files = keys.iter().map(|file| file.to_path_buf()).collect();
        create(&args, source, "", &self.f.dest, "").await
    }

    async fn create(&self, keys: &[&Path]) -> anyhow::Result<String> {
        self.create_from(&self.f.source, History::All, keys).await
    }

    async fn verify(&self, id: &str, keys: &[&Path]) -> anyhow::Result<Value> {
        let load = |file: &&Path| SecretsKey::load(file).unwrap();
        self.verify_with(
            id,
            reading::Keys {
                secrets: keys.iter().map(load).collect(),
                cluster: Some((self.f.source.clone(), String::new())),
                digests_only: false,
            },
        )
        .await
    }

    /// What a verification recorded.
    async fn verify_with(&self, id: &str, keys: reading::Keys) -> anyhow::Result<Value> {
        let lanes = Lanes::many(Settle::new());
        verify(&self.f.dest, "", id, None, false, &keys, &lanes).await?;
        Ok(self.report(id).await)
    }

    async fn report(&self, id: &str) -> Value {
        let report = read(&self.f.dest, &format!("runs/{id}/verified"), MAX).await;
        serde_json::from_slice(&report.unwrap()).unwrap()
    }

    /// The archived object `tail` of the actor.
    async fn archived(&self, id: &str, tail: &str) -> Key {
        let run = load(&self.f.dest, "", id).await.unwrap();
        let actor = disk_actor(&run.actors[0]).unwrap();
        let hash = actor["objects"][tail]["sha256"].as_str().unwrap();
        Key::from(format!("data/{hash}"))
    }

    async fn runs(&self) -> Vec<String> {
        let runs = list_bounded(&self.f.dest, "runs/").await.unwrap();
        let ended = |name: &String| name.ends_with("/complete");
        runs.into_keys().filter(ended).collect()
    }
}

fn tail(txid: u64) -> String {
    let id = SegmentId {
        generation: 1,
        txid,
    };
    if txid == 1 {
        return snapshot_key(id);
    }
    segment_key(&Segment {
        id,
        parent_generation: 1,
    })
}

fn segment(txid: u64) -> String {
    format!("{ACTOR}{}", tail(txid))
}

async fn body(store: &Store, path: &Key) -> Vec<u8> {
    let found = store.get(path).await.unwrap();
    found.bytes().await.unwrap().to_vec()
}

async fn flip(store: &Store, path: &Key, at: usize) {
    let mut bytes = body(store, path).await;
    bytes[at] ^= 1;
    store.put(path, bytes.into()).await.unwrap();
}

async fn delete_under(store: &Store, prefix: &str) {
    for meta in list_bounded(store, prefix).await.unwrap().into_values() {
        store.delete(&meta.location).await.unwrap();
    }
}

fn shows(bytes: &[u8]) -> bool {
    String::from_utf8_lossy(bytes).contains(MARKER)
}

/// The objects of `store` that show what the actor stores.
async fn shown_in(store: &Store) -> Vec<String> {
    let mut shown = Vec::new();
    for meta in list_bounded(store, "").await.unwrap().into_values() {
        if shows(&body(store, &meta.location).await) {
            shown.push(meta.location.to_string());
        }
    }
    shown
}

/// The files under `dir` that do.
fn shown_under(dir: &Path) -> Vec<PathBuf> {
    let mut shown = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            shown.extend(shown_under(&path));
        } else if shows(&std::fs::read(&path).unwrap()) {
            shown.push(path);
        }
    }
    shown
}

#[track_caller]
fn why<T: std::fmt::Debug>(result: anyhow::Result<T>, words: &[&str]) -> String {
    let why = format!("{:#}", result.unwrap_err());
    for word in words {
        assert!(why.contains(word), "{word}: {why}");
    }
    assert!(!why.contains(MARKER), "{why}");
    why
}

/// A bucket that answers some requests with an error.
#[derive(Debug)]
struct Failing {
    inner: Store,
    /// Requests for a key that contains this.
    at: &'static str,
    error: fn() -> object_store::Error,
}
impl Failing {
    fn of(inner: &Store, at: &'static str, error: fn() -> object_store::Error) -> Store {
        Arc::new(Self {
            inner: inner.clone(),
            at,
            error,
        })
    }
    fn check(&self, key: &str) -> object_store::Result<()> {
        if key.contains(self.at) {
            Err((self.error)())
        } else {
            Ok(())
        }
    }
}
impl std::fmt::Display for Failing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Failing")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Failing {
    async fn put_opts(
        &self,
        path: &Key,
        payload: object_store::PutPayload,
        options: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Key,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(
        &self,
        path: &Key,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.check(path.as_ref())?;
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Key>>,
    ) -> BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        match self.check(prefix.map_or("", |p| p.as_ref())) {
            Err(e) => futures_util::stream::iter([Err(e)]).boxed(),
            Ok(()) => self.inner.list(prefix),
        }
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn denied() -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: "x".into(),
        source: "403".into(),
    }
}

fn unavailable() -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: "503".into(),
    }
}

/// With the key, both; without it, `create` refuses before it writes and
/// `verify` checks digests and says so; with another, neither.
#[tokio::test]
async fn a_backup_takes_the_key_and_its_verification_says_what_it_did_without() {
    for used in [Use::Sealed, Use::SealedOnly] {
        let app = App::sealed(used).await;
        let id = app.key.id().to_owned();
        for given in [&[][..], &[app.other.as_path()]] {
            why(app.create(given).await, &[&id, "--secrets-key"]);
            let written = list_bounded(&app.f.dest, "").await.unwrap();
            assert!(written.is_empty(), "{written:?}");
        }
        let run = app.create(&[&app.file]).await.unwrap();
        // The objects are the bucket's own.
        for txid in [1, 2] {
            let archived = body(&app.f.dest, &app.archived(&run, &tail(txid)).await).await;
            let live = body(&app.f.source, &Key::from(segment(txid))).await;
            assert_eq!(archived, live);
        }
        let report = app.verify(&run, &[&app.file]).await.unwrap();
        assert_eq!(
            (&report["checked"], &report["digests_only"]),
            (&json!(1), &json!(0))
        );
        assert!(report.get("verdict").is_none());
        let full = report;
        // Without: no verdict, unless the digests are all that was asked for.
        let refused = app.verify(&run, &[]).await.unwrap_err();
        assert_eq!(exit_code(&refused), 2);
        why::<()>(
            Err(refused),
            &["no verdict", "--secrets-key", "--digests-only"],
        );
        // The full one of before is still true.
        assert_eq!(app.report(&run).await, full);
        let keys = || reading::Keys {
            digests_only: true,
            ..Default::default()
        };
        let report = app.verify_with(&run, keys()).await.unwrap();
        assert_eq!(
            (&report["checked"], &report["digests_only"]),
            (&json!(0), &json!(1))
        );
        assert_eq!(report["verdict"], "digests only");
        let refused = app.verify(&run, &[&app.other]).await.unwrap_err();
        assert_eq!(exit_code(&refused), 2);
        why::<()>(Err(refused), &[&id, "--secrets-key"]);
        app.verify(&run, &[&app.file]).await.unwrap();
        let full = app.report(&run).await;

        // A key, and not where the data keys are, or another place.
        let secrets = vec![app.key.clone()];
        let cluster = None;
        let keys = reading::Keys {
            secrets,
            cluster,
            digests_only: false,
        };
        why(app.verify_with(&run, keys).await, &["--bucket"]);
        let secrets = vec![app.key.clone()];
        let cluster = Some((app.f.source.clone(), "elsewhere".to_owned()));
        let keys = reading::Keys {
            secrets,
            cluster,
            digests_only: false,
        };
        why(app.verify_with(&run, keys).await, &["elsewhere"]);
        // The same place, by a client that may not read it, or gets no answer.
        for (error, words) in [
            (denied as fn() -> object_store::Error, "may not read"),
            (unavailable, "provider request failed"),
        ] {
            let secrets = vec![app.key.clone()];
            let cluster = Some((
                Failing::of(&app.f.source, "state-keys", error),
                String::new(),
            ));
            let keys = reading::Keys {
                secrets,
                cluster,
                digests_only: false,
            };
            why(app.verify_with(&run, keys).await, &[words]);
        }
        // The app's data keys are gone from there.
        let empty: Store = Arc::new(object_store::memory::InMemory::new());
        let keys = reading::Keys {
            secrets: vec![app.key.clone()],
            cluster: Some((empty, String::new())),
            digests_only: false,
        };
        let refused = app.verify_with(&run, keys).await.unwrap_err();
        assert_eq!(exit_code(&refused), 2);
        why::<()>(Err(refused), &["missing"]);
        // None of these says anything of the run. A damaged object does.
        assert_eq!(app.report(&run).await, full);
        flip(
            &app.f.dest,
            &app.archived(&run, &tail(2)).await,
            usize::from(used == Use::Sealed) * 70,
        )
        .await;
        let refused = app.verify(&run, &[]).await.unwrap_err();
        assert_eq!(exit_code(&refused), 1);
        assert!(app.report(&run).await.get("refused").is_some());
    }
}

#[test]
fn the_last_line_says_what_was_not_checked() {
    let said = sealed_note(7, 2);
    for words in [
        "2 encrypted actors",
        "by digest only",
        "7 encrypted objects",
        "NOT opened",
    ] {
        assert!(said.contains(words), "{said}");
    }
    assert!(!sealed_note(7, 0).contains("NOT"));
    assert_eq!(sealed_note(0, 0), "");
}

/// A run of an app that is not encrypted is verified in full, and says the same
/// with `--digests-only` as without it.
#[tokio::test]
async fn an_app_that_is_not_encrypted_is_verified_in_full_either_way() {
    let app = App::plain().await;
    let run = app.create(&[]).await.unwrap();
    for digests_only in [false, true] {
        let keys = reading::Keys {
            digests_only,
            ..Default::default()
        };
        let report = app.verify_with(&run, keys).await.unwrap();
        assert_eq!(
            (&report["checked"], &report["digests_only"]),
            (&json!(1), &json!(0))
        );
        assert!(report.get("verdict").is_none(), "{report}");
    }
    // In full: what no digest tells. The manifest names another checksum.
    let loaded = load(&app.f.dest, "", &run).await.unwrap();
    let mut actor = disk_actor(&loaded.actors[0]).unwrap();
    actor["checksum"] = json!(1);
    let plain = reading::Reading::of_run(
        &reading::Keys {
            digests_only: true,
            ..Default::default()
        },
        "",
        ["acme/shop"].into_iter(),
        None,
    )
    .unwrap();
    let lanes = Lanes::one();
    let read = verify_actor_in(&plain, &lanes, &app.f.dest, "", &actor).await;
    why(read, &["replay differs"]);
}

/// One small read of the archive that fails is no reason to fail an actor of an
/// app that is not encrypted, with a key given or not.
#[tokio::test]
async fn an_archive_that_does_not_answer_the_first_look_fails_no_plain_actor() {
    let mut app = App::plain().await;
    app.create(&[]).await.unwrap();
    app.f.dest = Failing::of(&app.f.dest, "data/", unavailable);
    for keys in [&[][..], &[app.file.as_path()]] {
        let mut args = app.f.args();
        args.secrets.files = keys.iter().map(|file| file.to_path_buf()).collect();
        let lanes = Lanes::one();
        let apps = BTreeSet::from([("acme".to_owned(), "shop".to_owned())]);
        let secrets = args.secrets.load().unwrap();
        let source = &app.f.source;
        let reading = Reading::of_source(source, "", &apps, &secrets, lanes.scratch());
        let reading = reading.await.unwrap();
        let copier = Copier {
            source,
            dest: &app.f.dest,
            dp: "",
            cache: None,
            reading: &reading,
            all: true,
            retention: std::time::Duration::ZERO,
        };
        // The run before, by a client that reads the archive.
        let listed = list_bounded(source, ACTOR).await.unwrap();
        let objects: serde_json::Map<_, _> = listed
            .iter()
            .map(|(k, m)| {
                (
                    k.clone(),
                    json!({"size":m.size,"etag":m.e_tag,"sha256":"00"}),
                )
            })
            .collect();
        let previous = json!({"objects":objects,"generation":1,"txid":2,"blob_namespace":null});
        let read = copier.actor(ACTOR, listed, Some(&previous)).await;
        assert_eq!(read.unwrap()["objects"], previous["objects"]);
    }
}

/// In the bucket a backup is made of, and in the archive: named, whatever
/// byte it is, with the key; and in the archive without it too.
#[tokio::test]
async fn a_flipped_byte_is_named() {
    for at in [0, 9, 20, 40, 70, usize::MAX] {
        let app = App::sealed(Use::Sealed).await;
        let live = Key::from(segment(2));
        let run = app.create(&[&app.file]).await.unwrap();
        let at = at.min(body(&app.f.source, &live).await.len() - 1);
        let archived = app.archived(&run, &tail(2)).await;
        flip(&app.f.dest, &archived, at).await;
        for given in [&[][..], &[app.file.as_path()]] {
            why(app.verify(&run, given).await, &[&segment(2)]);
        }

        // Another archive: this one has a sound copy of nothing.
        let app = App::sealed(Use::Sealed).await;
        flip(&app.f.source, &live, at).await;
        let refused = why(app.create(&[&app.file]).await, &[]);
        // Of the object alone, the actor is recorded as failed; a later
        // number is one that may have been drawn, and is of the app.
        if refused.contains("partial backup") {
            let id = latest(&app.f.dest, "").await.unwrap().unwrap();
            let run = load(&app.f.dest, "", &id).await.unwrap();
            let failure = run.complete["failed"][0]["error"].as_str().unwrap();
            assert!(failure.contains(&segment(2)), "{at}: {failure}");
        } else {
            assert!(refused.contains(&segment(2)), "{at}: {refused}");
        }
    }
}

/// A digest that was made to match says nothing: only the key does.
#[tokio::test]
async fn an_object_archived_altered_is_found_with_the_key_alone() {
    let app = App::sealed(Use::Sealed).await;
    let run = app.create(&[&app.file]).await.unwrap();
    // The manifest's word for it: the object of the other transaction.
    let actor = {
        let run = load(&app.f.dest, "", &run).await.unwrap();
        disk_actor(&run.actors[0]).unwrap()
    };
    let keys = [app.key.clone()];
    let keys = reading::Keys {
        secrets: keys.to_vec(),
        cluster: Some((app.f.source.clone(), String::new())),
        digests_only: false,
    };
    let apps = ["acme/shop"].into_iter();
    let reading = reading::Reading::of_run(&keys, "", apps, None).unwrap();
    let object = &actor["objects"][tail(1)];
    let read = |name: String| {
        let (reading, dest) = (&reading, &app.f.dest);
        async move { reading.ltx(dest, "", ACTOR, &name, object).await }
    };
    read(tail(1)).await.unwrap();
    why(read(tail(2)).await, &[&segment(2), "does not open"]);
}

/// The archive and the cache hold nothing the actor stores, while those of
/// an app that is not encrypted do.
#[tokio::test]
async fn nothing_plain_is_kept_of_an_encrypted_app() {
    let app = App::plain().await;
    app.create(&[]).await.unwrap();
    assert!(!shown_in(&app.f.dest).await.is_empty());
    let cached = shown_under(&app.cache());
    assert!(cached.iter().any(|f| f.extension() == Some("db".as_ref())));

    for history in [History::Head, History::All] {
        let mut app = App::sealed(Use::SealedOnly).await;
        let source = app.f.source.clone();
        for txid in [3, 4] {
            app.create_from(&source, history, &[&app.file])
                .await
                .unwrap();
            assert_eq!(shown_in(&app.f.dest).await, Vec::<String>::new());
            assert_eq!(shown_under(&app.cache()), Vec::<PathBuf>::new());
            // The next is incremental, and reads the cache.
            app.increment(txid).await;
            reseal(&app, txid, 0).await;
        }
        assert!(!list_bounded(&app.f.dest, "data/").await.unwrap().is_empty());
        assert!(std::fs::read_dir(app.cache()).unwrap().count() > 0);
        // One that fails: at the first object it cannot read.
        flip(&app.f.source, &Key::from(segment(4)), 70).await;
        app.create_from(&source, history, &[&app.file])
            .await
            .unwrap_err();
        assert_eq!(shown_in(&app.f.dest).await, Vec::<String>::new());
        assert_eq!(shown_under(&app.cache()), Vec::<PathBuf>::new());
    }
}

/// Seals a plain object of the bucket under data key `number`.
async fn reseal(app: &App, txid: u64, number: u64) {
    use wasmkeep_server::sealed::{ObjectName, seal};
    let keys = StateKeys::new(app.f.source.clone(), "", "acme", "shop");
    let key = keys
        .read(std::slice::from_ref(&app.key), number)
        .await
        .unwrap();
    let path = Key::from(segment(txid));
    let name = ObjectName::history(&root(), "counter", "alice", &tail(txid));
    let sealed = seal(&key, &name, body(&app.f.source, &path).await).unwrap();
    app.f.source.put(&path, sealed.into()).await.unwrap();
}

/// What runs kept before the app was encrypted: its databases go from the
/// cache with the first run after, those of actors that are gone too, and
/// another app's stay. What is plain in the bucket is not added.
#[tokio::test]
async fn databases_cached_before_the_app_was_encrypted_go() {
    let app = App::plain().await;
    app.create(&[]).await.unwrap();
    let cache = app.cache();
    let database = reading::replayed(&cache, ACTOR);
    assert!(database.exists());
    let of = |prefix: &str| {
        let file = reading::replayed(&cache, prefix);
        std::fs::write(&file, MARKER).unwrap();
        let sidecar = json!({"prefix": prefix}).to_string();
        std::fs::write(file.with_extension("json"), sidecar).unwrap();
        file
    };
    let gone = of("state/acme/shop/actors/counter/gone/");
    let other = of("state/acme/other/actors/counter/alice/");
    // Without its sidecar: a run was killed between the two.
    std::fs::remove_file(database.with_extension("json")).unwrap();

    // A cache of its own, for what a run adds.
    app.seal(Use::Sealed).await;
    put_plain(&app, 2).await;
    app.create(&[&app.file]).await.unwrap();
    assert!(!database.exists() && !gone.exists() && other.exists());
    let fresh = app.dir.path().join("fresh");
    let mut args = app.f.args();
    args.cache = Some(fresh.clone());
    args.secrets.files = vec![app.file.clone()];
    let dest: Store = Arc::new(object_store::memory::InMemory::new());
    create(&args, &app.f.source, "", &dest, "").await.unwrap();
    assert_eq!(std::fs::read_dir(&fresh).unwrap().count(), 1);
    assert_eq!(shown_under(&fresh), Vec::<PathBuf>::new());
}

/// Puts the plain file of an encrypted object back.
async fn put_plain(app: &App, txid: u64) {
    let opener = history::Opener::new(&app.f.source, &root(), vec![app.key.clone()]);
    let path = Key::from(segment(txid));
    let (name, sealed) = (tail(txid), body(&app.f.source, &path).await);
    let of = ("counter", "alice", name.as_str());
    let ltx = opener.open_archived(of, sealed.into(), MAX).await.unwrap();
    app.f.source.put(&path, ltx.into()).await.unwrap();
}

/// An encrypted object that nothing accounts for ends the backup: no run is
/// completed, and `latest` stays.
#[tokio::test]
async fn an_object_that_nothing_accounts_for_ends_the_backup() {
    let mut app = App::sealed(Use::Sealed).await;
    let first = app.create(&[&app.file]).await.unwrap();
    // The data keys are gone, and no object changed: with the key and
    // without, though nothing is read again.
    let keys = list_bounded(&app.f.source, KEYS).await.unwrap();
    let mut kept = Vec::new();
    for meta in keys.into_values() {
        kept.push((
            meta.location.clone(),
            body(&app.f.source, &meta.location).await,
        ));
    }
    delete_under(&app.f.source, KEYS).await;
    for given in [&[][..], &[app.file.as_path()]] {
        why(
            app.create(given).await,
            &["completed no run", "missing", ACTOR],
        );
        assert_eq!(app.runs().await.len(), 1);
        assert_eq!(latest(&app.f.dest, "").await.unwrap(), Some(first.clone()));
    }
    // `current` alone: with the key it is known at once.
    for (path, bytes) in &kept {
        if !path.as_ref().ends_with("/current") {
            app.f.source.put(path, bytes.clone().into()).await.unwrap();
        }
    }
    for given in [&[][..], &[app.file.as_path()]] {
        why(app.create(given).await, &["current is missing"]);
    }
    delete_under(&app.f.source, KEYS).await;
    // A new object, in an app of which none was looked at.
    app.f.dest = Arc::new(object_store::memory::InMemory::new());
    for given in [&[][..], &[app.file.as_path()]] {
        why(app.create(given).await, &["completed no run", "is sealed"]);
        assert!(app.runs().await.is_empty());
    }
    // Credentials that may not read there: refused for both reasons.
    let source = Failing::of(&app.f.source, "state-keys", denied);
    let read = app.create_from(&source, History::Head, &[]).await;
    why(read, &["completed no run", "is sealed", "may not read"]);
}

/// The key of an older number is lost, and only a newer object is read: the
/// others, archived by an earlier run, cannot be opened any more.
#[tokio::test]
async fn an_object_archived_before_is_accounted_for_too() {
    let mut app = App::plain().await;
    let keys = app.seal(Use::Sealed).await;
    app.create(&[&app.file]).await.unwrap();
    let own = std::slice::from_ref(&app.key).to_vec();
    keys.rotate(&own, 0).await.unwrap();
    app.increment(3).await;
    reseal(&app, 3, 1).await;
    let copy = format!("{KEYS}{:016x}.{}", 0, app.key.id());
    app.f.source.delete(&Key::from(copy)).await.unwrap();
    for history in [History::Head, History::All] {
        let read = app.create_from(&app.f.source, history, &[&app.file]).await;
        why(read, &["completed no run", "no wrapped copy left"]);
    }
    assert_eq!(app.runs().await.len(), 1);
}

/// Answers once that there is nothing under `state-keys/`: the app is
/// encrypted right after a run looked.
#[derive(Debug)]
struct SealedSince {
    inner: Store,
    asked: std::sync::atomic::AtomicUsize,
}
impl std::fmt::Display for SealedSince {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SealedSince")
    }
}
impl SealedSince {
    /// The GET and the listing of the first look.
    fn before(&self, key: &str) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        key.contains("state-keys") && self.asked.fetch_add(1, SeqCst) < 2
    }
}
#[async_trait::async_trait]
impl ObjectStore for SealedSince {
    async fn put_opts(
        &self,
        _: &Key,
        _: object_store::PutPayload,
        _: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("source PUT")
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("source multipart")
    }
    async fn get_opts(
        &self,
        path: &Key,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if self.before(path.as_ref()) {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: "not yet".into(),
            });
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Key>>,
    ) -> BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.before(prefix.map_or("", |p| p.as_ref())) {
            return futures_util::stream::empty().boxed();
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
        panic!("source COPY")
    }
}

#[tokio::test]
async fn an_app_encrypted_during_the_run_leaves_nothing_plain_in_the_cache() {
    let app = App::sealed(Use::Sealed).await;
    // The first object read says that the app is encrypted; the other is not
    // converted yet.
    put_plain(&app, 2).await;
    let source: Store = Arc::new(SealedSince {
        inner: app.f.source.clone(),
        asked: Default::default(),
    });
    let made = app.create_from(&source, History::Head, &[&app.file]).await;
    made.unwrap();
    assert!(std::fs::read_dir(app.cache()).unwrap().count() > 0);
    assert_eq!(shown_under(&app.cache()), Vec::<PathBuf>::new());
}

/// Only a denied permission passes for an app that is not encrypted, without
/// a key and as long as no object says otherwise. With one, and for every
/// other failure, there is no backup.
#[tokio::test]
async fn an_answer_that_did_not_come_is_not_an_app_that_is_not_encrypted() {
    let app = App::plain().await;
    let source = Failing::of(&app.f.source, "state-keys", denied);
    app.create_from(&source, History::Head, &[]).await.unwrap();
    let given = app.create_from(&source, History::Head, &[&app.file]).await;
    why(given, &["may not read"]);
    let source = Failing::of(&app.f.source, "state-keys", unavailable);
    for given in [&[][..], &[app.file.as_path()]] {
        let read = app.create_from(&source, History::Head, given).await;
        why(read, &["state-keys", "provider request failed"]);
    }
    assert_eq!(app.runs().await.len(), 1);
}

/// A plain object in an app that takes none fails its actor, read now or
/// archived before.
#[tokio::test]
async fn a_plain_object_in_an_app_that_takes_none_fails() {
    let app = App::plain().await;
    app.create(&[]).await.unwrap();
    app.seal(Use::SealedOnly).await;
    put_plain(&app, 2).await;
    why(app.create(&[&app.file]).await, &["partial backup"]);
    let id = latest(&app.f.dest, "").await.unwrap().unwrap();
    let run = load(&app.f.dest, "", &id).await.unwrap();
    let failure = run.complete["failed"][0]["error"].as_str().unwrap();
    assert!(failure.contains(&segment(2)), "{failure}");
}

/// The same for one that an earlier run archived, while the app still took
/// plain objects: read again or not, it is in the live app now.
#[tokio::test]
async fn a_plain_object_archived_before_the_app_was_converted_fails_too() {
    // Nothing changed; or the actor did, and this object did not.
    for changed in [false, true] {
        let mut app = App::plain().await;
        let keys = app.seal(Use::Sealed).await;
        put_plain(&app, 2).await;
        app.create(&[&app.file]).await.unwrap();
        let from = keys.current().await.unwrap().unwrap();
        let to = Current {
            used: Use::SealedOnly,
            ..from
        };
        let own = std::slice::from_ref(&app.key).to_vec();
        keys.advance(&own, from, to).await.unwrap();
        if changed {
            app.increment(3).await;
            reseal(&app, 3, 0).await;
        }
        why(app.create(&[&app.file]).await, &["partial backup"]);
        let id = latest(&app.f.dest, "").await.unwrap().unwrap();
        let run = load(&app.f.dest, "", &id).await.unwrap();
        let failure = run.complete["failed"][0]["error"].as_str().unwrap();
        assert!(failure.contains(&segment(2)), "{failure}");
    }
}

/// Objects under a number that the app no longer takes, or plain ones, which
/// only the archive still has: kept by the next run, and verified.
#[tokio::test]
async fn an_archive_older_than_a_rotation_is_read() {
    let app = App::plain().await;
    let keys = app.seal(Use::Sealed).await;
    // Not converted yet when the first run is made.
    put_plain(&app, 2).await;
    let first = app.create(&[&app.file]).await.unwrap();
    // The end of a rotation: all of it sealed again, the oldest raised.
    let own = std::slice::from_ref(&app.key);
    keys.rotate(own, 0).await.unwrap();
    for txid in [1, 2] {
        put_plain(&app, txid).await;
        reseal(&app, txid, 1).await;
    }
    let from = keys.current().await.unwrap().unwrap();
    let to = Current {
        number: 1,
        oldest: 1,
        used: Use::SealedOnly,
    };
    keys.advance(own, from, to).await.unwrap();
    let second = app.create(&[&app.file]).await.unwrap();
    for run in [&first, &second] {
        let report = app.verify(run, &[&app.file]).await.unwrap();
        assert_eq!(report["checked"], 1);
    }
    // In the live app the lower number is refused.
    let old = body(&app.f.dest, &app.archived(&first, &tail(1)).await).await;
    put(&app.f.source, &segment(1), old, true).await.unwrap();
    why(app.create(&[&app.file]).await, &["partial backup"]);
}

/// A restore does not open encrypted history yet: it refuses the run before
/// it writes to the target, and leaves the target's own state.
#[tokio::test]
async fn a_restore_refuses_the_run_before_it_writes() {
    let app = App::sealed(Use::Sealed).await;
    let run = app.create(&[&app.file]).await.unwrap();
    let late = std::time::Duration::ZERO;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let args = restore_args(&run, false);
    let refused = restore::execute(&args, &app.f.dest, "", &target, "", late).await;
    why(refused, &["acme/shop is encrypted", ACTOR]);
    let state = list_bounded(&target, "state/").await.unwrap();
    assert!(state.is_empty(), "{state:?}");
    let before = history::list_objects(&app.f.source, "state/")
        .await
        .unwrap();
    let args = restore_args(&run, true);
    let refused = restore::execute(&args, &app.f.dest, "", &app.f.source, "", late).await;
    why(refused, &["encrypted"]);
    let after = history::list_objects(&app.f.source, "state/")
        .await
        .unwrap();
    assert_eq!(before, after);
}

/// Every object of a bucket, and its version.
async fn everything(store: &Store) -> Vec<(String, Option<String>)> {
    let all = list_bounded(store, "").await.unwrap();
    all.into_iter().map(|(k, m)| (k, m.e_tag)).collect()
}

/// Nor does it replace the state of an app that is encrypted, or was: it cannot
/// back it up first, forced or not. It says so before it writes anything, the
/// fence that stops the app's nodes included.
#[tokio::test]
async fn a_restore_over_an_encrypted_app_is_refused_and_leaves_it() {
    let app = App::plain().await;
    let run = app.create(&[]).await.unwrap();
    app.seal(Use::Sealed).await;
    let source = &app.f.source;
    let refused = async |target: &Store, words: &[&str]| {
        let before = everything(source).await;
        let archive = everything(&app.f.dest).await;
        for force in [false, true] {
            let mut args = restore_args(&run, true);
            args.force = force;
            let late = std::time::Duration::ZERO;
            let refused = restore::execute(&args, &app.f.dest, "", target, "", late).await;
            let said = why(refused, words);
            assert!(said.contains("Nothing was changed"), "{said}");
            assert!(!said.contains("--secrets-key"), "no such flag: {said}");
            assert_eq!(before, everything(source).await);
            assert_eq!(archive, everything(&app.f.dest).await);
        }
    };
    refused(source, &["acme/shop is encrypted in the target bucket"]).await;
    let silent = Failing::of(source, "state-keys", unavailable);
    refused(&silent, &["not known", "provider request failed"]).await;
    // Nothing says that it is, or nobody may read it, and an object is.
    let hidden = Failing::of(source, "state-keys", denied);
    refused(&hidden, &["encrypted in the target bucket", ACTOR]).await;
    delete_under(source, KEYS).await;
    refused(source, &["encrypted in the target bucket", ACTOR]).await;
}

/// Sealed in part, and its data keys gone. The oldest object is plain still, as
/// it is until an app is converted: the newest says it, before the fence. Where
/// that one is plain, the undo backup finds the other: the app is held then, and
/// the error says so and how to let it go.
#[tokio::test]
async fn a_restore_over_an_app_sealed_in_part_says_so() {
    let late = std::time::Duration::ZERO;
    for plain in [1, 2] {
        let app = App::plain().await;
        let run = app.create(&[]).await.unwrap();
        app.seal(Use::Sealed).await;
        put_plain(&app, plain).await;
        let source = &app.f.source;
        delete_under(source, KEYS).await;
        let before = everything(source).await;
        let mut args = restore_args(&run, true);
        let refused = restore::execute(&args, &app.f.dest, "", source, "", late).await;
        if plain == 1 {
            let said = why(refused, &["encrypted in the target bucket", &segment(2)]);
            assert!(said.contains("Nothing was changed"), "{said}");
            assert_eq!(before, everything(source).await);
            continue;
        }
        why(refused, &["still holds acme/shop", "--abort", &segment(1)]);
        let state = |all: Vec<(String, Option<String>)>| {
            let of_it = |(key, _): &(String, _)| key.starts_with("state/acme/shop/actors/");
            all.into_iter().filter(of_it).collect::<Vec<_>>()
        };
        assert_eq!(state(before), state(everything(source).await));
        (args.abort, args.run) = (true, None);
        restore::execute(&args, &app.f.dest, "", source, "", late)
            .await
            .unwrap();
        let fence = optional(source, "apps/acme/shop/restoring").await;
        assert!(fence.unwrap().is_none());
    }
}
