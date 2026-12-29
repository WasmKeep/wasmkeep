//! Backup run format 3 (ADR 0051, section 7): what a run of an encrypted app
//! holds, that it is never complete without what opens it, and that a run
//! whose parts do not agree is refused.
use super::sealed::{ACTOR, App, Failing, KEYS, body, delete_under, tail, unavailable, why};
use super::*;
use wasmkeep_server::settle::Settle;
use wasmkeep_server::state_keys::{StateKeys, Use};

async fn run_of(app: &App, id: &str) -> Run {
    load(&app.f.dest, "", id).await.unwrap()
}

/// Writes the run again as `edit` changes its app record and its actor, with
/// every digest right: what no digest tells.
async fn edited(app: &App, id: &str, edit: impl Fn(&mut Value, &mut Value)) {
    let run = run_of(app, id).await;
    let mut complete = run.complete.clone();
    let mut record = run.apps[0].clone();
    let mut actor = disk_actor(&run.actors[0]).unwrap();
    edit(&mut record, &mut actor);
    let part = json!([{"part":0,"last":true,"json":actor.to_string()}]);
    for (family, body) in [("chunks", &part), ("apps", &record)] {
        let path = text(&complete[family][0], "key").unwrap().to_owned();
        let hash = json_put(&app.f.dest, &path, body, true).await.unwrap();
        complete[family][0]["sha256"] = json!(hash);
    }
    let base = format!("runs/{id}");
    let path = format!("{base}/complete");
    let hash = json_put(&app.f.dest, &path, &complete, true).await.unwrap();
    let root = json!({"run":id,"sha256":hash});
    for path in [format!("{base}/root"), "latest".to_owned()] {
        json_put(&app.f.dest, &path, &root, true).await.unwrap();
    }
}

/// The run of an app that is not encrypted has nothing new in it, floor or
/// not; one that is encrypted is format 3, carries the app's keys as they are,
/// and says what each object is sealed under. The gate table's test.
#[tokio::test]
async fn a_run_of_an_encrypted_app_is_format_3_and_any_other_stays_as_it_was() {
    let app = App::plain().await;
    let known = |value: &Value, more: &[&str]| {
        let mut known = vec![
            "actors",
            "app",
            "blob_epoch",
            "file_count",
            "files",
            "members",
            "objects",
            "run",
            "started_sha256",
        ];
        known.extend(more);
        let has: BTreeSet<_> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(has, known.into_iter().collect());
    };
    let object = |value: &Value, more: &[&str]| {
        let mut known = vec!["etag", "key", "sha256", "size", "timestamp_ms", "version"];
        known.extend(more);
        for object in value["objects"].as_object().unwrap().values() {
            let has: BTreeSet<_> = object
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(has, known.iter().copied().collect());
        }
    };
    no_floor(&app.f.source).await;
    let first = app.create(&[]).await.unwrap();
    let run = run_of(&app, &first).await;
    assert_eq!(run.complete["format"], 1);
    known(&run.apps[0], &[]);
    object(&disk_actor(&run.actors[0]).unwrap(), &[]);

    set_floor(&app.f.source, EIGHTEEN).await;
    // A first data key is drawn, and nothing is encrypted under it.
    let keys = StateKeys::new(app.f.source.clone(), "", "acme", "shop");
    keys.first(std::slice::from_ref(&app.key)).await.unwrap();
    for given in [&[][..], &[app.file.as_path()]] {
        let run = app.create(given).await.unwrap();
        let run = run_of(&app, &run).await;
        assert_eq!(run.complete["format"], 2);
        known(&run.apps[0], &["floor"]);
        object(&disk_actor(&run.actors[0]).unwrap(), &[]);
    }

    app.seal(Use::Sealed).await;
    let id = app.create(&[&app.file]).await.unwrap();
    let run = run_of(&app, &id).await;
    assert_eq!(run.complete["format"], 3);
    assert_eq!(run.complete["written_by"], wasmkeep_cluster::VERSION);
    known(&run.apps[0], &["floor", "state_keys"]);
    let actor = disk_actor(&run.actors[0]).unwrap();
    object(&actor, &["sealed"]);
    let drawn = keys.read(std::slice::from_ref(&app.key), 0).await.unwrap();
    for object in actor["objects"].as_object().unwrap().values() {
        let said = json!({"number": 0, "id": drawn.id().to_string()});
        assert_eq!(object["sealed"], said);
    }
    let live = list_bounded(&app.f.source, KEYS).await.unwrap();
    let carried = reading::carried(&run.apps[0]).unwrap().unwrap();
    assert_eq!(carried.len(), 3);
    for (name, meta) in live {
        let bytes = body(&app.f.source, &meta.location).await;
        assert_eq!(carried[&name].as_bytes(), bytes, "{name}");
    }
    // No key is in the archive but wrapped, and the secrets key is not at all.
    let secret = std::fs::read_to_string(&app.file).unwrap();
    for meta in list_bounded(&app.f.dest, "").await.unwrap().into_values() {
        let bytes = body(&app.f.dest, &meta.location).await;
        assert!(!String::from_utf8_lossy(&bytes).contains(secret.trim()));
    }
}

/// The number goes with what the records hold, as for format 2: neither is
/// read without the other.
#[tokio::test]
async fn data_keys_and_format_3_go_together() {
    let app = App::sealed(Use::Sealed).await;
    let id = app.create(&[&app.file]).await.unwrap();
    edited(&app, &id, |record, _| {
        drop(record.as_object_mut().unwrap().remove("state_keys"));
    })
    .await;
    let refused = load(&app.f.dest, "", &id).await.map(drop).unwrap_err();
    let said = format!("{refused:#}");
    assert!(said.contains("inconsistent backup format"), "{said}");
}

/// A run that lacks a data key, holds another, or says something else of an
/// object than the object does, has failed: with the key and without, for a
/// verification and before a restore writes anything.
#[tokio::test]
async fn a_run_whose_parts_do_not_agree_is_refused() {
    type Edit = fn(&mut Value, &mut Value);
    fn copies(record: &mut Value, change: impl Fn(&str) -> Option<String>) {
        let keys = record["state_keys"].as_object_mut().unwrap();
        let old = std::mem::take(keys);
        for (name, body) in old {
            if name == "current" {
                keys.insert(name, body);
            } else if let Some(name) = change(&name) {
                keys.insert(name, body);
            }
        }
    }
    fn say(actor: &mut Value, tail: &str, sealed: Option<Value>) {
        let object = actor["objects"][tail].as_object_mut().unwrap();
        object.remove("sealed");
        object.extend(sealed.map(|sealed| ("sealed".to_owned(), sealed)));
    }
    let cases: [(&str, bool, Edit); 6] = [
        // The key of the objects, and its copies alone.
        ("not that key", true, |record, _| copies(record, |_| None)),
        ("not that key", true, |record, _| {
            copies(record, |name| {
                name.ends_with(".id").then(|| name.to_owned())
            });
        }),
        // A name that is none.
        ("state-keys/../x", true, |record, _| {
            record["state_keys"]["../x"] = json!("x");
        }),
        // An object under another number than it says, and one that it calls
        // plain.
        ("the backup says that it is encrypted", true, |_, actor| {
            let id = "00".repeat(16);
            say(actor, &tail(2), Some(json!({"number": 0, "id": id})));
        }),
        (
            "the backup says that it is not encrypted",
            true,
            |_, actor| {
                say(actor, &tail(2), None);
            },
        ),
        // The line of another app.
        ("not authentic", false, |record, _| {
            let line = record["state_keys"]["current"].as_str().unwrap();
            let forged = line.replace("sealed", "sealed-only");
            record["state_keys"]["current"] = json!(forged);
        }),
    ];
    for (word, without_key, edit) in cases {
        let app = App::sealed(Use::Sealed).await;
        let id = app.create(&[&app.file]).await.unwrap();
        edited(&app, &id, edit).await;
        for given in [&[][..], &[app.file.as_path()]] {
            if given.is_empty() && !without_key {
                continue;
            }
            let refused = app.verify(&id, given).await.unwrap_err();
            let code = exit_code(&refused);
            let said = why::<()>(Err(refused), &[]);
            // Without a copy of the line's key, nothing opens it.
            assert!(
                said.contains(word) || said.contains("data key 0"),
                "{word}: {said}"
            );
            assert_eq!(code, 1, "{word}: {said}");
            assert!(app.report(&id).await.get("refused").is_some());
        }
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        let mut args = restore_args(&id, false);
        args.writer = Some(super::sealed_restore::seals());
        args.secrets = crate::SecretsKeyArgs {
            files: vec![app.file.clone()],
        };
        let late = std::time::Duration::ZERO;
        let refused = restore::execute(&args, &app.f.dest, "", &target, "", late).await;
        why(refused, &[]);
        let written = list_bounded(&target, "").await.unwrap();
        assert!(written.is_empty(), "{word}: {written:?}");
    }
}

/// The key that is missing is not the current one: found by whoever has no key
/// too.
#[tokio::test]
async fn a_run_without_an_older_data_key_is_refused() {
    let app = App::plain().await;
    let keys = app.seal(Use::Sealed).await;
    keys.rotate(std::slice::from_ref(&app.key), 0)
        .await
        .unwrap();
    let id = app.create(&[&app.file]).await.unwrap();
    edited(&app, &id, |record, _| {
        let keys = record["state_keys"].as_object_mut().unwrap();
        keys.retain(|name, _| !name.starts_with("0000000000000000.") || name.ends_with(".id"));
    })
    .await;
    for given in [&[][..], &[app.file.as_path()]] {
        let refused = app.verify(&id, given).await.unwrap_err();
        assert_eq!(exit_code(&refused), 1);
        why::<()>(Err(refused), &["data key 0, and not that key"]);
    }
}

/// Draws the next data key right after the first object of the history was
/// read, and writes the next transaction under it.
#[derive(Debug)]
struct Rotated {
    inner: Store,
    key: wasmkeep_server::secrets::SecretsKey,
    done: tokio::sync::OnceCell<()>,
}
impl std::fmt::Display for Rotated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Rotated")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Rotated {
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
        if path.as_ref().starts_with(ACTOR) {
            let rotate = async || {
                let keys = StateKeys::new(self.inner.clone(), "", "acme", "shop");
                let own = std::slice::from_ref(&self.key);
                keys.rotate(own, 0).await.unwrap();
                // Written again under it, as the actor's next object would be.
                let under = |path: &str| path.ends_with(&tail(2));
                super::sealed::reseal_all(&self.inner, &self.key, 1, under).await;
            };
            self.done.get_or_init(rotate).await;
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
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

/// A data key drawn while the backup runs is in the run: the keys are read
/// after the history.
#[tokio::test]
async fn a_data_key_drawn_while_a_backup_runs_is_in_it() {
    let app = App::sealed(Use::Sealed).await;
    let source: Store = Arc::new(Rotated {
        inner: app.f.source.clone(),
        key: app.key.clone(),
        done: Default::default(),
    });
    let id = app
        .create_from(&source, History::Head, &[&app.file])
        .await
        .unwrap();
    let run = run_of(&app, &id).await;
    let actor = disk_actor(&run.actors[0]).unwrap();
    let under = reading::sealed_under(&actor).unwrap();
    let numbers: Vec<_> = under.into_iter().map(|(number, _)| number).collect();
    assert_eq!(numbers, [0, 1]);
    // From the run alone.
    delete_under(&app.f.source, "").await;
    app.verify(&id, &[&app.file]).await.unwrap();
}

/// Requests of the archive, which stop being answered at one of them.
#[derive(Debug)]
struct Down {
    inner: Store,
    writes: std::sync::atomic::AtomicUsize,
    at: usize,
    /// The one it stops at is applied, and not answered.
    lost: bool,
}
impl std::fmt::Display for Down {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Down")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Down {
    async fn put_opts(
        &self,
        path: &Key,
        payload: object_store::PutPayload,
        options: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let nth = self
            .writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if nth < self.at || (nth == self.at && self.lost) {
            let put = self.inner.put_opts(path, payload, options).await;
            if nth < self.at {
                return put;
            }
        }
        Err(unavailable())
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        path: &Key,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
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
        unreachable!()
    }
}

/// A backup cut short at any write leaves no run that can be loaded and not
/// opened: either it has all, its data keys included, or it is no run.
#[tokio::test]
async fn a_run_cut_short_is_no_run() {
    let app = App::sealed(Use::SealedOnly).await;
    let mut cut = 0;
    'writes: for at in 0.. {
        for lost in [false, true] {
            let inner: Store = Arc::new(object_store::memory::InMemory::new());
            let dest: Store = Arc::new(Down {
                inner: inner.clone(),
                writes: Default::default(),
                at,
                lost,
            });
            let mut args = app.f.args();
            args.cache = None;
            args.secrets.files = vec![app.file.clone()];
            let made = create(&args, &app.f.source, "", &dest, "").await;
            let runs = list_bounded(&inner, "runs/").await.unwrap();
            let roots = runs.keys().filter(|name| name.ends_with("/root"));
            for root in roots {
                let id = root.trim_end_matches("/root");
                let keys = reading::Keys {
                    secrets: std::slice::from_ref(&app.key),
                    ..Default::default()
                };
                let lanes = Lanes::many(Settle::new());
                verify(&inner, "", id, None, files::Bodies::All, &keys, &lanes)
                    .await
                    .unwrap_or_else(|e| panic!("write {at}: {e:#}"));
            }
            if made.is_ok() {
                break 'writes;
            }
            cut += 1;
        }
    }
    assert!(cut > 10, "{cut}");
}

/// An object that the app takes no more, where the backup has to read it: the run is a
/// partial one, which no restore takes, and the command names the object and what to do. A
/// node may well leave such a one out; a backup says that somebody should look.
#[tokio::test]
async fn an_object_that_the_app_takes_no_more_makes_a_backup_partial() {
    let app = App::sealed(Use::SealedOnly).await;
    let listed: Vec<_> = app.f.source.list(None).try_collect().await.unwrap();
    let segment = |meta: &&object_store::ObjectMeta| {
        let at = meta.location.as_ref();
        at.contains("/shop/actors/") && at.contains("/wal/")
    };
    let last = listed.iter().filter(segment);
    let last = last.max_by_key(|m| m.location.clone());
    let last = last.unwrap().location.clone();
    let late = b"LTX1 and more".to_vec();
    app.f.source.put(&last, late.into()).await.unwrap();
    let source = app.f.source.clone();
    let made = app.create_from(&source, History::Head, &[&app.file]).await;
    let says = [
        "partial backup",
        last.as_ref(),
        "safe place",
        "move it away",
    ];
    why(made, &says);
}

/// The data keys go, or cannot be read, once the history was copied: no run.
#[tokio::test]
async fn a_backup_that_cannot_read_the_data_keys_completes_no_run() {
    let app = App::sealed(Use::Sealed).await;
    // The line is read first at the look, and again at the end.
    let source: Store = Arc::new(Once {
        inner: app.f.source.clone(),
        lines: Default::default(),
        then: None,
    });
    let made = app.create_from(&source, History::Head, &[&app.file]).await;
    why(made, &["data keys of acme/shop", "completed no run"]);
    assert!(app.runs().await.is_empty());
    assert_eq!(latest(&app.f.dest, "").await.unwrap(), None);
    // Asked before anything is written.
    let source = Failing::of(&app.f.source, "state-keys", unavailable);
    let made = app.create_from(&source, History::Head, &[&app.file]).await;
    why(made, &["state-keys"]);
}

/// An older line is put back while the backup runs: authentic, and seen.
#[tokio::test]
async fn a_line_that_goes_back_while_a_backup_runs_ends_it() {
    let app = App::plain().await;
    let keys = app.seal(Use::Sealed).await;
    let line = Key::from(format!("{KEYS}current"));
    let old = body(&app.f.source, &line).await;
    put(&app.f.source, "old-line", old, false).await.unwrap();
    keys.rotate(std::slice::from_ref(&app.key), 0)
        .await
        .unwrap();
    let source: Store = Arc::new(Once {
        inner: app.f.source.clone(),
        lines: Default::default(),
        then: Some(Key::from("old-line")),
    });
    let made = app.create_from(&source, History::Head, &[&app.file]).await;
    why(made, &["went back", "completed no run"]);
    assert!(app.runs().await.is_empty());
}

/// Answers for `state-keys/current` once, and then as told.
#[derive(Debug)]
struct Once {
    inner: Store,
    lines: std::sync::atomic::AtomicUsize,
    /// What is read in its place; `None`: nothing answers.
    then: Option<Key>,
}
impl std::fmt::Display for Once {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Once")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Once {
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
        use std::sync::atomic::Ordering::SeqCst;
        if path.as_ref().ends_with("state-keys/current") && self.lines.fetch_add(1, SeqCst) > 0 {
            let then = self.then.as_ref().ok_or_else(unavailable)?;
            return self.inner.get_opts(then, options).await;
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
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

/// An app encrypted in part whose data keys are gone, nothing of it changed,
/// and no key given: the run before says that objects are sealed.
#[tokio::test]
async fn lost_keys_are_found_though_nothing_changed() {
    let app = App::sealed(Use::Sealed).await;
    super::sealed::put_plain(&app, 1).await;
    app.create(&[&app.file]).await.unwrap();
    delete_under(&app.f.source, KEYS).await;
    for given in [&[][..], &[app.file.as_path()]] {
        why(app.create(given).await, &["completed no run", ACTOR]);
        assert_eq!(app.runs().await.len(), 1);
    }
}

/// A prune that keeps a run keeps what opens it, and needs no key.
#[tokio::test]
async fn a_run_that_a_prune_keeps_still_opens() {
    let mut app = App::sealed(Use::Sealed).await;
    app.create(&[&app.file]).await.unwrap();
    app.increment(3).await;
    super::sealed::reseal(&app, 3, 0).await;
    let last = app.create(&[&app.file]).await.unwrap();
    // The latest alone.
    prune::execute(&app.f.dest, "", 0, prune_time())
        .await
        .unwrap();
    assert_eq!(app.runs().await, [format!("{last}/complete")]);
    delete_under(&app.f.source, "").await;
    app.verify(&last, &[&app.file]).await.unwrap();
}

/// Plain files stay plain when the app encrypts its state.
#[tokio::test]
async fn the_files_of_an_encrypted_app_stay_plain_and_that_is_said() {
    let app = App::sealed(Use::Sealed).await;
    let first = app.create(&[&app.file]).await.unwrap();
    let note = encrypted_note(&run_of(&app, &first).await.apps[0]);
    let note = note.unwrap().unwrap();
    assert!(
        note.contains(app.key.id()) && !note.contains("files"),
        "{note}"
    );
    let place = (fresh_epoch(), alice_ns("0"));
    let (store, bytes) = (&app.f.source, b"a scan");
    put_file(store, &place.0, &place.1, "scan", bytes, "image/png").await;
    let id = app.create(&[&app.file]).await.unwrap();
    let run = run_of(&app, &id).await;
    let note = encrypted_note(&run.apps[0]).unwrap().unwrap();
    assert!(
        note.contains("Plain files stay plain") && note.contains("verify --deep"),
        "{note}"
    );
    let archived = Key::from(format!("data/{}", digest(bytes)));
    assert_eq!(body(&app.f.dest, &archived).await, bytes);
}

#[test]
fn a_run_that_older_versions_refuse_is_announced_once() {
    let says = |format, before: Value| needs_newer_note(format, Some(&before));
    assert!(says(3, json!(2)).unwrap().contains("0.19"));
    assert!(says(3, json!(1)).unwrap().contains("format 3"));
    assert!(says(2, json!(1)).unwrap().contains("0.9"));
    for (format, before) in [(3, 3), (2, 2), (1, 1), (1, 2), (2, 3)] {
        assert_eq!(says(format, json!(before)), None);
    }
    assert_eq!(needs_newer_note(3, None), None);
}
