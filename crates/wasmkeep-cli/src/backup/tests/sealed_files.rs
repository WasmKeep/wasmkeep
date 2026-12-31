//! Files with the same bytes and a new epoch (ADR 0063).
use super::sealed::App;
use super::*;
use wasmkeep_server::sealed::{
    DataKey, DataKeyId, ObjectName,
    file::{SealedFile, seal_file},
};
use wasmkeep_server::state_keys::{Current, FilesUse, OfFiles, StateKeys, Use};

const FRONT: &str = "_front/main/0";

/// The first version that serves an app whose files are encrypted, or this build's own once that is
/// a later one: the floor of a new app begins there, and an older `wasmkeep` is refused.
fn release() -> wasmkeep_cluster::app_format::floor::Minor {
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    this.max(wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE)
}

/// An app that began encrypted, with its files.
async fn begun() -> App {
    let app = App::sealed(Use::SealedOnly).await;
    let keys = StateKeys::new(app.f.source.clone(), "", "acme", "shop");
    crate::sealed_app::seal_files(&keys, &app.key).await;
    app
}

#[tokio::test]
async fn an_oversized_file_stops_create_before_the_first_write() {
    let f = Fixture::new().await;
    put_file(&f.source, &fresh_epoch(), FRONT, "too-big", b"x", "a/b").await;
    let counted = Arc::new(CountBlobGets {
        inner: f.source.clone(),
        gets: Default::default(),
        late_change: None,
        oversized: true,
        listings: Default::default(),
    });
    let source: Store = counted.clone();
    let e = create(&f.args(), &source, "", &f.dest, "")
        .await
        .unwrap_err();
    let why = format!("{e:#}");
    assert!(
        why.contains("_front/main/0/too-big") && why.contains("5 GiB"),
        "{why}"
    );
    assert_eq!(counted.gets.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(list_bounded(&f.dest, "").await.unwrap().is_empty());
}

#[tokio::test]
async fn deep_names_a_later_file_even_when_its_digest_is_right() {
    let app = begun().await;
    put_file(
        &app.f.source,
        &fresh_epoch(),
        FRONT,
        "later",
        b"WKSEAL\0\x03",
        "a/b",
    )
    .await;
    let id = app.create(&[&app.file]).await.unwrap();
    let e = deep(&app, &id).await.unwrap_err();
    let why = format!("{e:#}");
    assert!(
        why.contains("_front/main/0/later") && why.contains("form 3"),
        "{why}"
    );
}

async fn first_key(app: &App) -> DataKey {
    StateKeys::new(app.f.source.clone(), "", "acme", "shop")
        .read(std::slice::from_ref(&app.key), 0)
        .await
        .unwrap()
}

fn name(key: &str) -> ObjectName {
    ObjectName::file(&sealed::root(), FRONT, key)
}

async fn file_run(app: &App, key: &str, bytes: &[u8]) -> String {
    put_file(
        &app.f.source,
        &fresh_epoch(),
        FRONT,
        key,
        bytes,
        "application/octet-stream",
    )
    .await;
    app.create(&[&app.file]).await.unwrap()
}

#[tokio::test]
async fn deep_opens_every_chunk_and_every_name() {
    let app = begun().await;
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("a~b/x"), "text/plain", &vec![3; (16 << 20) + 1]).unwrap();
    let id = file_run(&app, "a~b/x", &bytes).await;
    let archived = Key::from(format!("data/{}", digest(&bytes)));
    assert_eq!(sealed::body(&app.f.dest, &archived).await, bytes);
    let report = deep(&app, &id).await.unwrap();
    assert_eq!(report["sealed_files_opened"], 1);
}

#[tokio::test]
async fn deep_checks_both_names_of_one_object() {
    let app = begun().await;
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("a~b/x"), "text/plain", b"").unwrap();
    put_file(
        &app.f.source,
        &fresh_epoch(),
        FRONT,
        "a~b/x",
        &bytes,
        "application/octet-stream",
    )
    .await;
    // A single object in the archive, under two names. Only the first can open.
    let id = file_run(&app, "z", &bytes).await;
    let error = deep(&app, &id).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("_front/main/0/z"),
        "{error:#}"
    );
}

#[tokio::test]
async fn deep_refuses_a_bad_last_tag_past_the_first_part() {
    let app = begun().await;
    let key = first_key(&app).await;
    let mut bytes =
        seal_file(&key, &name("a~b/x"), "text/plain", &vec![3; (16 << 20) + 1]).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    let id = file_run(&app, "a~b/x", &bytes).await;
    let error = deep(&app, &id).await.unwrap_err();
    let why = format!("{error:#}");
    assert!(
        why.contains("a~b/x") && why.contains("does not open"),
        "{why}"
    );
    assert!(
        app.report(&id).await["refused"]
            .as_str()
            .unwrap()
            .contains("a~b/x")
    );
}

/// A run that lacks a data key, as versions before made one.
#[tokio::test]
async fn deep_names_a_missing_file_key() {
    let (app, _) = under_the_first_key().await;
    let id = app.create(&[&app.file]).await.unwrap();
    rewrite(&app, &id, |record, entries| {
        without_key(record, 0);
        entries.iter_mut().for_each(as_before);
    })
    .await;
    let error = deep(&app, &id).await.unwrap_err();
    let why = format!("{error:#}");
    assert!(why.contains("seven") && why.contains("0"), "{why}");
}

/// The file `seven` is under data key 0, and all of the history under data key 1.
async fn under_the_first_key() -> (App, StateKeys) {
    let app = begun().await;
    let bytes = seal_file(&first_key(&app).await, &name("seven"), "image/png", b"").unwrap();
    let kind = "application/octet-stream";
    put_file(&app.f.source, &fresh_epoch(), FRONT, "seven", &bytes, kind).await;
    let keys = StateKeys::new(app.f.source.clone(), "", "acme", "shop");
    let own = std::slice::from_ref(&app.key);
    keys.rotate(own, 0).await.unwrap();
    sealed::reseal_all(&app.f.source, &app.key, 1, |_| true).await;
    (app, keys)
}

/// Changes the app record and the file entries of a run, which is then whole again.
async fn rewrite(app: &App, id: &str, change: impl FnOnce(&mut Value, &mut Vec<Value>)) {
    let dest = &app.f.dest;
    let run = load(dest, "", id).await.unwrap();
    let (mut record, mut complete) = (run.apps[0].clone(), run.complete.clone());
    let mut entries = files::entries(dest, "", &record).await.unwrap();
    change(&mut record, &mut entries);
    let at = text(&record["files"][0], "key").unwrap().to_owned();
    let hash = json_put(dest, &at, &json!(entries), true).await.unwrap();
    record["files"][0]["sha256"] = json!(hash);
    let at = text(&complete["apps"][0], "key").unwrap().to_owned();
    let hash = json_put(dest, &at, &record, true).await.unwrap();
    complete["apps"][0]["sha256"] = json!(hash);
    complete["format"] = json!(run_format([&record]).unwrap());
    let at = format!("runs/{id}/complete");
    let hash = json_put(dest, &at, &complete, true).await.unwrap();
    for at in [format!("runs/{id}/root"), "latest".to_owned()] {
        let root = json!({"run":id,"sha256":hash});
        json_put(dest, &at, &root, true).await.unwrap();
    }
}

/// An entry of a file from before a run said what it is under.
fn as_before(entry: &mut Value) {
    let entry = entry.as_object_mut().unwrap();
    entry.remove("sealed");
    entry.remove("plain");
}

fn without_key(record: &mut Value, number: u64) {
    let carried = record[reading::CARRIED].as_object_mut().unwrap();
    let of = format!("{number:016x}.");
    let before = carried.len();
    carried.retain(|name, _| !name.starts_with(&of));
    assert!(carried.len() < before);
}

/// A run without the data key of one of its files is not made, also where that file was copied by
/// an earlier run and is not read again. The key is lost, so it is said now and not at a restore.
#[tokio::test]
async fn a_run_without_the_key_of_a_file_is_not_made() {
    for earlier in [None, Some(false), Some(true)] {
        let (app, _) = under_the_first_key().await;
        let mut latest_was = None;
        if let Some(before) = earlier {
            let id = app.create(&[&app.file]).await.unwrap();
            app.verify(&id, &[&app.file]).await.unwrap();
            if before {
                rewrite(&app, &id, |_, entries| {
                    entries.iter_mut().for_each(as_before)
                })
                .await;
            }
            latest_was = optional(&app.f.dest, "latest").await.unwrap();
        }
        lose_first_key(&app).await;
        let made = app.create(&[&app.file]).await;
        sealed::why(made, &["data key 0", "_front/main/0/seven", "no run"]);
        assert_eq!(optional(&app.f.dest, "latest").await.unwrap(), latest_was);
    }
}

/// The backup of what a restore in place replaces is one as well: the restore says which file is in
/// its way, and goes on once that is gone. It brings the lost key back with the file.
#[tokio::test]
async fn a_restore_in_place_over_a_file_whose_key_is_lost_waits_for_it_to_go() {
    let (app, keys) = under_the_first_key().await;
    set_floor(&app.f.source, release()).await;
    let id = app.create(&[&app.file]).await.unwrap();
    lose_first_key(&app).await;
    let own = std::slice::from_ref(&app.key);
    assert!(keys.read(own, 0).await.is_err());
    let mut args = restore_args(&id, true);
    args.bucket = "s3://source".into();
    args.deploy = Some(DeployChoice::Backup);
    args.writer = Some(release());
    args.secrets.files.push(app.file.clone());
    let before = app.runs().await;
    let refused = parallel::restore_now(&args, &app.f.dest, &app.f.source).await;
    let says = ["data key 0", "_front/main/0/seven", "delete the file"];
    sealed::why(refused, &says);
    assert_eq!(app.runs().await, before);
    let file = format!("state/acme/shop/blobs/{}/{FRONT}/seven", fresh_epoch());
    app.f.source.delete(&Key::from(file)).await.unwrap();
    parallel::restore_now(&args, &app.f.dest, &app.f.source)
        .await
        .unwrap();
    keys.read(own, 0).await.unwrap();
}

/// A data key that is there and does not open with what was given is not lost: nobody is told to
/// delete the file for it.
#[tokio::test]
async fn a_data_key_that_does_not_open_is_no_reason_to_delete_the_file() {
    let (app, _) = under_the_first_key().await;
    let own = format!("{}{:016x}.{}", sealed::KEYS, 0, app.key.id());
    let copy = optional(&app.f.source, &own).await.unwrap().unwrap();
    // As it is after a change of the secrets key: under one that was not given.
    let another = |text: &str| text.replace(app.key.id(), &"0".repeat(app.key.id().len()));
    let copy = another(std::str::from_utf8(&copy).unwrap());
    put(&app.f.source, &another(&own), copy.into_bytes(), false)
        .await
        .unwrap();
    app.f.source.delete(&Key::from(own)).await.unwrap();
    let refused = app.create(&[&app.file]).await.unwrap_err();
    let refused = format!("{refused:#}");
    for says in ["_front/main/0/seven", "delete neither", "--secrets-key"] {
        assert!(refused.contains(says), "{says}: {refused}");
    }
    assert!(!refused.contains("or delete the file"), "{refused}");
    assert!(app.runs().await.is_empty());
}

/// Deletes the copies of data key 0. What reserves its number stays.
async fn lose_first_key(app: &App) {
    let copies = format!("{}{:016x}.", sealed::KEYS, 0);
    for meta in list_bounded(&app.f.source, "").await.unwrap().into_values() {
        let name = meta.location.as_ref();
        if name.starts_with(&copies) && !name.ends_with(".id") {
            app.f.source.delete(&meta.location).await.unwrap();
        }
    }
}

/// Another key under the number of the one that is needed is not that key.
#[tokio::test]
async fn a_run_with_another_key_of_the_files_number_is_not_made() {
    let app = begun().await;
    let key = DataKey::new(0, DataKeyId::new([7; 16]), &[7; 32]);
    let bytes = seal_file(&key, &name("seven"), "image/png", b"").unwrap();
    let kind = "application/octet-stream";
    put_file(&app.f.source, &fresh_epoch(), FRONT, "seven", &bytes, kind).await;
    let made = app.create(&[&app.file]).await;
    sealed::why(made, &["data key 0", "_front/main/0/seven", "another key"]);
    assert!(app.runs().await.is_empty());
}

/// Every verification asks for the data keys of the files, with the secrets key or without: by what
/// the run says of each, and else by what it reads of them.
#[tokio::test]
async fn verify_refuses_a_run_without_the_key_of_a_file() {
    for before in [false, true] {
        let (app, _) = under_the_first_key().await;
        let id = app.create(&[&app.file]).await.unwrap();
        rewrite(&app, &id, |record, entries| {
            without_key(record, 0);
            if before {
                entries.iter_mut().for_each(as_before);
            }
        })
        .await;
        for keys in [&[&*app.file][..], &[]] {
            let refused = app.verify(&id, keys).await;
            sealed::why(refused, &["data key 0", "_front/main/0/seven"]);
            assert!(app.report(&id).await["refused"].is_string());
        }
    }
}

/// A run that does not say how its app is encrypted, and has a file that begins as an encrypted
/// one does: nobody opened that, and a deep look says so. An app that never was may have such a
/// file, and a run says of it that it is none.
#[tokio::test]
async fn deep_has_no_verdict_on_a_run_that_lacks_all_data_keys() {
    let app = files_alone().await;
    let id = app.create(&[&app.file]).await.unwrap();
    rewrite(&app, &id, |record, entries| {
        record.as_object_mut().unwrap().remove(reading::CARRIED);
        entries.iter_mut().for_each(as_before);
    })
    .await;
    let e = deep(&app, &id).await.unwrap_err();
    assert_eq!(exit_code(&e), 2, "{e:#}");
    sealed::why(Err::<(), _>(e), &["_front/main/0/document", "NOT opened"]);
    let report = format!("runs/{id}/verified");
    assert!(optional(&app.f.dest, &report).await.unwrap().is_none());

    let plain = App::plain().await;
    let key = DataKey::new(7, DataKeyId::new([7; 16]), &[7; 32]);
    let bytes = seal_file(&key, &name("seven"), "image/png", b"").unwrap();
    let id = file_run(&plain, "seven", &bytes).await;
    assert_eq!(deep(&plain, &id).await.unwrap()["file_bodies"], 1);
}

#[tokio::test]
async fn restore_brings_the_key_only_a_file_uses() {
    let app = begun().await;
    set_floor(&app.f.source, release()).await;
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("earlier"), "text/plain", b"before").unwrap();
    let keys = StateKeys::new(app.f.source.clone(), "", "acme", "shop");
    keys.rotate(std::slice::from_ref(&app.key), 0)
        .await
        .unwrap();
    sealed::reseal_all(&app.f.source, &app.key, 1, |_| true).await;
    let id = file_run(&app, "earlier", &bytes).await;
    let mut args = restore_args(&id, false);
    args.writer = Some(release());
    args.secrets.files.push(app.file.clone());
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    parallel::restore_now(&args, &app.f.dest, &target)
        .await
        .unwrap();
    let epoch = restored_epoch(&target).await;
    assert_ne!(epoch, fresh_epoch());
    let at = format!("state/acme/shop/blobs/{epoch}/{FRONT}/earlier");
    let (back, kind) = file_at(&target, &at).await.unwrap();
    assert_eq!(kind.as_deref(), Some("application/octet-stream"));
    assert_eq!(back, bytes);
    let keys = StateKeys::new(target, "", "acme", "shop");
    let key = keys.read(std::slice::from_ref(&app.key), 0).await.unwrap();
    let file = SealedFile::open([&key], &name("earlier"), &back, back.len() as u64, 0).unwrap();
    assert_eq!(file.size(), 6);
}

#[test]
fn deep_always_checks_every_file() {
    #[derive(clap::Parser)]
    struct Cli {
        #[command(subcommand)]
        command: Command,
    }
    use clap::Parser as _;
    let args = ["backup", "verify", "--from", "s3://archive", "--deep"];
    assert!(Cli::try_parse_from(args).is_ok());
    for extra in [
        vec!["--skip-file-bodies"],
        vec!["--sample", "1"],
        vec!["--digests-only"],
    ] {
        assert!(Cli::try_parse_from(args.into_iter().chain(extra)).is_err());
    }
}

async fn deep(app: &App, id: &str) -> anyhow::Result<Value> {
    let keys = reading::Keys {
        secrets: std::slice::from_ref(&app.key),
        ..Default::default()
    };
    let lanes = Lanes::many(wasmkeep_server::settle::Settle::new());
    verify(
        &app.f.dest,
        "",
        id,
        None,
        files::Bodies::Deep,
        &keys,
        &lanes,
    )
    .await?;
    Ok(app.report(id).await)
}

#[tokio::test]
async fn restore_refuses_a_target_that_has_another_key_of_the_files_number() {
    let app = begun().await;
    set_floor(&app.f.source, release()).await;
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("document"), "text/plain", b"before").unwrap();
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let other = crate::sealed_app::seal_line(&target, &sealed::root(), &app.key, Use::Sealed).await;
    crate::sealed_app::seal_files(&other, &app.key).await;
    let before = list_bounded(&target, "").await.unwrap();
    let id = file_run(&app, "document", &bytes).await;
    let why = refused(&app, &id, &target).await;
    assert!(
        why.contains("_front/main/0/document") && why.contains("data key 0"),
        "{why}"
    );
    assert_eq!(list_bounded(&target, "").await.unwrap(), before);
}

/// Why the run is not restored into `target`.
async fn refused(app: &App, id: &str, target: &Store) -> String {
    let mut args = restore_args(id, false);
    args.secrets.files.push(app.file.clone());
    args.writer = Some(release());
    let error = parallel::restore_now(&args, &app.f.dest, target).await;
    format!("{:#}", error.unwrap_err())
}

/// A run from before an app was encrypted does not go into one that takes nothing in the clear: not
/// for its state, and not for its files where that is all that is.
#[tokio::test]
async fn a_run_in_the_clear_does_not_go_into_an_app_that_began_encrypted() {
    // An empty one is in the clear as any other: nodes refuse it.
    for (state_too, body) in [
        (true, &b"in the clear"[..]),
        (false, b"in the clear"),
        (false, b""),
    ] {
        let app = App::plain().await;
        set_floor(&app.f.source, release()).await;
        if !state_too {
            app.seal(Use::SealedOnly).await;
        }
        let id = file_run(&app, "document", body).await;
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        let root = sealed::root();
        let line = crate::sealed_app::seal_line(&target, &root, &app.key, Use::SealedOnly).await;
        crate::sealed_app::seal_files(&line, &app.key).await;
        let before = list_bounded(&target, "").await.unwrap();
        let why = refused(&app, &id, &target).await;
        let says = match state_too {
            true => "takes only encrypted history",
            false => "takes only encrypted files",
        };
        assert!(why.contains(says), "{why}");
        assert_eq!(list_bounded(&target, "").await.unwrap(), before);
    }
}

/// While files are in the clear one of them can begin as an encrypted one does. No node would
/// open it in an app that encrypts its files since.
#[tokio::test]
async fn a_file_that_passes_for_an_encrypted_one_does_not_go_into_an_app_that_has_such() {
    let bodies = [
        &b"WKSEAL\0 and what the app stored"[..],
        b"WKSEAL\0\x01 and what the app stored",
    ];
    for (state_too, body) in [true, false]
        .into_iter()
        .flat_map(|state_too| bodies.map(|body| (state_too, body)))
    {
        let app = App::plain().await;
        set_floor(&app.f.source, release()).await;
        if state_too {
            app.seal(Use::Sealed).await;
        }
        let id = file_run(&app, "passes", body).await;
        for encrypts in [false, true] {
            let target: Store = Arc::new(object_store::memory::InMemory::new());
            crate::sealed_app::seal_line(&target, &sealed::root(), &app.key, Use::Sealed).await;
            set_floor(&target, release()).await;
            if encrypts {
                files_are(&target, &app.key, FilesUse::Sealed).await;
                let before = list_bounded(&target, "").await.unwrap();
                let why = refused(&app, &id, &target).await;
                assert!(
                    why.contains("passes") && why.contains("no node would open it"),
                    "{why}"
                );
                assert_eq!(list_bounded(&target, "").await.unwrap(), before);
                continue;
            }
            let mut args = restore_args(&id, false);
            args.secrets.files.push(app.file.clone());
            args.writer = Some(release());
            let restored = parallel::restore_now(&args, &app.f.dest, &target).await;
            restored.unwrap();
        }
    }
}

/// A run from before 0.26 does not say how a file begins, so a restore into an app whose files are
/// encrypted reads it: once, of the files that it writes, and before it writes anything. Another app
/// takes every file, and nothing more is read for it.
#[tokio::test]
async fn how_a_file_of_an_older_run_begins_is_read_where_files_are_encrypted() {
    let bodies = [
        (&b"WKSEAL\0 and what the app stored"[..], true),
        // As an object of an encrypted history does. It is no file that a node opens either.
        (b"WKSEAL\0\x01 and what the app stored", true),
        (b"WKSEAL\0", true),
        (b"WKSEAL", false),
        (b"in the clear", false),
        (b"", false),
    ];
    for (body, marked) in bodies {
        let app = App::plain().await;
        set_floor(&app.f.source, release()).await;
        let id = file_run(&app, "of old", body).await;
        rewrite(&app, &id, |record, entries| {
            entries.iter_mut().for_each(as_before);
            record.as_object_mut().unwrap().remove(files::ENCRYPTED);
        })
        .await;
        let object = format!("data/{}", digest(body));
        for takes in [None, Some(FilesUse::Sealed), Some(FilesUse::SealedOnly)] {
            let target: Store = Arc::new(object_store::memory::InMemory::new());
            crate::sealed_app::seal_line(&target, &sealed::root(), &app.key, Use::Sealed).await;
            set_floor(&target, release()).await;
            if let Some(takes) = takes {
                files_are(&target, &app.key, takes).await;
            }
            let before = list_bounded(&target, "").await.unwrap();
            let reads = before_clear::Reads::of(&app.f.dest);
            let archive: Store = reads.clone();
            let mut args = restore_args(&id, false);
            args.secrets.files.push(app.file.clone());
            args.writer = Some(release());
            let restored = parallel::restore_now(&args, &archive, &target).await;
            let read = reads.count(&object);
            let refused = match takes {
                // It refuses each in the clear, whatever it begins with.
                Some(FilesUse::SealedOnly) => Some(("takes only encrypted files", 0)),
                Some(FilesUse::Sealed) if marked => Some(("no node would open it", 1)),
                _ => None,
            };
            if let Some((says, looks)) = refused {
                let why = format!("{:#}", restored.unwrap_err());
                assert!(why.contains("of old") && why.contains(says), "{why}");
                assert_eq!(list_bounded(&target, "").await.unwrap(), before);
                assert_eq!(read, looks, "{body:?}");
                continue;
            }
            restored.unwrap();
            // What it brought in the clear is looked for at once by the nodes that encrypt it.
            let marker = super::read(&target, "apps/acme/shop/changed", MAX)
                .await
                .unwrap();
            let asks = wasmkeep_cluster::app_changed::asks_to_look_again(&marker);
            assert_eq!(asks, takes.is_some());
            // The copy reads it too. An empty one has no beginning to ask for.
            let looks = usize::from(takes.is_some() && !body.is_empty());
            assert_eq!(read, 1 + looks, "{body:?}, {takes:?}");
        }
    }
}

/// Something else writes a file in the clear into such an app. The backup has it and says so, a
/// deep look names it, and a restore of the rest is not held up by it.
#[tokio::test]
async fn a_file_in_the_clear_in_such_an_app_is_named_and_holds_nothing_up() {
    let app = begun().await;
    set_floor(&app.f.source, release()).await;
    let id = file_run(&app, "planted", b"in the clear").await;
    let run = load(&app.f.dest, "", &id).await.unwrap();
    let entries = files::entries(&app.f.dest, "", &run.apps[0]).await.unwrap();
    assert_eq!(entries[0]["plain"], true);
    let why = format!("{:#}", deep(&app, &id).await.unwrap_err());
    assert!(
        why.contains("planted") && why.contains("in the clear"),
        "{why}"
    );
    let mut args = restore_args(&id, false);
    args.secrets.files.push(app.file.clone());
    args.writer = Some(release());
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    parallel::restore_now(&args, &app.f.dest, &target)
        .await
        .unwrap();
    let line = StateKeys::new(target, "", "acme", "shop").current().await;
    assert!(line.unwrap().unwrap().files.is_some());
    // The nodes refuse it there: whoever restores hears which.
    let keys = reading::Keys {
        secrets: std::slice::from_ref(&app.key),
        ..Default::default()
    };
    let reading = Reading::of_run(&keys, "", &run.apps, None).await.unwrap();
    let run = verify_read(
        &reading,
        &app.f.dest,
        "",
        &id,
        run,
        None,
        files::Bodies::Restore("acme/shop"),
        Check::Restore { partial: false },
        &Lanes::one(),
    )
    .await
    .unwrap();
    let says = run.files.says_refused("acme/shop").unwrap();
    assert!(
        says.contains("_front/main/0/planted") && says.contains("refuse"),
        "{says}"
    );
}

/// The app's line, moved on to what `files` says of its files.
async fn files_are(store: &Store, key: &wasmkeep_server::secrets::SecretsKey, used: FilesUse) {
    let keys = StateKeys::new(store.clone(), "", "acme", "shop");
    let line = keys.current().await.unwrap().unwrap();
    let files = Some(OfFiles {
        used,
        oldest: line.oldest,
    });
    let to = Current { files, ..line };
    let moved = keys.advance(std::slice::from_ref(key), line, to).await;
    moved.unwrap();
}

/// A bucket in which the one file is encrypted, and `state seal --files --finish` ends that, right
/// after a backup read it in the clear.
#[derive(Debug)]
struct EndsMeanwhile {
    inner: Store,
    key: PathBuf,
    sealed: Vec<u8>,
    done: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for EndsMeanwhile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for EndsMeanwhile {
    async fn put_opts(
        &self,
        at: &Key,
        body: object_store::PutPayload,
        options: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(at, body, options).await
    }
    async fn put_multipart_opts(
        &self,
        at: &Key,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(at, options).await
    }
    async fn get_opts(
        &self,
        at: &Key,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let reads = !options.head && at.as_ref().contains("/blobs/");
        let got = self.inner.get_opts(at, options).await?;
        if reads && !self.done.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let sealed = object_store::PutPayload::from(self.sealed.clone());
            self.inner
                .put_opts(at, sealed, PutOptions::default())
                .await?;
            let key = wasmkeep_server::secrets::SecretsKey::load(&self.key).unwrap();
            files_are(&self.inner, &key, FilesUse::SealedOnly).await;
        }
        Ok(got)
    }
    fn delete_stream(
        &self,
        at: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(at)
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
        from: &Key,
        to: &Key,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Such a run would hold files in the clear beside a line that takes none: its restore would bring
/// files that every node refuses.
#[tokio::test]
async fn a_backup_across_the_end_of_the_files_conversion_completes_no_run() {
    let app = App::sealed(Use::SealedOnly).await;
    files_are(&app.f.source, &app.key, FilesUse::Sealed).await;
    let sealed = seal_file(&first_key(&app).await, &name("old"), "a/b", b"old").unwrap();
    put_file(&app.f.source, &fresh_epoch(), FRONT, "old", b"old", "a/b").await;
    let source: Store = Arc::new(EndsMeanwhile {
        inner: app.f.source.clone(),
        key: app.file.clone(),
        sealed,
        done: Default::default(),
    });
    let ran = app.create_from(&source, History::All, &[&app.file]).await;
    let why = format!("{:#}", ran.unwrap_err());
    assert!(
        why.contains("_front/main/0/old") && why.contains("Run it again"),
        "{why}"
    );
    assert!(app.runs().await.is_empty());
    let id = app.create_from(&source, History::All, &[&app.file]).await;
    let report = deep(&app, &id.unwrap()).await.unwrap();
    assert_eq!(report["sealed_files_opened"], 1);
}

#[tokio::test]
async fn a_bad_chunk_stops_an_in_place_restore_before_the_first_write() {
    let app = begun().await;
    set_floor(&app.f.source, release()).await;
    let key = first_key(&app).await;
    let mut bytes = seal_file(&key, &name("bad"), "text/plain", b"document").unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    let id = file_run(&app, "bad", &bytes).await;
    let mut args = restore_args(&id, true);
    args.bucket = "s3://source".into();
    args.deploy = Some(DeployChoice::Backup);
    args.writer = Some(release());
    args.secrets.files.push(app.file.clone());
    let before = list_bounded(&app.f.source, "").await.unwrap();
    let error = parallel::restore_now(&args, &app.f.dest, &app.f.source)
        .await
        .unwrap_err();
    let why = format!("{error:#}");
    assert!(
        why.contains("_front/main/0/bad") && why.contains("does not open"),
        "{why}"
    );
    assert_eq!(list_bounded(&app.f.source, "").await.unwrap(), before);
}

#[tokio::test]
async fn a_copy_does_not_publish_a_file_with_a_bad_chunk() {
    for size in [1, (16 << 20) + 1] {
        let app = begun().await;
        set_floor(&app.f.source, release()).await;
        let key = first_key(&app).await;
        let mut bytes = seal_file(&key, &name("bad"), "text/plain", &vec![2; size]).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        let id = file_run(&app, "bad", &bytes).await;
        let mut args = restore_args(&id, false);
        args.writer = Some(release());
        args.secrets.files.push(app.file.clone());
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        let error = parallel::restore_now(&args, &app.f.dest, &target)
            .await
            .unwrap_err();
        let why = format!("{error:#}");
        assert!(
            why.contains("_front/main/0/bad") && why.contains("does not open"),
            "{why}"
        );
        assert!(
            list_bounded(&target, "state/acme/shop/blobs/")
                .await
                .unwrap()
                .is_empty()
        );
    }
}

/// An app whose files are encrypted, restored in place over one that has some in the clear: from
/// then on it would take none, and the backup of what was there could not be brought back. That is
/// refused while the restore can still be given up. Without such a file it goes on.
#[tokio::test]
async fn an_in_place_restore_that_could_not_be_undone_is_refused_while_it_can_be_given_up() {
    let app = begun().await;
    set_floor(&app.f.source, release()).await;
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("document"), "text/plain", b"production").unwrap();
    let id = file_run(&app, "document", &bytes).await;
    for body in [Some(&b"staging"[..]), Some(b""), None] {
        let staging = App::plain().await;
        set_floor(&staging.f.source, release()).await;
        let target = staging.f.source.clone();
        if let Some(body) = body {
            put_file(&target, &fresh_epoch(), FRONT, "marker", body, "text/plain").await;
        }
        let state = async || {
            let mut all = list_bounded(&target, "state/").await.unwrap();
            all.retain(|_, meta| !meta.location.as_ref().contains("/state-keys/"));
            all
        };
        let before = state().await;
        let mut args = restore_args(&id, true);
        args.deploy = Some(DeployChoice::Backup);
        args.writer = Some(release());
        args.secrets.files.push(app.file.clone());
        let done = parallel::restore_now(&args, &app.f.dest, &target).await;
        if body.is_none() {
            done.unwrap();
            assert_ne!(state().await, before);
            continue;
        }
        let why = format!("{:#}", done.unwrap_err());
        assert!(
            why.contains("_front/main/0/marker")
                && why.contains("--abort")
                && why.contains("another prefix"),
            "{why}"
        );
        assert_eq!(state().await, before);
        let line = StateKeys::new(target.clone(), "", "acme", "shop");
        assert!(line.current().await.unwrap().is_none());
        // Run again it is the same, from the backup that was made.
        let again = parallel::restore_now(&args, &app.f.dest, &target).await;
        assert!(format!("{:#}", again.unwrap_err()).contains("--abort"));
        args.abort = true;
        parallel::restore_now(&args, &app.f.dest, &target)
            .await
            .unwrap();
        assert_eq!(state().await, before);
        assert_eq!(restored_epoch(&target).await, fresh_epoch());
    }
}

/// An encrypted app of which only files were written.
async fn files_alone() -> App {
    let app = begun().await;
    let gone = list_bounded(&app.f.source, "state/acme/shop/actors/").await;
    for meta in gone.unwrap().into_values() {
        app.f.source.delete(&meta.location).await.unwrap();
    }
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("document"), "text/plain", b"mine").unwrap();
    put_file(
        &app.f.source,
        &fresh_epoch(),
        FRONT,
        "document",
        &bytes,
        "text/plain",
    )
    .await;
    app
}

/// Its floor says that it is encrypted, and how is not to be read: a run would lack its data keys.
#[tokio::test]
async fn an_encrypted_app_whose_line_is_not_read_gets_no_run() {
    let app = files_alone().await;
    let lost: Store = Arc::new(object_store::memory::InMemory::new());
    for (path, meta) in list_bounded(&app.f.source, "").await.unwrap() {
        if !path.starts_with(sealed::KEYS) {
            let body = sealed::body(&app.f.source, &meta.location).await;
            put(&lost, &path, body, false).await.unwrap();
        }
    }
    let denied = sealed::Failing::of(&app.f.source, "state-keys", sealed::denied);
    for (source, says) in [
        (denied, "credentials lack"),
        (lost, "_front/main/0/document"),
    ] {
        let e = app
            .create_from(&source, History::Head, &[])
            .await
            .unwrap_err();
        let why = format!("{e:#}");
        assert!(why.contains("upgrade floor") && why.contains(says), "{why}");
        assert!(app.runs().await.is_empty());
    }
}

/// Its files were not opened, and it has no actor that would say so.
#[tokio::test]
async fn without_the_key_a_run_of_files_alone_has_no_verdict() {
    let app = files_alone().await;
    let id = app.create(&[&app.file]).await.unwrap();
    let e = app.verify(&id, &[]).await.unwrap_err();
    assert_eq!(exit_code(&e), 2, "{e:#}");
    assert!(
        optional(&app.f.dest, &format!("runs/{id}/verified"))
            .await
            .unwrap()
            .is_none()
    );
    let keys = reading::Keys {
        digests_only: true,
        ..Default::default()
    };
    let report = app.verify_with(&id, keys).await.unwrap();
    assert_eq!(report["verdict"], "digests only");
    let report = app.verify(&id, &[&app.file]).await.unwrap();
    assert!(report.get("verdict").is_none(), "{report}");
}
