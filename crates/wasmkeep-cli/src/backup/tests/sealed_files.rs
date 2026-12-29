//! Files with the same bytes and a new epoch (ADR 0063).
use super::sealed::App;
use super::*;
use wasmkeep_server::sealed::{
    DataKey, DataKeyId, ObjectName,
    file::{SealedFile, seal_file},
};
use wasmkeep_server::state_keys::{StateKeys, Use};

const FRONT: &str = "_front/main/0";

/// The version that serves an app whose files are encrypted.
fn release() -> wasmkeep_cluster::app_format::floor::Minor {
    wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE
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

#[tokio::test]
async fn deep_names_a_missing_file_key() {
    let app = begun().await;
    let key = DataKey::new(7, DataKeyId::new([7; 16]), &[7; 32]);
    let bytes = seal_file(&key, &name("seven"), "image/png", b"").unwrap();
    let id = file_run(&app, "seven", &bytes).await;
    let error = deep(&app, &id).await.unwrap_err();
    let why = format!("{error:#}");
    assert!(why.contains("seven") && why.contains("7"), "{why}");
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
