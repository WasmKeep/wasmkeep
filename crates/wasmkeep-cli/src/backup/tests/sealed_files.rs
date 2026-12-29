//! Files with the same bytes and a new epoch (ADR 0063).
use super::sealed::App;
use super::*;
use wasmkeep_server::sealed::{
    DataKey, DataKeyId, ObjectName,
    file::{SealedFile, seal_file},
};
use wasmkeep_server::state_keys::{StateKeys, Use};

const FRONT: &str = "_front/main/0";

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
    let app = App::sealed(Use::Sealed).await;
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
    let app = App::sealed(Use::Sealed).await;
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
    let app = App::sealed(Use::Sealed).await;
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
    let app = App::sealed(Use::Sealed).await;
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
    let app = App::sealed(Use::Sealed).await;
    let key = DataKey::new(7, DataKeyId::new([7; 16]), &[7; 32]);
    let bytes = seal_file(&key, &name("seven"), "image/png", b"").unwrap();
    let id = file_run(&app, "seven", &bytes).await;
    let error = deep(&app, &id).await.unwrap_err();
    let why = format!("{error:#}");
    assert!(why.contains("seven") && why.contains("7"), "{why}");
}

#[tokio::test]
async fn restore_brings_the_key_only_a_file_uses() {
    let app = App::sealed(Use::Sealed).await;
    set_floor(&app.f.source, sealed_restore::seals()).await;
    let key = first_key(&app).await;
    let bytes = seal_file(&key, &name("earlier"), "text/plain", b"before").unwrap();
    let keys = StateKeys::new(app.f.source.clone(), "", "acme", "shop");
    keys.rotate(std::slice::from_ref(&app.key), 0)
        .await
        .unwrap();
    sealed::reseal_all(&app.f.source, &app.key, 1, |_| true).await;
    let id = file_run(&app, "earlier", &bytes).await;
    let mut args = restore_args(&id, false);
    args.writer = Some(sealed_restore::seals());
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
async fn restore_refuses_a_target_that_cannot_keep_the_files_key_before_writing() {
    for other in [false, true] {
        let app = App::sealed(Use::Sealed).await;
        set_floor(&app.f.source, sealed_restore::seals()).await;
        let key = first_key(&app).await;
        let bytes = seal_file(&key, &name("document"), "text/plain", b"before").unwrap();
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        if other {
            crate::sealed_app::seal_line(&target, &sealed::root(), &app.key, Use::Sealed).await;
        } else {
            sealed::rotate_all(&app.f.source, &app.key, 0).await;
        }
        let before = list_bounded(&target, "").await.unwrap();
        let id = file_run(&app, "document", &bytes).await;
        let mut args = restore_args(&id, false);
        args.secrets.files.push(app.file.clone());
        args.writer = Some(sealed_restore::seals());
        let error = parallel::restore_now(&args, &app.f.dest, &target)
            .await
            .unwrap_err();
        let why = format!("{error:#}");
        assert!(
            why.contains("_front/main/0/document") && why.contains("key 0"),
            "{why}"
        );
        assert_eq!(list_bounded(&target, "").await.unwrap(), before);
    }
}

#[tokio::test]
async fn a_bad_chunk_stops_an_in_place_restore_before_the_first_write() {
    let app = App::sealed(Use::Sealed).await;
    set_floor(&app.f.source, sealed_restore::seals()).await;
    let key = first_key(&app).await;
    let mut bytes = seal_file(&key, &name("bad"), "text/plain", b"document").unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    let id = file_run(&app, "bad", &bytes).await;
    let mut args = restore_args(&id, true);
    args.bucket = "s3://source".into();
    args.deploy = Some(DeployChoice::Backup);
    args.writer = Some(sealed_restore::seals());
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
        let app = App::sealed(Use::Sealed).await;
        set_floor(&app.f.source, sealed_restore::seals()).await;
        let key = first_key(&app).await;
        let mut bytes = seal_file(&key, &name("bad"), "text/plain", &vec![2; size]).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        let id = file_run(&app, "bad", &bytes).await;
        let mut args = restore_args(&id, false);
        args.writer = Some(sealed_restore::seals());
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
