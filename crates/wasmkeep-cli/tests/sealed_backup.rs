//! `backup`, its restores and `cluster verify` of an app that is encrypted in the bucket
//! (ADR 0051), as an operator runs them, and what they leave on this machine
//! when they end, fail and are killed. Needs an S3 bucket
//! (`scripts/s3-suites.sh`).
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::panic)] // test code

#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::{ObjectStore, ObjectStoreExt as _, path::Path as Key};
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE;
use wasmkeep_server::sealed::{
    Form, ObjectName,
    file::{SealedFile, seal_file},
    peek,
};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{StateKeys, Use};
use wasmkeep_storage::{SqlValue, StateDir, Storage, StorageConfig};

#[path = "support/sealed_app.rs"]
mod sealed_app;
use sealed_app::{seal_app, secrets_key};

/// What the actors store.
const MARKER: &str = "the-patients-name";
/// Enough that a run lasts long enough to be killed in the middle.
const ACTORS: usize = 60;

fn command(tmp: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    command.args(args).env("TMPDIR", tmp);
    command
}

fn wasmkeep(tmp: &Path, args: &[&str]) -> (Output, String) {
    let out = command(tmp, args).output().unwrap();
    let text = [out.stdout.clone(), out.stderr.clone()].concat();
    let text = String::from_utf8(text).unwrap();
    // The commands' own words, to read with --no-capture.
    println!("$ wasmkeep {}\n{text}", args.join(" "));
    (out, text)
}

fn shows(bytes: &[u8]) -> bool {
    String::from_utf8_lossy(bytes).contains(MARKER)
}

/// The files under `dir` that show what the actors store. One that goes
/// meanwhile shows nothing.
fn shown_under(dir: &Path) -> Vec<PathBuf> {
    let mut shown = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            shown.extend(shown_under(&path));
        } else if std::fs::read(&path).is_ok_and(|bytes| shows(&bytes)) {
            shown.push(path);
        }
    }
    shown
}

async fn objects(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<(Key, Vec<u8>)> {
    let listed: Vec<_> = store
        .list(Some(&Key::from(prefix)))
        .try_collect()
        .await
        .unwrap();
    futures_util::stream::iter(listed)
        .map(|meta| async move {
            let body = store.get(&meta.location).await.unwrap().bytes().await;
            (meta.location, body.unwrap().to_vec())
        })
        .buffered(16)
        .collect()
        .await
}

/// A deployed app of [`ACTORS`] actors, each at its first snapshot.
async fn write_app(store: &Arc<dyn ObjectStore>, prefix: &str, root: &StateRoot) {
    for (name, body) in [
        ("current", "v1 1 3\n"),
        ("v1/manifest", "wasmkeep-manifest 1\n"),
    ] {
        let at = Key::from(format!("{prefix}/apps/acme/shop/{name}"));
        store.put(&at, body.into()).await.unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let place = StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: root.tenant().into(),
    };
    let storage = Storage::new(StorageConfig::new(dir.path()), place);
    let mut db = storage.open("cart", "alice").unwrap();
    db.exec("CREATE TABLE items(name TEXT, more BLOB)", &[])
        .unwrap();
    let value = SqlValue::Text(MARKER.into());
    db.exec("INSERT INTO items VALUES(?, randomblob(100000))", &[value])
        .unwrap();
    db.start_capture().unwrap();
    let ltx = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    assert!(shows(&ltx), "the marker cannot be looked for");
    let object = snapshot_key(SegmentId {
        generation: 1,
        txid: 1,
    });
    for n in 0..ACTORS {
        // One is the actor that its database says it is.
        let name = if n == 0 {
            "alice".into()
        } else {
            format!("a{n}")
        };
        let at = root.bucket_key(Family::History, &format!("cart/{name}/{object}"));
        store.put(&Key::from(at), ltx.clone().into()).await.unwrap();
    }
}

/// Backs up the app of `<base>/live` to `<base>/archive`, and restores it into
/// another prefix and in place, as the release that seals state does: the version
/// of this one may still be the one before, whose own command refuses. An
/// encrypted app has that release as its upgrade floor, and so has a run of it.
/// Without `bucket` nothing makes a client of its own, and any store does.
async fn restored(
    store: &Arc<dyn ObjectStore>,
    bucket: Option<&str>,
    base: &str,
    (key, file): (&SecretsKey, &str),
) {
    #[derive(clap::Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let (live, archive, copy) = (
        format!("{base}/live"),
        format!("{base}/archive"),
        format!("{base}/copy"),
    );
    let url = |prefix: &str| format!("s3://{}/{prefix}", bucket.unwrap_or("memory"));
    let floor = Key::from(format!("{live}/formats/acme/shop/floor"));
    let floored = wasmkeep_cluster::app_format::floor::encode(FILES_SEALING_RELEASE);
    store.put(&floor, floored.into()).await.unwrap();
    let parsed = |args: &[&str]| {
        let args = [&["wasmkeep"], args].concat();
        let cli = <Cli as clap::Parser>::parse_from(args);
        cli.command.as_version(FILES_SEALING_RELEASE)
    };
    let run = async |args: &[&str], from: &str, to: &str| {
        let command = parsed(args);
        if [from, to].contains(&live.as_str()) && bucket.is_some() {
            // All that the command does, its two clients included.
            let ran = tokio::task::spawn_blocking(move || wasmkeep_cli::backup::run(&command));
            return ran.await.unwrap().map(|()| None);
        }
        let late = std::time::Duration::ZERO;
        wasmkeep_cli::backup::execute_with_stores(&command, store, from, store, to, late).await
    };
    let (from, to) = (url(&live), url(&archive));
    let create = ["create", "--bucket", &from, "--to", &to];
    let create = [&create[..], &["--app", "acme/shop", "--secrets-key", file]].concat();
    let root = StateRoot::new(&live, "acme", "shop");
    let keys = StateKeys::new(store.clone(), &live, "acme", "shop");
    sealed_app::seal_files(&keys, key).await;
    let data = keys.read(std::slice::from_ref(key), 0).await.unwrap();
    let name = ObjectName::file(&root, "_front/main/0", "dir/a~b");
    let sealed = seal_file(&data, &name, "text/plain", MARKER.as_bytes()).unwrap();
    let epoch = wasmkeep_server::blobs::epoch(None, None);
    let at = Key::parse(format!(
        "{live}/state/acme/shop/blobs/{epoch}/_front/main/0/dir/a~b"
    ))
    .unwrap();
    store.put(&at, sealed.clone().into()).await.unwrap();
    run(&create, &live, &archive).await.unwrap();
    if bucket.is_some() {
        let tmp = tempfile::tempdir().unwrap();
        let keyed = ["--secrets-key", file];
        let inventory = [
            "app",
            "files",
            "--bucket",
            &from,
            "--app",
            "acme/shop",
            "--concurrency",
            "2",
            "--json",
        ];
        for (extra, checked) in [(&[][..], 0), (&keyed[..], 1)] {
            let (out, text) = wasmkeep(tmp.path(), &[&inventory[..], extra].concat());
            assert!(out.status.success(), "{text}");
            assert!(
                String::from_utf8_lossy(&out.stderr).contains("range request"),
                "{text}"
            );
            let found: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(found["by_key"]["0"]["files"], 1);
            assert_eq!(found["by_key"]["0"]["bytes"], sealed.len());
            assert_eq!(found["headers_checked"], checked);
        }
        let verify = ["backup", "verify", "--deep", "--from", &to];
        let (out, text) = wasmkeep(tmp.path(), &[&verify[..], &keyed].concat());
        assert!(
            out.status.success() && text.contains("Opened 1 sealed file"),
            "{text}"
        );
        let (out, text) = wasmkeep(tmp.path(), &verify);
        assert_eq!(out.status.code(), Some(2), "{text}");
    }
    // Another prefix is a copy, which draws a data key of its own. Where the run
    // was made, by what the two commands read of the environment, none is drawn.
    for (target, in_place, number) in [(&copy, false, 1), (&live, true, 0)] {
        let (from, to) = (url(&archive), url(target));
        let mut args = vec!["restore", "--from", &from, "--bucket", &to];
        args.extend(["--app", "acme/shop"]);
        if in_place {
            args.push("--in-place");
        }
        let refused = run(&args, &archive, target).await.unwrap_err();
        let refused = format!("{refused:#}");
        assert!(
            refused.contains(key.id()) && refused.contains("--secrets-key"),
            "{refused}"
        );
        args.extend(["--secrets-key", file]);
        run(&args, &archive, target)
            .await
            .unwrap_or_else(|e| panic!("{target}: {e:#}"));
        let keys = StateKeys::new(Arc::clone(store), target, "acme", "shop");
        let read = keys.read_current(std::slice::from_ref(key)).await;
        let (stands, _) = read.unwrap().unwrap();
        assert_eq!((stands.number, stands.used), (number, Use::SealedOnly));
        let numbers: Vec<_> = keys.list().await.unwrap().into_keys().collect();
        assert_eq!(numbers, (0..=number).collect::<Vec<_>>(), "{target}");
        let files = objects(store, &format!("{target}/state/acme/shop/blobs")).await;
        assert_eq!(files.len(), 1);
        let (path, bytes) = &files[0];
        assert!(!path.as_ref().contains(&epoch));
        assert!(path.as_ref().ends_with("/_front/main/0/dir/a~b"));
        assert_eq!(bytes, &sealed);
        let brought = keys.read(std::slice::from_ref(key), 0).await.unwrap();
        let opened = SealedFile::open([&brought], &name, bytes, bytes.len() as u64, 0).unwrap();
        let span = opened.span(0, opened.size()).unwrap().unwrap();
        let chunks = bytes[span.object.start as usize..].to_vec();
        let mut reader = opened.read(span);
        reader.push(chunks.into());
        assert_eq!(reader.next().unwrap().unwrap(), MARKER);
        assert!(reader.next().unwrap().is_none());
        reader.end().unwrap();
        let history = keys.history(None).await.unwrap();
        assert_eq!((history.plain, history.total()), (0, ACTORS as u64));
        for (at, body) in objects(store, target).await {
            assert!(!shows(&body), "{at}");
        }
    }
}

/// What the S3 test below does with [`restored`], on every run of the tests.
#[tokio::test(flavor = "multi_thread")]
async fn an_encrypted_app_is_restored_as_a_copy_and_in_place() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("base/live", "acme", "shop");
    write_app(&store, "base/live", &root).await;
    let files = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(files.path(), "key");
    seal_app(&store, &root, &key, Use::SealedOnly).await;
    restored(&store, None, "base", (&key, file.to_str().unwrap())).await;
}

/// A version from before the release that encrypts, on an app that one encrypted:
/// what each command does, as the operator of a cluster upgraded elsewhere meets
/// it. It reads the app and its backups in full, given the key. It writes nothing
/// into it, nor into a new place.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_encrypts_nothing_reads_an_encrypted_app_and_writes_none() {
    #[derive(clap::Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    if this >= FILES_SEALING_RELEASE {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("base/live", "acme", "shop");
    write_app(&store, "base/live", &root).await;
    let files = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(files.path(), "key");
    let file = file.to_str().unwrap();
    seal_app(&store, &root, &key, Use::SealedOnly).await;
    let floor = Key::from("base/live/formats/acme/shop/floor");
    let body = format!("wasmkeep-floor 1\n{FILES_SEALING_RELEASE}\nstate-sealed\n");
    store.put(&floor, body.into()).await.unwrap();
    let run = async |args: &[&str], from: &str, to: &str| {
        let args = [&["wasmkeep"], args, &["--secrets-key", file]].concat();
        let command = <Cli as clap::Parser>::parse_from(args).command;
        let late = std::time::Duration::ZERO;
        let ran =
            wasmkeep_cli::backup::execute_with_stores(&command, &store, from, &store, to, late);
        ran.await
    };
    let [live, archive, copy] = ["base/live", "base/archive", "base/copy"];
    let url = |at: &str| format!("s3://memory/{at}");
    let (from, to) = (url(live), url(archive));
    let create = [
        "create",
        "--bucket",
        &from,
        "--to",
        &to,
        "--app",
        "acme/shop",
    ];
    run(&create, live, archive).await.unwrap();
    let before = [objects(&store, live).await, objects(&store, copy).await];
    for (target, in_place) in [(copy, None), (live, Some("--in-place"))] {
        let bucket = url(target);
        let mut args = vec!["restore", "--from", &to, "--bucket", &bucket];
        args.extend(["--app", "acme/shop"]);
        args.extend(in_place);
        let refused = run(&args, archive, target).await.unwrap_err();
        let refused = format!("{refused:#}");
        println!("{refused}");
        assert!(
            refused.contains(&FILES_SEALING_RELEASE.to_string()),
            "{refused}"
        );
    }
    let mut after = [objects(&store, live).await, objects(&store, copy).await];
    let mut before = before;
    for all in before.iter_mut().chain(&mut after) {
        all.sort();
    }
    assert!(after == before, "something was written");
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_a_backup_of_an_encrypted_app_leaves_nothing_plain() {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let id = wasmkeep_cluster::control::new_request_id();
    let base = format!("sealed-backup-{id}");
    let (prefix, archive) = (format!("{base}/live"), format!("{base}/archive"));
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .build()
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);
    let root = StateRoot::new(&prefix, "acme", "shop");
    write_app(&store, &prefix, &root).await;
    let files = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(files.path(), "key");
    let (_, other) = secrets_key(files.path(), "other");
    seal_app(&store, &root, &key, Use::SealedOnly).await;

    let (live, to) = (
        format!("s3://{bucket}/{prefix}"),
        format!("s3://{bucket}/{archive}"),
    );
    let work = tempfile::tempdir().unwrap();
    let (tmp, cache) = (work.path().join("tmp"), work.path().join("cache"));
    std::fs::create_dir(&tmp).unwrap();
    let [file, other, cached] = [&file, &other, &cache].map(|f| f.to_str().unwrap());
    let create = [
        "backup",
        "create",
        "--bucket",
        &live,
        "--to",
        &to,
        "--app",
        "acme/shop",
        "--cache",
        cached,
        "--history",
        "all",
    ];
    let verify = ["backup", "verify", "--from", &to];
    let deep = ["cluster", "verify", "--bucket", &live, "--deep"];
    let given = |args: &[&str], more: &[&str]| {
        let (out, text) = wasmkeep(&tmp, &[args, more].concat());
        assert!(!text.contains(MARKER), "{text}");
        (out.status.code(), text)
    };
    let left = || std::fs::read_dir(&tmp).unwrap().count();
    let nothing_plain = async |when: &str| {
        assert_eq!(shown_under(work.path()), Vec::<PathBuf>::new(), "{when}");
        for (at, body) in objects(&store, &archive).await {
            assert!(!shows(&body), "{at} {when}");
        }
    };

    // Killed outright while a database is replayed: that one stays, until the
    // next command. By a signal it hears: nothing does.
    let caught = |args: &[&str], outright: bool| {
        use rustix::process::{Pid, Signal, kill_process};
        let mut child = command(&tmp, args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pid = Pid::from_child(&child);
        loop {
            // Stopped first, so that what is there stays there.
            kill_process(pid, Signal::STOP).unwrap();
            if !shown_under(&tmp).is_empty() {
                break;
            }
            kill_process(pid, Signal::CONT).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(1));
            if child.try_wait().unwrap().is_some() {
                return false;
            }
        }
        if outright {
            child.kill().unwrap();
        } else {
            kill_process(pid, Signal::TERM).unwrap();
            kill_process(pid, Signal::CONT).unwrap();
        }
        assert!(!child.wait().unwrap().success());
        // All that a command keeps is in one place, which the next one finds.
        assert_eq!(left(), usize::from(outright));
        true
    };
    let killed = |args: &[&str], outright| {
        assert!(caught(args, outright), "ended before the kill");
    };
    let with_key = [&create[..], &["--secrets-key", file]].concat();
    for outright in [true, false] {
        killed(&with_key, outright);
        if outright {
            assert!(!shown_under(&tmp).is_empty());
            let (_, text) = given(&with_key, &[]);
            assert!(text.contains("a command that was killed"), "{text}");
        }
        assert_eq!(left(), 0);
        nothing_plain("after a kill").await;
        // The next is from the beginning, into an empty cache.
        for (at, _) in objects(&store, &archive).await {
            store.delete(&at).await.unwrap();
        }
        std::fs::remove_dir_all(&cache).unwrap();
    }

    // It ends.
    let (code, text) = given(&create, &["--secrets-key", file]);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("carries its data keys"), "{text}");
    assert!(text.contains(key.id()), "{text}");
    assert!(shown_under(&cache).is_empty() && std::fs::read_dir(&cache).unwrap().count() > 0);
    let opened: &[&str] = &["--secrets-key", file];
    let (code, text) = given(&verify, opened);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("60/60 actors"), "{text}");
    assert!(text.contains("60 encrypted objects opened"), "{text}");
    for (more, wanted, said) in [
        (&[][..], 2, "Error: no verdict: 60 actors are encrypted"),
        (&["--digests-only"][..], 0, "by digest only"),
    ] {
        let (code, text) = given(&verify, more);
        assert_eq!(code, Some(wanted), "{text}");
        // Who wrote the run is said first, with or without a verdict.
        let (writer, rest) = text.split_once('\n').unwrap();
        let says = format!(": written by {}", wasmkeep_cluster::VERSION);
        assert!(writer.ends_with(&says), "{text}");
        assert!(rest.starts_with("Checked 0/60 actors"), "{text}");
        assert!(text.contains("NOT opened"), "{text}");
        assert!(text.contains(said), "{text}");
    }
    killed(&[&verify[..], opened].concat(), true);
    let (code, text) = given(&verify, opened);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("a command that was killed"), "{text}");
    // An actor of the live app from the run: staged encrypted, with the key.
    let one = [
        "actor",
        "restore",
        "cart/alice",
        "--app",
        "acme/shop",
        "--bucket",
        &live,
        "--from",
        &to,
        "--txid",
        "1",
        "--no-wait",
    ];
    let restores = format!("{prefix}/state/acme/shop/restores");
    let (code, text) = given(&one, &[]);
    assert_eq!(code, Some(1), "{text}");
    assert!(
        text.contains(key.id()) && text.contains("--secrets-key"),
        "{text}"
    );
    assert!(objects(&store, &restores).await.is_empty());
    // Killed while its database is there: it goes with the next command. It is
    // there for a moment only, so more than once if need be.
    let with_key = [&one[..], &["--secrets-key", file]].concat();
    let mut tries = 0..50;
    assert!(tries.any(|_| caught(&with_key, true)), "never seen");
    for (at, _) in objects(&store, &restores).await {
        store.delete(&at).await.unwrap();
    }
    assert!(!shown_under(&tmp).is_empty());
    let (code, text) = given(&one, &["--secrets-key", file]);
    assert!(text.contains("a command that was killed"), "{text}");
    assert_eq!(left(), 0);
    assert_eq!(code, Some(0), "{text}");
    let staged = objects(&store, &restores).await;
    assert_eq!(staged.len(), 2);
    for (at, body) in staged {
        let sealed = matches!(peek(&body), Ok(Form::Sealed { number: 0, .. }));
        assert_eq!(sealed, at.as_ref().ends_with(".ltx"), "{at}");
        assert!(!shows(&body), "{at}");
        store.delete(&at).await.unwrap();
    }
    let (code, text) = given(&deep, &["--secrets-key", file]);
    assert_eq!(code, Some(0), "{text}");
    assert!(
        text.contains("60 history objects encrypted, 0 plain"),
        "{text}"
    );
    assert_eq!(left(), 0);
    nothing_plain("after success").await;

    // Another key, and none: named, and never the key itself.
    let otherwise: &[&str] = &["--secrets-key", other];
    for (args, more, code) in [
        (&create[..], &["--secrets-key", other][..], 1),
        (&create[..], &[][..], 1),
        (&verify[..], otherwise, 2),
        (&deep[..], &["--secrets-key", other][..], 2),
        (&deep[..], &[][..], 2),
    ] {
        let (ran, text) = given(args, more);
        assert_eq!(ran, Some(code), "{text}");
        assert!(text.contains(key.id()), "{text}");
        assert!(text.contains("--secrets-key"), "{text}");
        for file in [file, other] {
            let secret = std::fs::read_to_string(file).unwrap();
            let secret = secret.lines().max_by_key(|line| line.len()).unwrap();
            assert!(secret.len() >= 32 && !text.contains(secret));
        }
    }

    restored(&store, Some(&bucket), &base, (&key, file)).await;

    // It fails.
    let (at, mut body) = objects(&store, &format!("{prefix}/state")).await.remove(0);
    let last = body.len() - 1;
    body[last] ^= 1;
    store.put(&at, body.into()).await.unwrap();
    let (code, text) = given(&create, &["--secrets-key", file]);
    assert_eq!(code, Some(1), "{text}");
    let (code, text) = given(&deep, &["--secrets-key", file]);
    assert_eq!(code, Some(1), "{text}");
    assert!(text.contains(at.as_ref()), "{text}");
    assert_eq!(left(), 0);
    nothing_plain("after a failure").await;
    for (at, _) in objects(&store, &base).await {
        store.delete(&at).await.unwrap();
    }
}
