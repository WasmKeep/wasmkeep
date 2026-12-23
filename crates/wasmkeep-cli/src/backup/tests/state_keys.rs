//! An app's wrapped data keys (ADR 0051, section 2) through every command
//! here that deletes: they are under `formats/`, which none of them lists
//! or writes, so no restore, undo or prune loses one. Their names are the
//! ones `wasmkeep_server::state_keys` writes. Nothing is sealed under them yet:
//! a backup of an app that is encrypted takes its key (`sealed.rs`).

use super::*;

const KEYS: [(&str, &[u8]); 4] = [
    (
        "formats/acme/shop/state-keys/0000000000000000.0123456789abcdef",
        b"wrapped",
    ),
    ("formats/acme/shop/state-keys/0000000000000000.id", b"id"),
    (
        "formats/acme/shop/state-keys-retired/0123456789abcdef",
        b"retired\n",
    ),
    (
        "formats/acme/shop/state-keys/current",
        b"0000000000000000 0000000000000000 unused 00\n",
    ),
];

async fn plant(store: &Store) {
    for (key, body) in KEYS {
        put(store, key, body.to_vec(), false).await.unwrap();
    }
}

async fn assert_kept(store: &Store, after: &str) {
    for (key, body) in KEYS {
        let kept = optional(store, key).await.unwrap();
        assert_eq!(kept.as_deref(), Some(body), "{key} after {after}");
    }
}

async fn restore(f: &Fixture, args: &Restore, target: &Store) -> anyhow::Result<()> {
    let late = std::time::Duration::ZERO;
    restore::execute(args, &f.dest, "", target, "", late).await
}

/// Backups and in-place restores, with the deploy kept or replaced, and the
/// run each leaves to undo it.
#[tokio::test]
async fn data_keys_survive_backups_and_restores_in_place() {
    let mut f = Fixture::new().await;
    f.increment().await;
    plant(&f.source).await;
    let id = f.create().await;
    assert_kept(&f.source, "a backup").await;
    for deploy in [None, Some(DeployChoice::Backup)] {
        let mut args = restore_args(&id, true);
        args.deploy = deploy;
        restore(&f, &args, &f.source).await.unwrap();
        assert_kept(&f.source, "a restore in place").await;
    }
    let undo = latest(&f.dest, "").await.unwrap().unwrap();
    assert_ne!(undo, id);
    let mut args = restore_args(&undo, true);
    args.deploy = Some(DeployChoice::Backup);
    restore(&f, &args, &f.source).await.unwrap();
    assert_kept(&f.source, "the undo of a finished restore").await;
}

/// An in-place restore stopped in its copy phase, then undone: the undo
/// removes every other key under `apps/<t>/<a>/`.
#[tokio::test]
async fn data_keys_survive_an_interrupted_restore_undone() {
    let f = Fixture::new().await;
    let id = f.create().await;
    plant(&f.source).await;
    // Another manifest under the same name stops the copy.
    let manifest = b"wasmkeep-manifest 1".to_vec();
    put(&f.source, "apps/acme/shop/v1/manifest", manifest, true)
        .await
        .unwrap();
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    assert!(restore(&f, &args, &f.source).await.is_err());
    assert_kept(&f.source, "an interrupted restore").await;
    let fence = read(&f.source, "apps/acme/shop/restoring", META_MAX);
    let journal: Value = serde_json::from_slice(&fence.await.unwrap()).unwrap();
    assert_eq!(journal["phase"], "copy");
    // Why they are not under `apps/`: what is there goes.
    let beside = "apps/acme/shop/state-keys/current";
    put(&f.source, beside, b"x".to_vec(), false).await.unwrap();
    args.run = Some(text(&journal, "before_restore").unwrap().into());
    restore(&f, &args, &f.source).await.unwrap();
    assert_kept(&f.source, "the undo of an interrupted restore").await;
    assert!(optional(&f.source, beside).await.unwrap().is_none());
}

/// A root with no state but with the keys of the app deleted from it: a
/// restore into it, and one given up with `--abort`, keep them.
#[tokio::test]
async fn data_keys_of_a_deleted_app_survive_a_restore_into_its_empty_root() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    plant(&target).await;
    restore(&f, &restore_args(&id, false), &target)
        .await
        .unwrap();
    assert_kept(&target, "a restore into a fresh root").await;

    let target: Store = Arc::new(object_store::memory::InMemory::new());
    plant(&target).await;
    let faulty: Store = Arc::new(FailMutation {
        inner: target.clone(),
        count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        fail: usize::MAX,
        lost: false,
        stray: true,
    });
    let mut args = restore_args(&id, false);
    assert!(restore(&f, &args, &faulty).await.is_err());
    args.abort = true;
    args.run = None;
    restore(&f, &args, &target).await.unwrap();
    let fence = optional(&target, "apps/acme/shop/restoring").await.unwrap();
    assert!(fence.is_none(), "not given up");
    assert_kept(&target, "a restore given up").await;
}

/// A prune of archives kept in the very root of the app's bucket.
#[tokio::test]
async fn data_keys_survive_a_prune_in_the_same_bucket() {
    let mut f = Fixture::new().await;
    f.dest = Arc::clone(&f.source);
    plant(&f.source).await;
    let first = f.create().await;
    f.create().await;
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    assert!(load(&f.dest, "", &first).await.is_err(), "nothing pruned");
    assert_kept(&f.source, "a prune").await;
}
