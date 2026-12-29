//! Restore fences and stale local files (ADR 0033 section 5).
use super::app_delete::{app_node_following, deploy};
use super::deletes::read;
use super::*;
use object_store::{ObjectStoreExt, path::Path as Key};

#[tokio::test(flavor = "multi_thread")]
async fn restore_fence_stops_nodes_and_invalidates_offline_files() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let offline = tempfile::tempdir().unwrap();
    let (old, old_follow) = app_node_following("offline", offline.path(), &store)
        .await
        .unwrap();
    assert_eq!(read(old.addr, "saved").await, "0");
    assert_eq!(
        send(old.addr, "POST", "/actor/t/saved/durable", "")
            .await
            .body
            .trim(),
        "1"
    );
    let run = archive_command(
        &[
            "create",
            "--bucket",
            "s3://live",
            "--to",
            "s3://archive",
            "--app",
            "default/shop",
        ],
        &store,
        &archive,
    )
    .await
    .unwrap();
    assert_eq!(read(old.addr, "absent").await, "0");
    assert_eq!(
        send(old.addr, "POST", "/actor/t/absent/durable", "")
            .await
            .body
            .trim(),
        "1"
    );
    old_follow.abort();
    drop(old);
    let other_dir = tempfile::tempdir().unwrap();
    let other = node_with(
        "other-app",
        other_dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    assert_eq!(read(other.addr, "unrelated").await, "0");
    let dir = tempfile::tempdir().unwrap();
    let (watched, reads, _) = super::change_marker::Watched::over(&store);
    let (node, follows) = app_node_following("restore-node", dir.path(), &watched)
        .await
        .unwrap();
    assert_eq!(read(node.addr, "old").await, "0");
    // The second marker read follows the initial full read. Publishing
    // after it cannot be noticed incidentally by that initial scan.
    tokio::time::timeout(Duration::from_secs(10), async {
        while super::change_marker::reads_of(&reads, "changed") < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the restore follower never completed its initial full read");
    store
        .put(
            &Key::from("apps/default/shop/restoring"),
            b"run".to_vec().into(),
        )
        .await
        .unwrap();
    // Like the restore executor, announce the fence after writing it:
    // the follower otherwise waits for its minute fallback.
    wasmkeep_server::apps::announce_change(store.as_ref(), "", "default", "shop")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), node.service.app_deleted())
        .await
        .expect("restore did not stop node");
    assert_eq!(
        send(node.addr, "GET", "/actor/t/old/durable", "")
            .await
            .status,
        503
    );
    follows.await.unwrap();
    let local = wasmkeep_server::local_app_dir(offline.path(), "default", "shop");
    std::fs::create_dir_all(&local).unwrap();
    std::fs::write(local.join("stale.db"), b"must disappear").unwrap();
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    assert!(app.prepare_local(&local).await.is_err());
    // The hand-written fence above tests a running node's stop path. Remove
    // that synthetic request, then drive the real CLI executor end to end.
    store
        .delete(&Key::from("apps/default/shop/restoring"))
        .await
        .unwrap();
    wasmkeep_server::apps::announce_change(store.as_ref(), "", "default", "shop")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !wasmkeep_server::apps::live_nodes(
            store.clone(),
            "",
            "default",
            "shop",
            super::now_ms(),
        )
        .await
        .unwrap()
        .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    archive_command(
        &[
            "restore",
            "--from",
            "s3://archive",
            "--bucket",
            "s3://live",
            "--app",
            "default/shop",
            "--in-place",
            "--run",
            &run,
        ],
        &archive,
        &store,
    )
    .await;
    assert!(
        store
            .get(&Key::from("apps/default/shop/restoring"))
            .await
            .is_err()
    );
    app.prepare_local(&local).await.unwrap();
    assert!(!local.join("stale.db").exists());
    std::fs::write(local.join("keep"), b"same incarnation").unwrap();
    app.prepare_local(&local).await.unwrap();
    assert!(local.join("keep").exists());
    let (restarted, follow) = app_node_following("offline", offline.path(), &store)
        .await
        .unwrap();
    assert_eq!(
        read(restarted.addr, "saved").await,
        "1",
        "archived actor lost"
    );
    assert_eq!(
        read(restarted.addr, "absent").await,
        "0",
        "stale actor resurrected from disk"
    );
    assert_eq!(
        read(other.addr, "unrelated").await,
        "0",
        "other app was interrupted"
    );
    follow.abort();
}

pub(super) async fn archive_command(
    args: &[&str],
    source: &Arc<dyn ObjectStore>,
    target: &Arc<dyn ObjectStore>,
) -> Option<String> {
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let cli = Cli::parse_from(std::iter::once("backup").chain(args.iter().copied()));
    wasmkeep_cli::backup::execute_with_stores(
        &cli.command,
        source,
        "",
        target,
        "",
        Duration::from_millis(10),
    )
    .await
    .unwrap()
}

/// A staged historical state is written at a new position by the live owner.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_replaces_at_a_new_head_and_survives_a_second_node() {
    use wasmkeep_cluster::{actor_restore::Request, control, state_root::StateRoot};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let a = node_configured(
        "restore-a",
        dirs[0].path(),
        &seen,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |c| {
            c.batched.insert("t".into());
            c.max_unsent_age = Duration::from_secs(5);
        },
    )
    .await;
    let b = node_with(
        "restore-b",
        dirs[1].path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "rewind", 1).await;
    let root = StateRoot::new("", "default", "default");
    let address = wasmkeep_runtime::ActorAddress::new("default", "t", "rewind").unwrap();
    let saved = tempfile::tempdir().unwrap();
    let path = saved.path().join("saved.db");
    let export = wasmkeep_server::history::export(
        &store,
        &root,
        &address,
        wasmkeep_server::history::Point::Head,
        &path,
        1024 * 1024,
    )
    .await
    .unwrap();
    // Snapshot the raw export using the same WAL capture as an owner.
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(saved.path().join("staged")),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let staged_path = storage.db_path("t", "rewind");
    std::fs::create_dir_all(staged_path.parent().unwrap()).unwrap();
    std::fs::copy(&path, &staged_path).unwrap();
    let mut db = storage.open("t", "rewind").unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    let bytes = all.to_ltx(1, export.position.txid, 1).unwrap();
    drop(db);
    assert_eq!(
        send(a.addr, "POST", "/actor/t/rewind/durable", "")
            .await
            .body
            .trim(),
        "2"
    );
    // Leave plain events pending on a batched hold. The restore must flush
    // them before it can select its reset position.
    flaky.hold_wal_puts.send_replace(true);
    for n in 1..=3 {
        assert_eq!(
            send(a.addr, "POST", "/actor/t/rewind/plain", "")
                .await
                .body
                .trim(),
            n.to_string()
        );
    }
    eventually("a plain upload is held", async || {
        flaky.held_wal_puts.load(Ordering::SeqCst) > 0
    })
    .await;
    // Keep the request after a's successful replacement so b must replay it.
    // This deterministically exercises the race with the observer of `.done`:
    // a replay fences at a newer generation. What the request's state says stays.
    flaky.fail_request_deletes.store(true, Ordering::SeqCst);
    let key = control::checked_restore_key(&root, "t", "rewind", "0123456789abcdef").unwrap();
    let request = Request {
        // An archive's, which names no transaction of the live history.
        source: "an archive".into(),
        size: bytes.len() as u64,
        page_size: all.page_size,
        checksum: all.post_apply.value(),
        if_head: None,
        app: None,
        origin: None,
        hold: None,
        moment: None,
    };
    store
        .put(&Key::from(format!("{key}.ltx")), bytes.into())
        .await
        .unwrap();
    store
        .put(&Key::from(key.clone()), request.encode().into())
        .await
        .unwrap();
    store
        .put(
            &Key::from(control::CHANGED),
            b"restore-test".to_vec().into(),
        )
        .await
        .unwrap();
    {
        // A pending upload is still preflight: it must not close upgrade
        // admission. An incomplete handshake answers immediately without
        // queueing an actor event behind the flush.
        let reply = send(a.addr, "GET", "/actor/t/rewind", "Upgrade: websocket\r\n").await;
        assert_eq!(reply.status, 400);
        assert!(!ended_as(&store, &key, "done").await);
        flaky.hold_wal_puts.send_replace(false);
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let head = head_of(&store, "rewind").await;
            if ended_as(&store, &key, "done").await && head.generation > export.position.generation
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("second node never acknowledged the replay");
    // The durable marker retains its txid across a replay. Check
    // that exact history boundary so a valid hold abandoned before the reset
    // still fails, even though the replay legitimately changes generations.
    let replaced = actor_restore_meta(&store, "rewind", "replaced")
        .await
        .unwrap();
    let txid = replaced
        .strip_prefix("restore ")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(txid > export.position.txid, "history was rewound");
    let replacement = wasmkeep_server::history::export_raw(
        &store,
        &root,
        &address,
        wasmkeep_server::history::Point::Txid(txid),
        &saved.path().join("replacement.db"),
        1024 * 1024,
    )
    .await
    .unwrap();
    assert_eq!(
        replacement.position.generation, export.position.generation,
        "restore abandoned a valid hold instead of flushing it"
    );
    // Prove the full flush, not just that the replacement kept its hold:
    // all three plain writes must be replayable immediately before the reset.
    let flushed_path = saved.path().join("flushed.db");
    wasmkeep_server::history::export(
        &store,
        &root,
        &address,
        wasmkeep_server::history::Point::Txid(txid - 1),
        &flushed_path,
        1024 * 1024,
    )
    .await
    .unwrap();
    assert_eq!(
        wasmkeep_storage::readonly::query(
            &flushed_path,
            "SELECT value FROM config WHERE key = 'plain'"
        )
        .unwrap()
        .values,
        vec![vec![wasmkeep_storage::SqlValue::Integer(3)]],
        "restore did not flush every plain write before the replacement"
    );
    let old_path = saved.path().join("old-still-replayable.db");
    wasmkeep_server::history::export_raw(
        &store,
        &root,
        &address,
        wasmkeep_server::history::Point::Txid(export.position.txid),
        &old_path,
        1024 * 1024,
    )
    .await
    .unwrap();
    assert_eq!(read(b.addr, "rewind").await, "1");
    assert_eq!(
        send(b.addr, "POST", "/actor/t/rewind/durable", "")
            .await
            .body
            .trim(),
        "2"
    );
    assert_eq!(read(a.addr, "rewind").await, "2");
    assert!(store.head(&Key::from(key)).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_refuses_absent_conflicting_corrupt_and_other_page_size() {
    use wasmkeep_cluster::{
        actor_restore::Request, control, replication::SegmentId, state_root::StateRoot,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-refusals",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "present", 1).await;
    let root = StateRoot::new("", "default", "default");
    for (i, name, expected, page_size, if_head) in [
        (1, "missing", "absent", 4096, None),
        (
            2,
            "present",
            "conflict",
            4096,
            Some(SegmentId {
                generation: u64::MAX,
                txid: 1,
            }),
        ),
        (3, "present", "refused", 512, None),
        (4, "present", "refused", 4096, None),
    ] {
        let id = format!("{i:016x}");
        let key = control::checked_restore_key(&root, "t", name, &id).unwrap();
        let request = Request {
            source: "test".into(),
            size: 1,
            page_size,
            checksum: 1,
            if_head,
            app: None,
            origin: None,
            hold: None,
            moment: None,
        };
        store
            .put(&Key::from(format!("{key}.ltx")), vec![0].into())
            .await
            .unwrap();
        store
            .put(&Key::from(key.clone()), request.encode().into())
            .await
            .unwrap();
        store
            .put(&Key::from(control::CHANGED), id.into_bytes().into())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !ended_as(&store, &key, expected).await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {expected} outcome for case {i}"));
        if i == 3 {
            let (_, why) = restore_ended(&store, &key).await.unwrap();
            assert!(why.contains("page size differs"), "{why}");
        }
        assert_eq!(read(a.addr, "present").await, "1", "refusal changed data");
    }
}

/// Construct a real, checksum-valid historical snapshot, also returning its head.
/// A map held at the deploy `seq`, of whose part nothing is known.
fn held_at(seq: u64) -> wasmkeep_cluster::actor_restore::Hold {
    wasmkeep_cluster::actor_restore::Hold { seq, part: None }
}

pub(super) async fn actor_restore_stage(
    store: &Arc<dyn ObjectStore>,
    name: &str,
) -> (Vec<u8>, wasmkeep_cluster::actor_restore::Request) {
    actor_restore_stage_of(store, "t", name).await
}

/// [`actor_restore_stage`] of an actor of any class.
pub(super) async fn actor_restore_stage_of(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
) -> (Vec<u8>, wasmkeep_cluster::actor_restore::Request) {
    let point = wasmkeep_server::history::Point::Head;
    let (_, bytes, request, _) = actor_restore_stage_at(store, class, name, point).await;
    (bytes, request)
}

/// [`actor_restore_stage_of`] at a point of its history: its transaction,
/// the snapshot, the request, and the database, to look into.
pub(super) async fn actor_restore_stage_at(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
    point: wasmkeep_server::history::Point,
) -> (
    u64,
    Vec<u8>,
    wasmkeep_cluster::actor_restore::Request,
    wasmkeep_storage::ActorDb,
) {
    let tmp = tempfile::tempdir().unwrap();
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(tmp.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let path = storage.db_path(class, name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let export = wasmkeep_server::history::export_raw(
        store,
        &StateRoot::new("", "default", "default"),
        &wasmkeep_runtime::ActorAddress::new("default", class, name).unwrap(),
        point,
        &path,
        1 << 20,
    )
    .await
    .unwrap();
    let mut db = storage.open(class, name).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    let bytes = all
        .to_ltx(1, export.position.txid, export.timestamp_ms)
        .unwrap();
    let request = wasmkeep_cluster::actor_restore::Request {
        // An archive's, which names no transaction of the live history.
        source: "an archive".into(),
        size: bytes.len() as u64,
        page_size: all.page_size,
        checksum: all.post_apply.value(),
        if_head: None,
        app: None,
        origin: None,
        hold: None,
        moment: None,
    };
    (export.position.txid, bytes, request, db)
}

pub(super) async fn actor_restore_submit(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    id: &str,
    stage: &(Vec<u8>, wasmkeep_cluster::actor_restore::Request),
) -> String {
    actor_restore_submit_of(store, "t", name, id, stage).await
}

/// [`actor_restore_submit`] for an actor of any class.
pub(super) async fn actor_restore_submit_of(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
    id: &str,
    stage: &(Vec<u8>, wasmkeep_cluster::actor_restore::Request),
) -> String {
    let key = wasmkeep_cluster::control::checked_restore_key(
        &StateRoot::new("", "default", "default"),
        class,
        name,
        id,
    )
    .unwrap();
    store
        .put(&Key::from(format!("{key}.ltx")), stage.0.clone().into())
        .await
        .unwrap();
    store
        .put(&Key::from(key.clone()), stage.1.encode().into())
        .await
        .unwrap();
    store
        .put(
            &Key::from(wasmkeep_cluster::control::CHANGED),
            id.as_bytes().to_vec().into(),
        )
        .await
        .unwrap();
    key
}

pub(super) async fn actor_restore_outcome(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    suffix: &str,
) -> String {
    let said = std::cell::RefCell::new(None);
    eventually("restore outcome", async || {
        let ended = restore_ended(store, key).await;
        if let Some((outcome, why)) = &ended {
            assert!(
                outcome == suffix || outcome != "refused",
                "unexpected restore refusal: {why}"
            );
        }
        *said.borrow_mut() = ended.filter(|(outcome, _)| outcome == suffix);
        said.borrow().is_some()
    })
    .await;
    said.into_inner().unwrap().1
}

/// How the restore request at `key` ended, if it has, and what was said of it.
pub(super) async fn restore_ended(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> Option<(String, String)> {
    use wasmkeep_cluster::restore_state::{self, State};
    let state = store.get(&Key::from(restore_state::key(key))).await.ok()?;
    match State::decode(&state.bytes().await.unwrap()).unwrap() {
        State::Ended { outcome, said } => Some((outcome, said)),
        State::Claimed { .. } => None,
    }
}
/// Waits until it ended as `outcome`, and gives what was said of it.
async fn actor_restore_outcome_as(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    outcome: &str,
) -> String {
    let ended = async || ended_as(store, key, outcome).await;
    super::removal::within("the request ends", Duration::from_secs(20), ended).await;
    restore_ended(store, key).await.unwrap().1
}
/// Whether it ended as `outcome`.
pub(super) async fn ended_as(store: &Arc<dyn ObjectStore>, key: &str, outcome: &str) -> bool {
    restore_ended(store, key)
        .await
        .is_some_and(|(ended, _)| ended == outcome)
}

/// A node said how a request ended, and died before it deleted it: the next
/// node drops the request and restores nothing over what was written since.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_request_with_an_outcome_restores_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "told", 2).await;
    let stage = actor_restore_stage(&store, "told").await;
    let r = send(a.addr, "POST", "/actor/t/told/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"));
    for (id, outcome) in [
        ("2222222222222222", "absent"),
        ("3333333333333333", "refused"),
    ] {
        let key = wasmkeep_cluster::control::checked_restore_key(
            &StateRoot::new("", "default", "default"),
            "t",
            "told",
            id,
        )
        .unwrap();
        store
            .put(
                &Key::from(wasmkeep_cluster::restore_state::key(&key)),
                wasmkeep_cluster::restore_state::State::Ended {
                    outcome: outcome.into(),
                    said: "why".into(),
                }
                .encode()
                .into(),
            )
            .await
            .unwrap();
        actor_restore_submit(&store, "told", id, &stage).await;
        eventually("the request goes, and its database", async || {
            store.head(&Key::from(key.clone())).await.is_err()
                && store.head(&Key::from(format!("{key}.ltx"))).await.is_err()
        })
        .await;
        assert!(!ended_as(&store, &key, "done").await);
        assert_eq!(super::deletes::read(a.addr, "told").await, "3");
    }
    // One that is pending is carried out all the same.
    let key = actor_restore_submit(&store, "told", "4444444444444444", &stage).await;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(super::deletes::read(a.addr, "told").await, "2");
}

/// The key of the restore request `id` of actor `t/<name>`.
fn restore_request_key(name: &str, id: &str) -> String {
    let root = StateRoot::new("", "default", "default");
    wasmkeep_cluster::control::checked_restore_key(&root, "t", name, id).unwrap()
}

/// `a` refuses a restore, and loses the actor before the bucket takes the
/// refusal; `b` then carries the request out. The refusal must not land beside
/// what `b` did: the operator would read it of an actor that was restored.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_never_lands_once_another_node_has_the_actor() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let (idle, wall) = (Duration::from_secs(30), Duration::from_secs(30));
    // Only `a` refuses: too large for it.
    let small = |c: &mut ActorConfig| c.storage.max_db_bytes = 128 * 1024;
    let wasm = test_actor_wasm();
    let a = node_configured(
        "a",
        dirs[0].path(),
        &seen,
        idle,
        &["t"],
        wasm,
        wall,
        "",
        small,
    )
    .await;
    let soon = Duration::from_millis(300);
    let b = node_with("b", dirs[1].path(), &store, soon, "t", wasm).await;
    settle().await;
    // Large in an earlier life, whose state is what the restore brings back.
    let r = send(b.addr, "POST", "/actor/t/kept/big?kb=512&random", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "big"));
    super::deletes::write(b.addr, "kept", 2).await;
    let stage = actor_restore_stage(&store, "kept").await;
    let r = send(b.addr, "POST", "/actor/t/kept/delete-durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    eventually("b let it go", async || {
        matches!(owner_record(&store, "kept").await, Some((None, _)))
    })
    .await;
    super::deletes::write(a.addr, "kept", 3).await;
    let holder = owner_record(&store, "kept").await.unwrap().0;
    assert_eq!(holder.as_deref(), Some("a"));
    let id = "5555555555555555";
    let refused = format!("{}.state", restore_request_key("kept", id));
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_put_of.lock().unwrap() = Some(HeldRequest {
        key: refused.clone(),
        entered,
        release: released,
    });
    let key = actor_restore_submit(&store, "kept", id, &stage).await;
    let held = tokio::time::timeout(Duration::from_secs(20), held).await;
    held.expect("a never refused").unwrap();
    flaky.down.store(true, Ordering::SeqCst);
    super::removal::within("b restores it", Duration::from_secs(30), async || {
        ended_as(&store, &key, "done").await
    })
    .await;
    let _ = release.send(());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let done = ended_as(&store, &key, "done").await;
    assert!(done, "refused, of an actor that was restored");
    assert_eq!(super::deletes::read(b.addr, "kept").await, "2");
}

/// A request that lands after its command looked for it, found none and deleted
/// the staged database: refused at once, not tried until it expires.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_request_without_its_database_is_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let by_command: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "lost", 2).await;
    let stage = actor_restore_stage(&store, "lost").await;
    let id = "7777777777777777";
    let key = restore_request_key("lost", id);
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_put_of.lock().unwrap() = Some(HeldRequest {
        key: key.clone(),
        entered,
        release: released,
    });
    let filed = tokio::spawn(async move {
        actor_restore_submit(&by_command, "lost", id, &stage).await;
    });
    held.await.unwrap();
    // The command has no answer, and finds no request.
    assert!(store.head(&Key::from(key.clone())).await.is_err());
    store
        .delete(&Key::from(format!("{key}.ltx")))
        .await
        .unwrap();
    release.send(()).unwrap();
    filed.await.unwrap();
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("the staged database is missing"), "{why}");
    assert_eq!(super::deletes::read(a.addr, "lost").await, "2");
}

/// A restore asked for before the actor deleted itself never brings its data
/// back, whatever became of the objects that say when the delete came: a
/// collection's listing hangs, the actor deletes itself, and writes until its next
/// snapshot, so that the delete's erase and that snapshot's collection run as one.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_asked_for_before_a_delete_stays_superseded_after_a_merged_erase() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(60);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "merged", 3).await;
    let stage = actor_restore_stage(&store, "merged").await;
    // Pending until the gate goes.
    let gate = Key::from("apps/default/default/restoring");
    let busy = b"whole-app-restore".to_vec();
    store.put(&gate, busy.into()).await.unwrap();
    let key = actor_restore_submit(&store, "merged", "9999999999999999", &stage).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;

    let write = async |n: u32| {
        let started = std::time::Instant::now();
        for _ in 0..n {
            while send(a.addr, "POST", "/actor/t/merged/durable", "")
                .await
                .status
                != 200
            {
                assert!(started.elapsed() < Duration::from_secs(30), "no write");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    let history = "state/default/default/actors/t/merged";
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_list_of.lock().unwrap() = Some(HeldListing {
        prefix: history.into(),
        entered,
        release: released,
    });
    write(70).await;
    let held = tokio::time::timeout(Duration::from_secs(10), held).await;
    held.expect("no collection").unwrap();
    let r = send(a.addr, "POST", "/actor/t/merged/delete", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    write(70).await;
    release.send(()).unwrap();
    // The erase: nothing from before the delete is left.
    let left = async || super::history_of(&store, "merged").await;
    let label = actor_restore_meta(&store, "merged", "replaced")
        .await
        .unwrap();
    let reset: u64 = label.split(' ').nth(1).unwrap().parse().unwrap();
    eventually("the deleted data is erased", async || {
        let (snapshots, segments) = left().await;
        snapshots.iter().chain(&segments).all(|&txid| txid >= reset)
    })
    .await;
    let (_, segments) = left().await;
    store.delete(&gate).await.unwrap();
    super::removal::within("the request ends", Duration::from_secs(20), async || {
        store.head(&Key::from(key.clone())).await.is_err()
    })
    .await;
    let done = ended_as(&store, &key, "done").await;
    assert!(!done, "the deleted data is back");
    actor_restore_outcome(&store, &key, "superseded").await;
    assert_eq!(read(a.addr, "merged").await, "70");
    // The new life keeps its window of history too: nothing of it is an hour old.
    let kept = (reset..=*segments.iter().max().unwrap()).all(|txid| segments.contains(&txid));
    assert!(kept, "from {reset} on: {segments:?}");
}

/// Sockets that stay open end a restore as refused. If the bucket does not take
/// that word, the next round only writes it: it does not close the sockets that
/// clients have opened since.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_that_was_not_written_closes_no_socket_again() {
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(60);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "open", 2).await;
    let stage = actor_restore_stage(&store, "open").await;
    let r = send(a.addr, "POST", "/actor/t/open/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"));
    // One that does not end for as long as the job asks.
    let free = a.service.hold_socket_slot_for_tests("t", "open").unwrap();
    let id = "8888888888888888";
    let refused = format!("{}.state", restore_request_key("open", id));
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_put_of.lock().unwrap() = Some(HeldRequest {
        key: refused.clone(),
        entered,
        release: released,
    });
    *flaky.fail_puts_of.lock().unwrap() = Some(refused.clone());
    let key = actor_restore_submit(&store, "open", id, &stage).await;
    let held = tokio::time::timeout(Duration::from_secs(40), held).await;
    held.expect("never refused").unwrap();
    let _ = release.send(());
    // Not written, and tried again some seconds later: the client is back.
    free();
    let url = format!("ws://{}/actor/t/open", a.addr);
    let mut ws = loop {
        match tokio_tungstenite::connect_async(url.clone()).await {
            Ok((ws, _)) => break ws,
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };
    assert!(store.head(&Key::from(refused.clone())).await.is_err());
    *flaky.fail_puts_of.lock().unwrap() = None;
    // The next round, 3 s after the first.
    let closed = tokio::time::timeout(Duration::from_secs(6), ws.next()).await;
    assert!(closed.is_err(), "closed again: {closed:?}");
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert_eq!(why, "sockets did not close");
    ws.send(Message::Text("still here".into())).await.unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(5), ws.next()).await;
    let answer = answer.unwrap().unwrap().unwrap();
    assert!(matches!(answer, Message::Text(_)), "closed: {answer:?}");
    assert_eq!(super::deletes::read(a.addr, "open").await, "3");
}

/// The command takes its request back while the node reads the staged database,
/// and says that nothing was restored: so it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_request_taken_back_meanwhile_restores_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "back", 2).await;
    let stage = actor_restore_stage(&store, "back").await;
    let r = send(a.addr, "POST", "/actor/t/back/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"));
    let id = "6666666666666666";
    let staged = format!("{}.ltx", restore_request_key("back", id));
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_get_of.lock().unwrap() = Some(HeldRequest {
        key: staged.clone(),
        entered,
        release: released,
    });
    let key = actor_restore_submit(&store, "back", id, &stage).await;
    let held = tokio::time::timeout(Duration::from_secs(20), held).await;
    held.expect("a never read it").unwrap();
    store.delete(&Key::from(key.clone())).await.unwrap();
    release.send(()).unwrap();
    // The node drops what is left of the request once it has decided.
    super::removal::within(
        "the staged database goes",
        Duration::from_secs(20),
        async || store.head(&Key::from(staged.clone())).await.is_err(),
    )
    .await;
    assert!(!ended_as(&store, &key, "done").await);
    assert_eq!(super::deletes::read(a.addr, "back").await, "3");
}

/// The host value `key` of `class/name`'s database, as the bucket has it.
pub(crate) async fn actor_meta(
    store: &Arc<dyn ObjectStore>,
    class: &str,
    name: &str,
    key: &str,
) -> Option<String> {
    let tmp = tempfile::tempdir().unwrap();
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(tmp.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let path = storage.db_path(class, name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    wasmkeep_server::history::export_raw(
        store,
        &wasmkeep_cluster::state_root::StateRoot::new("", "default", "default"),
        &wasmkeep_runtime::ActorAddress::new("default", class, name).unwrap(),
        wasmkeep_server::history::Point::Head,
        &path,
        16 << 20,
    )
    .await
    .unwrap();
    storage.open(class, name).unwrap().meta(key).unwrap()
}

pub(super) async fn actor_restore_meta(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    key: &str,
) -> Option<String> {
    let (bytes, _) = actor_restore_stage(store, name).await;
    let tmp = tempfile::tempdir().unwrap();
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(tmp.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "default".into(),
        },
    );
    let path = storage.db_path("t", name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut replay = wasmkeep_storage::wal::Restorer::create(&path, 1 << 20).unwrap();
    replay.apply(&bytes).unwrap();
    replay.finish().unwrap();
    storage.open("t", name).unwrap().meta(key).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_marker_survives_every_delete_and_replay_does_not_resurrect() {
    for mode in ["delete", "delete-durable", "operator", "expiry"] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
        flaky.fail_request_deletes.store(true, Ordering::SeqCst);
        let seen: Arc<dyn ObjectStore> = flaky.clone();
        let dir = tempfile::tempdir().unwrap();
        let a = node_configured(
            "restore-delete",
            dir.path(),
            &seen,
            Duration::from_millis(200),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |c| {
                if mode == "expiry" {
                    c.expire_after_idle
                        .insert("t".into(), Duration::from_secs(2));
                    c.cluster.as_mut().unwrap().expiry_every = Duration::from_millis(100);
                }
            },
        )
        .await;
        super::deletes::write(a.addr, mode, 1).await;
        let stage = actor_restore_stage(&store, mode).await;
        let key = actor_restore_submit(&store, mode, "1111111111111111", &stage).await;
        actor_restore_outcome(&store, &key, "done").await;
        let marker = actor_restore_meta(&store, mode, "operator_restore")
            .await
            .unwrap();
        assert!(marker.ends_with("1111111111111111"));
        assert_eq!(read(a.addr, mode).await, "1");
        if mode == "operator" {
            request_delete_of(&store, "t", mode).await;
        } else if mode != "expiry" {
            assert_eq!(
                send(a.addr, "POST", &format!("/actor/t/{mode}/{mode}"), "")
                    .await
                    .status,
                200
            );
        }
        eventually("delete recorded", async || {
            actor_restore_meta(&store, mode, "replaced")
                .await
                .is_some_and(|m| m.starts_with("delete "))
        })
        .await;
        assert_eq!(
            actor_restore_meta(&store, mode, "operator_restore").await,
            Some(marker.clone()),
            "{mode} lost restore marker"
        );
        // Keep the original request and bucket timestamp, then restart the
        // owner so its in-memory ended-request suppression cannot hide replay.
        assert!(store.head(&Key::from(key.clone())).await.is_ok());
        store
            .delete(&Key::from(format!("{key}.state")))
            .await
            .unwrap();
        drop(a);
        flaky.fail_request_deletes.store(false, Ordering::SeqCst);
        let next_dir = tempfile::tempdir().unwrap();
        let b = node_with(
            "restore-next",
            next_dir.path(),
            &store,
            Duration::from_secs(30),
            "t",
            test_actor_wasm(),
        )
        .await;
        actor_restore_outcome(&store, &key, "done").await;
        assert_eq!(
            read(b.addr, mode).await,
            "0",
            "{mode}: leftover restore resurrected data"
        );
        // A newly requested undo is allowed, including after a delete.
        let new_key = actor_restore_submit(&store, mode, "2222222222222222", &stage).await;
        actor_restore_outcome(&store, &new_key, "done").await;
        assert_eq!(read(b.addr, mode).await, "1");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_closes_sockets_and_restores_alarm_with_fresh_index() {
    use futures_util::StreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-socket",
        dir.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "socket", 1).await;
    assert_eq!(
        send(a.addr, "POST", "/actor/t/socket/alarm?in=30000", "")
            .await
            .status,
        200
    );
    assert_eq!(
        send(a.addr, "POST", "/actor/t/socket/flush", "")
            .await
            .status,
        200
    );
    let stage = actor_restore_stage(&store, "socket").await;
    assert_eq!(
        send(a.addr, "POST", "/actor/t/socket/alarm?in=60000", "")
            .await
            .status,
        200
    );
    assert_eq!(
        send(a.addr, "POST", "/actor/t/socket/flush", "")
            .await
            .status,
        200
    );
    let old_entry = actor_restore_meta(&store, "socket", "alarm_indexed").await;
    assert!(old_entry.as_ref().is_some_and(|e| !e.is_empty()));
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/socket", a.addr))
        .await
        .unwrap();
    let key = actor_restore_submit(&store, "socket", "3333333333333333", &stage).await;
    *flaky.fail_done_of.lock().unwrap() = Some(key.clone());
    let close = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(Ok(tokio_tungstenite::tungstenite::Message::Close(frame))) = ws.next().await
            {
                break frame.unwrap();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(u16::from(close.code), 1012);
    let upgrade = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/socket", a.addr)).await;
    match upgrade {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status().as_u16(), 503);
            assert_eq!(response.headers()["retry-after"], "1");
        }
        other => panic!("upgrade admitted during restore: {other:?}"),
    }
    // Close acknowledgement permits the mailbox close callback to finish.
    let _ = ws.close(None).await;
    drop(ws); // Finish the transport so the server can retire its reservation.
    // Busy retries are five seconds apart. Include all three retries and
    // scheduling time when this test runs with the full cluster suite.
    tokio::time::timeout(Duration::from_secs(25), async {
        while actor_restore_meta(&store, "socket", "operator_restore")
            .await
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("restore reset never acknowledged despite failed outcome");
    assert!(!ended_as(&store, &key, "done").await);
    *flaky.fail_done_of.lock().unwrap() = None;
    actor_restore_outcome(&store, &key, "done").await;
    assert_ne!(
        actor_restore_meta(&store, "socket", "alarm_indexed").await,
        old_entry
    );
    assert_eq!(
        actor_restore_meta(&store, "socket", "alarm_failures")
            .await
            .as_deref(),
        Some("0")
    );
    assert_eq!(
        send(a.addr, "POST", "/actor/t/socket/ws-closed", "")
            .await
            .body
            .trim(),
        "0",
        "close callback ran on restored state"
    );
    assert_eq!(read(a.addr, "socket").await, "1");
    assert_eq!(
        index_entries_for(&store, "socket").await.len(),
        1,
        "stale alarm entry retained"
    );
    tokio::time::timeout(Duration::from_secs(35), async {
        loop {
            if send(a.addr, "GET", "/actor/t/socket/fired", "")
                .await
                .body
                .trim()
                == "1"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("restored alarm did not fire");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_restore_conflict_preserves_sockets_and_upgrade_admission() {
    use futures_util::StreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-conflict-socket",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "conflict", 1).await;
    let mut stage = actor_restore_stage(&store, "conflict").await;
    let url = format!("ws://{}/actor/t/conflict", a.addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    stage.1.if_head = Some(wasmkeep_cluster::replication::SegmentId {
        generation: 0,
        txid: 0,
    });
    let key = actor_restore_submit(&store, "conflict", "aaaaaaaaaaaaaaaa", &stage).await;
    tokio::select! {
        _ = actor_restore_outcome(&store, &key, "conflict") => {},
        message = ws.next() => panic!("refused restore disturbed the socket: {message:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), ws.next())
            .await
            .is_err(),
        "refused restore closed the existing socket"
    );
    let (second, response) = tokio::time::timeout(
        Duration::from_secs(1),
        tokio_tungstenite::connect_async(&url),
    )
    .await
    .expect("upgrade waited after refusal")
    .unwrap();
    assert_eq!(response.status().as_u16(), 101);
    let mut extra_sockets = Vec::new();
    for (i, kind) in ["size", "checksum", "page size", "corrupt"]
        .into_iter()
        .enumerate()
    {
        let mut invalid = stage.clone();
        invalid.1.if_head = None;
        match kind {
            "size" => invalid.1.size = u64::MAX,
            "checksum" => invalid.1.checksum ^= 1,
            "page size" => invalid.1.page_size = 512,
            "corrupt" => invalid.0[0] ^= 1,
            _ => unreachable!(),
        }
        let key = actor_restore_submit(&store, "conflict", &format!("{i:016x}"), &invalid).await;
        tokio::select! {
            _ = actor_restore_outcome(&store, &key, "refused") => {},
            message = ws.next() => panic!("{kind} refusal disturbed the socket: {message:?}"),
        }
        let (socket, response) = tokio::time::timeout(
            Duration::from_secs(1),
            tokio_tungstenite::connect_async(&url),
        )
        .await
        .expect("upgrade waited after refusal")
        .unwrap();
        assert_eq!(response.status().as_u16(), 101);
        extra_sockets.push(socket);
    }
    assert_eq!(read(a.addr, "conflict").await, "1", "refusal changed state");
    let objects =
        wasmkeep_server::history::list_objects(&store, "state/default/default/actors/t/conflict/")
            .await
            .unwrap();
    // Use the current bucket head, including both on-open callbacks.
    let listing =
        wasmkeep_cluster::replication::Listing::from_keys(objects.keys().map(String::as_str));
    stage.1.if_head = Some(
        wasmkeep_cluster::replication::plan_restore(&listing)
            .unwrap()
            .head(),
    );
    let key = actor_restore_submit(&store, "conflict", "bbbbbbbbbbbbbbbb", &stage).await;
    let close = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(Ok(tokio_tungstenite::tungstenite::Message::Close(frame))) = ws.next().await
            {
                break frame.unwrap();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(u16::from(close.code), 1012);
    assert_eq!(close.reason, "actor restored");
    drop(ws);
    drop(second);
    drop(extra_sockets);
    actor_restore_outcome(&store, &key, "conflict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_restore_if_head_conflicts_with_http_write_during_socket_drain() {
    restore_if_head_drain_write(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_restore_if_head_survives_retry_after_socket_drain() {
    restore_if_head_drain_write(true).await;
}

async fn restore_if_head_drain_write(retry: bool) {
    use futures_util::StreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-drain-cas",
        dir.path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "drain", 1).await;
    let mut stage = actor_restore_stage(&store, "drain").await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/drain", a.addr))
        .await
        .unwrap();
    let objects =
        wasmkeep_server::history::list_objects(&store, "state/default/default/actors/t/drain/")
            .await
            .unwrap();
    let listing =
        wasmkeep_cluster::replication::Listing::from_keys(objects.keys().map(String::as_str));
    stage.1.if_head = Some(
        wasmkeep_cluster::replication::plan_restore(&listing)
            .unwrap()
            .head(),
    );
    let key = actor_restore_submit(&store, "drain", "cccccccccccccccc", &stage).await;
    let close = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(close, tokio_tungstenite::tungstenite::Message::Close(Some(ref frame)) if u16::from(frame.code) == 1012)
    );
    if retry {
        // Fail the next pass's app/ownership preflight after 1012. A fresh
        // handshake reaching normal validation proves admission reopened.
        let fence = Key::from("apps/default/default/restoring");
        store.put(&fence, b"{}".to_vec().into()).await.unwrap();
        eventually("retry reopens admission", async || {
            send(a.addr, "GET", "/actor/t/drain", "Upgrade: websocket\r\n")
                .await
                .status
                == 400
        })
        .await;
        store.delete(&fence).await.unwrap();
    }
    // Seeing 1012 proves preflight accepted the head and entered its Busy sleep.
    let write = send(a.addr, "POST", "/actor/t/drain/durable", "").await;
    assert_eq!(write.status, 200);
    assert_eq!(write.body.trim(), "2");
    assert_eq!(read(a.addr, "drain").await, "2");
    let _ = ws.close(None).await;
    drop(ws);
    eventually("restore ended", async || {
        ended_as(&store, &key, "done").await || ended_as(&store, &key, "conflict").await
    })
    .await;
    assert_eq!(
        read(a.addr, "drain").await,
        "2",
        "acknowledged drain-window write was replaced"
    );
    actor_restore_outcome(&store, &key, "conflict").await;
    assert!(!ended_as(&store, &key, "done").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_predating_delete_is_superseded_after_app_gate_opens() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-gate",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "ordered", 1).await;
    let stage = actor_restore_stage(&store, "ordered").await;
    let gate = Key::from("apps/default/default/restoring");
    store
        .put(&gate, b"whole-app-restore".to_vec().into())
        .await
        .unwrap();
    let key = actor_restore_submit(&store, "ordered", "4444444444444444", &stage).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!ended_as(&store, &key, "done").await);
    request_delete_of(&store, "t", "ordered").await;
    eventually("delete before restore", async || {
        actor_restore_meta(&store, "ordered", "replaced")
            .await
            .is_some_and(|m| m.starts_with("delete "))
    })
    .await;
    store.delete(&gate).await.unwrap();
    actor_restore_outcome(&store, &key, "superseded").await;
    assert_eq!(read(a.addr, "ordered").await, "0");
    assert!(!ended_as(&store, &key, "ltx").await);
}

/// A restore of an actor of a map is of the deploy that held the map: not carried
/// out after another one, nor while that cannot be read; refused if no read will
/// ever tell.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_is_not_carried_out_after_another_deploy() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let lease = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, lease, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "held", 1).await;
    let mut stage = actor_restore_stage(&store, "held").await;
    let write = send(a.addr, "POST", "/actor/t/held/durable", "").await;
    assert_eq!(write.body.trim(), "2");
    let current = async |body: &'static str| {
        let key = Key::from("apps/default/default/current");
        store.put(&key, body.into()).await.unwrap();
    };
    stage.1.hold = Some(held_at(4));
    current("v1 5 3\n").await;
    let key = actor_restore_submit(&store, "held", "1111111111111111", &stage).await;
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("deployed since"), "{why}");
    assert_eq!(read(a.addr, "held").await, "2");
    // It is not one: no later pass will tell.
    current("not one at all, this").await;
    let key = actor_restore_submit(&store, "held", "2222222222222222", &stage).await;
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("`current` cannot be read"), "{why}");
    assert_eq!(read(a.addr, "held").await, "2");
    // The bucket does not answer: neither carried out nor given up.
    current("v1 4 3\n").await;
    let unread = Some("apps/default/default/current".to_owned());
    *flaky.fail_gets_of.lock().unwrap() = unread;
    let key = actor_restore_submit(&store, "held", "3333333333333333", &stage).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(store.head(&Key::from(key.clone())).await.is_ok());
    assert_eq!(read(a.addr, "held").await, "2");
    *flaky.fail_gets_of.lock().unwrap() = None;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(a.addr, "held").await, "1");
}

/// The deploy that lifts the hold can come after the first look: it is asked again
/// just before the replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_restore_finds_a_deploy_out_until_it_replaces() {
    use futures_util::StreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let lease = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, lease, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "lifted", 1).await;
    let mut stage = actor_restore_stage(&store, "lifted").await;
    let write = send(a.addr, "POST", "/actor/t/lifted/durable", "").await;
    assert_eq!(write.body.trim(), "2");
    let current = Key::from("apps/default/default/current");
    store.put(&current, "v1 4 3\n".into()).await.unwrap();
    stage.1.hold = Some(held_at(4));
    let url = format!("ws://{}/actor/t/lifted", a.addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let key = actor_restore_submit(&store, "lifted", "3333333333333333", &stage).await;
    // It closes the sockets once it has looked, and goes on 5 s later.
    let close = tokio::time::timeout(Duration::from_secs(10), ws.next()).await;
    let close = close.unwrap().unwrap().unwrap();
    assert!(close.is_close(), "{close:?}");
    store.put(&current, "v2 5 3\n".into()).await.unwrap();
    let _ = ws.close(None).await;
    drop(ws);
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("deployed since"), "{why}");
    assert_eq!(read(a.addr, "lifted").await, "2");
}

/// A restore is of the app that its actor was read of: not carried out in one
/// that was created again since, over an actor of the same name, nor while that
/// cannot be read. A request of a command that does not say is carried out.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_is_not_carried_out_in_an_app_created_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let recreated = "apps/default/default/recreated";
    let again = Key::from(recreated);
    store.put(&again, "again".into()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let lease = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, lease, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "born", 1).await;
    let mut stage = actor_restore_stage(&store, "born").await;
    let more = async || send(a.addr, "POST", "/actor/t/born/durable", "").await.body;
    assert_eq!(more().await.trim(), "2");
    // Of the app before.
    stage.1.app = Some(wasmkeep_server::blobs::epoch(None, None));
    let key = actor_restore_submit(&store, "born", "1111111111111111", &stage).await;
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("created again"), "{why}");
    assert_eq!(read(a.addr, "born").await, "2");
    // Of this one. The bucket does not answer: neither carried out nor given up.
    stage.1.app = Some(wasmkeep_server::blobs::epoch(Some(b"again"), None));
    *flaky.fail_gets_of.lock().unwrap() = Some(recreated.to_owned());
    let key = actor_restore_submit(&store, "born", "2222222222222222", &stage).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(store.head(&Key::from(key.clone())).await.is_ok());
    assert_eq!(read(a.addr, "born").await, "2");
    *flaky.fail_gets_of.lock().unwrap() = None;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(a.addr, "born").await, "1");
    assert_eq!(more().await.trim(), "2");
    // By a command before 0.26.1.
    stage.1.app = None;
    let key = actor_restore_submit(&store, "born", "3333333333333333", &stage).await;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(a.addr, "born").await, "1");
}

/// It is asked again just before the replacement, as the deploy is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_restore_finds_another_app_out_until_it_replaces() {
    use futures_util::StreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let lease = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, lease, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "over", 1).await;
    let mut stage = actor_restore_stage(&store, "over").await;
    let write = send(a.addr, "POST", "/actor/t/over/durable", "").await;
    assert_eq!(write.body.trim(), "2");
    stage.1.app = Some(wasmkeep_server::blobs::epoch(None, None));
    let url = format!("ws://{}/actor/t/over", a.addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let key = actor_restore_submit(&store, "over", "3333333333333333", &stage).await;
    // It closes the sockets once it has looked, and goes on 5 s later.
    let close = tokio::time::timeout(Duration::from_secs(10), ws.next()).await;
    let close = close.unwrap().unwrap().unwrap();
    assert!(close.is_close(), "{close:?}");
    let restored = Key::from("apps/default/default/restored");
    store.put(&restored, "0123".into()).await.unwrap();
    let _ = ws.close(None).await;
    drop(ws);
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("restored as a whole"), "{why}");
    assert_eq!(read(a.addr, "over").await, "2");
}

/// The node that carries a conditional restore out may first have to take the
/// actor over: nothing that a client wrote has moved the head then.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_if_head_holds_on_a_node_that_takes_the_actor_over() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let lease = Duration::from_secs(30);
    let a = node_with("a", dirs[0].path(), &store, lease, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "cold", 1).await;
    drop(a);
    let mut stage = actor_restore_stage(&store, "cold").await;
    let folder = "state/default/default/actors/t/cold/";
    let objects = wasmkeep_server::history::list_objects(&store, folder)
        .await
        .unwrap();
    let listing =
        wasmkeep_cluster::replication::Listing::from_keys(objects.keys().map(String::as_str));
    let plan = wasmkeep_cluster::replication::plan_restore(&listing).unwrap();
    stage.1.if_head = Some(plan.head());
    let key = actor_restore_submit(&store, "cold", "7777777777777777", &stage).await;
    let b = node_with("b", dirs[1].path(), &store, lease, "t", test_actor_wasm()).await;
    let ended = async |how: &str| ended_as(&store, &key, how).await;
    eventually("restore ended", async || {
        ended("done").await || ended("conflict").await
    })
    .await;
    assert!(ended("done").await, "a conflict, and nobody wrote");
    assert_eq!(read(b.addr, "cold").await, "1");
}

/// A write from before the moment asked for came to the bucket after the command had
/// looked, as one does that a witness had acknowledged: what was staged lacks it, so
/// nothing is replaced. One from after that moment is what the restore undoes.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_to_a_moment_misses_no_write_from_before_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "late", 1).await;
    let mut stage = actor_restore_stage(&store, "late").await;
    let last = head_of(&store, "late").await;
    let before = now_ms();
    tokio::time::sleep(Duration::from_millis(50)).await;
    for n in ["2", "3"] {
        let r = send(a.addr, "POST", "/actor/t/late/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n));
    }
    let mut at = |ms: u64| {
        let ms = i64::try_from(ms).unwrap();
        stage.1.moment = Some(wasmkeep_cluster::actor_restore::Moment { ms, last });
        stage.clone()
    };
    let (missed, whole) = (at(now_ms()), at(before));
    let key = actor_restore_submit(&store, "late", "00000000000000a1", &missed).await;
    let why = actor_restore_outcome(&store, &key, "refused").await;
    assert!(why.contains("ask for the restore again"), "{why}");
    assert_eq!(read(a.addr, "late").await, "3");
    let key = actor_restore_submit(&store, "late", "00000000000000a2", &whole).await;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(a.addr, "late").await, "1");
}

/// `a` sends its reset, which stalls, and is gone. The next node ends the request
/// without carrying it out, says so, and is gone too, with nothing written since. The
/// reset lands then: it must not become the actor's state, whatever the word was.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_was_said_not_to_happen_does_not_land_later() {
    for outcome in ["conflict", "refused"] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
        let seen: Arc<dyn ObjectStore> = flaky.clone();
        let dirs = [(); 4].map(|()| tempfile::tempdir().unwrap());
        let idle = Duration::from_secs(30);
        let node = async |id: &'static str, at: usize, store: &Arc<dyn ObjectStore>| {
            node_with(id, dirs[at].path(), store, idle, "t", test_actor_wasm()).await
        };
        let first = node("first", 0, &store).await;
        super::deletes::write(first.addr, "stalled", 1).await;
        let mut stage = actor_restore_stage(&store, "stalled").await;
        let r = send(first.addr, "POST", "/actor/t/stalled/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "2"));
        drop(first);
        let current = Key::from("apps/default/default/current");
        store.put(&current, "v1 4 3\n".into()).await.unwrap();
        if outcome == "conflict" {
            stage.1.if_head = Some(head_of(&store, "stalled").await);
        } else {
            stage.1.hold = Some(held_at(4));
        }
        // The first write of `a` is its fence.
        flaky.strand_wal_after.store(1, Ordering::SeqCst);
        flaky.strand_wal_puts.store(100, Ordering::SeqCst);
        let id = "00000000000000b1";
        let key = actor_restore_submit(&store, "stalled", id, &stage).await;
        let a = node("a", 1, &seen).await;
        eventually("the reset is sent", async || {
            flaky.strand_wal_puts.load(Ordering::SeqCst) < 100
        })
        .await;
        drop(a);
        if outcome == "refused" {
            store.put(&current, "v2 5 3\n".into()).await.unwrap();
        }
        let b = node("b", 2, &store).await;
        super::removal::within("the request ends", Duration::from_secs(30), async || {
            restore_ended(&store, &key).await.is_some()
        })
        .await;
        let (ended, said) = restore_ended(&store, &key).await.unwrap();
        assert_eq!(ended, outcome, "{said}");
        drop(b);
        flaky.land_stranded.send_replace(true);
        eventually("it lands, or is refused", async || {
            flaky.stranded_landed.load(Ordering::SeqCst) > 0
        })
        .await;
        let c = node("c", 3, &store).await;
        assert_eq!(read(c.addr, "stalled").await, "2", "{outcome}: restored");
        if outcome == "conflict" {
            // The head to ask again with.
            let head = head_of(&store, "stalled").await;
            assert_eq!(said, format!("{}:{}", head.generation, head.txid));
        }
    }
}

/// `a` refuses a restore; its word stalls, and `a` is gone. `b` carries the request
/// out, and the word lands while `b` cannot say so yet: nobody may read it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_that_lands_late_is_not_read_of_a_restore() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let of = || Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let (by_a, by_b) = (of(), of());
    let seen: [Arc<dyn ObjectStore>; 2] = [by_a.clone(), by_b.clone()];
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let idle = Duration::from_secs(30);
    let a = node_with("a", dirs[0].path(), &seen[0], idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "word", 1).await;
    let mut stage = actor_restore_stage(&store, "word").await;
    let r = send(a.addr, "POST", "/actor/t/word/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    // Something that only `a` refuses for: here the deploy, as `a` reads it.
    let current = Key::from("apps/default/default/current");
    store.put(&current, "v2 5 3\n".into()).await.unwrap();
    stage.1.hold = Some(held_at(4));
    let key = restore_request_key("word", "00000000000000b2");
    *by_a.strand_put_of.lock().unwrap() = Some(format!("{key}.{REFUSED_AT}"));
    *by_b.fail_done_of.lock().unwrap() = Some(key.clone());
    actor_restore_submit(&store, "word", "00000000000000b2", &stage).await;
    eventually("a refuses", async || {
        by_a.strand_put_of.lock().unwrap().is_none()
    })
    .await;
    drop(a);
    store.put(&current, "v1 4 3\n".into()).await.unwrap();
    let b = node_with("b", dirs[1].path(), &seen[1], idle, "t", test_actor_wasm()).await;
    eventually("b carries it out", async || {
        actor_restore_meta(&store, "word", "operator_restore")
            .await
            .is_some_and(|mark| mark.ends_with(" 00000000000000b2"))
    })
    .await;
    by_a.land_stranded.send_replace(true);
    eventually("the refusal lands, or not", async || {
        by_a.stranded_landed.load(Ordering::SeqCst) == 1
    })
    .await;
    let read_now = restore_ended(&store, &key).await;
    assert_eq!(read_now, None, "read of an actor that was restored");
    *by_b.fail_done_of.lock().unwrap() = None;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(b.addr, "word").await, "1");
}
/// Where a node writes that a request was refused.
const REFUSED_AT: &str = "state";

/// A node stalls while it reads the staged database, until the request is older than
/// one may live: what became of it may be swept by then. Nothing is replaced.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_request_older_than_it_may_live_restores_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "aged", 1).await;
    let stage = actor_restore_stage(&store, "aged").await;
    let r = send(a.addr, "POST", "/actor/t/aged/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    let id = "00000000000000c1";
    let key = restore_request_key("aged", id);
    let ttl = Duration::from_millis(wasmkeep_cluster::control::RESTORE_TTL_MS);
    let left = Duration::from_secs(5);
    *flaky.listed_aged.lock().unwrap() = Some((key.clone(), ttl - left));
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_get_of.lock().unwrap() = Some(HeldRequest {
        key: format!("{key}.ltx"),
        entered,
        release: released,
    });
    actor_restore_submit(&store, "aged", id, &stage).await;
    let held = tokio::time::timeout(left, held).await;
    held.expect("a never read it").unwrap();
    tokio::time::sleep(left + Duration::from_secs(1)).await;
    release.send(()).unwrap();
    let why = actor_restore_outcome_as(&store, &key, "refused").await;
    assert!(why.contains("older than it may live"), "{why}");
    assert_eq!(read(a.addr, "aged").await, "2", "restored");
}

/// The last look for the request goes past the time that it may live, and finds it: the
/// time is asked after the look too.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_request_that_grows_old_in_the_last_look_restores_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "looked", 1).await;
    let stage = actor_restore_stage(&store, "looked").await;
    let r = send(a.addr, "POST", "/actor/t/looked/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    let id = "00000000000000c2";
    let key = restore_request_key("looked", id);
    let ttl = Duration::from_millis(wasmkeep_cluster::control::RESTORE_TTL_MS);
    let left = Duration::from_secs(5);
    *flaky.listed_aged.lock().unwrap() = Some((key.clone(), ttl - left));
    // Between the first look and the last one the staged database is read.
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *flaky.hold_next_get_of.lock().unwrap() = Some(HeldRequest {
        key: format!("{key}.ltx"),
        entered,
        release: released,
    });
    actor_restore_submit(&store, "looked", id, &stage).await;
    let held = tokio::time::timeout(left, held).await;
    held.expect("a never read it").unwrap();
    let read_at = tokio::time::Instant::now();
    let (entered, held) = oneshot::channel();
    let (let_go, released) = oneshot::channel();
    *flaky.hold_next_list_of.lock().unwrap() = Some(super::HeldListing {
        prefix: key.rsplit_once('/').unwrap().0.to_owned(),
        entered,
        release: released,
    });
    tokio::time::sleep(left - Duration::from_millis(400)).await;
    release.send(()).unwrap();
    let held = tokio::time::timeout(Duration::from_secs(1), held).await;
    held.expect("no last look").unwrap();
    tokio::time::sleep_until(read_at + left + Duration::from_millis(100)).await;
    let_go.send(()).expect("it was not waited for");
    let why = actor_restore_outcome_as(&store, &key, "refused").await;
    assert!(why.contains("older than it may live"), "{why}");
    assert_eq!(read(a.addr, "looked").await, "2", "restored");
}

/// `a`'s replacement stalls, and `a` is gone. The request is removed while `b` is
/// about to look: `b` finds nothing to carry out, and is gone. The replacement lands then, and must not become the state.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_whose_request_was_taken_back_does_not_land_later() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let of = || Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let (by_a, by_b) = (of(), of());
    let seen: [Arc<dyn ObjectStore>; 2] = [by_a.clone(), by_b.clone()];
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let idle = Duration::from_secs(30);
    let node = async |id: &'static str, at: usize, store: &Arc<dyn ObjectStore>| {
        node_with(id, dirs[at].path(), store, idle, "t", test_actor_wasm()).await
    };
    let a = node("a", 0, &seen[0]).await;
    super::deletes::write(a.addr, "back", 1).await;
    let stage = actor_restore_stage(&store, "back").await;
    let r = send(a.addr, "POST", "/actor/t/back/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    let head = head_of(&store, "back").await;
    by_a.strand_wal_puts.store(100, Ordering::SeqCst);
    let key = actor_restore_submit(&store, "back", "00000000000000d2", &stage).await;
    let sent = async || by_a.strand_wal_puts.load(Ordering::SeqCst) < 100;
    super::removal::within("the reset is sent", Duration::from_secs(30), sent).await;
    drop(a);
    // `b` has listed the request, and stalls right before it looks at it.
    let (entered, held) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *by_b.hold_next_list_of.lock().unwrap() = Some(super::HeldListing {
        prefix: key.rsplit_once('/').unwrap().0.to_owned(),
        entered,
        release: released,
    });
    let b = node("b", 1, &seen[1]).await;
    let held = tokio::time::timeout(Duration::from_secs(30), held).await;
    held.expect("b never looked").unwrap();
    store.delete(&Key::from(key.clone())).await.unwrap();
    store
        .delete(&Key::from(format!("{key}.ltx")))
        .await
        .unwrap();
    release.send(()).unwrap();
    let moved = async || head_of(&store, "back").await != head;
    super::removal::within("b's fence", Duration::from_secs(10), moved).await;
    let why = actor_restore_outcome_as(&store, &key, "refused").await;
    assert!(why.contains("was removed"), "{why}");
    drop(b);
    by_a.land_stranded.send_replace(true);
    eventually("it lands", async || {
        by_a.stranded_landed.load(Ordering::SeqCst) > 0
    })
    .await;
    let c = node("c", 2, &store).await;
    assert_eq!(read(c.addr, "back").await, "2", "taken back, and restored");
}

/// A restore is done, and its node cannot say so. The next one replaces the only
/// marker that tells of it: the first is said to be done before that.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_was_done_is_not_said_to_be_replaced() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "both", 1).await;
    let mut stage = actor_restore_stage(&store, "both").await;
    let again = stage.clone();
    let r = send(a.addr, "POST", "/actor/t/both/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    stage.1.if_head = Some(head_of(&store, "both").await);
    let first = "00000000000000e1";
    let key = restore_request_key("both", first);
    *flaky.fail_done_of.lock().unwrap() = Some(key.clone());
    actor_restore_submit(&store, "both", first, &stage).await;
    let marked = async |id: &str| {
        let mark = actor_restore_meta(&store, "both", "operator_restore").await;
        mark.is_some_and(|mark| mark.ends_with(id))
    };
    eventually("carried out", async || marked(first).await).await;
    // Filed a second later, as the bucket's clock tells them apart.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let second = actor_restore_submit(&store, "both", "00000000000000e2", &again).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(restore_ended(&store, &key).await, None);
    *flaky.fail_done_of.lock().unwrap() = None;
    for key in [&key, &second] {
        let ended = async || restore_ended(&store, key).await.is_some();
        super::removal::within("it ends", Duration::from_secs(40), ended).await;
        let (outcome, why) = restore_ended(&store, key).await.unwrap();
        assert_eq!(outcome, "done", "{why}");
    }
}

/// The command stalled in the middle of its write, for longer than a request may live:
/// it was filed before, and how that ended is gone. It is as old as its id says.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_filed_long_after_it_was_made_restores_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "slept", 1).await;
    let stage = actor_restore_stage(&store, "slept").await;
    let r = send(a.addr, "POST", "/actor/t/slept/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    let made = now_ms() - wasmkeep_cluster::control::RESTORE_TTL_MS - 1_000;
    let key = actor_restore_submit(&store, "slept", &format!("{made:011x}abcde"), &stage).await;
    let why = actor_restore_outcome_as(&store, &key, "refused").await;
    assert!(why.contains("older than it may live"), "{why}");
    assert_eq!(read(a.addr, "slept").await, "2");
}

/// A restore to a moment that the clocks have not reached waits for a socket to close,
/// and the actor writes meanwhile: that is of before the moment, and is not replaced.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_to_a_moment_looks_again_once_the_sockets_are_closed() {
    use futures_util::StreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &store, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "closing", 1).await;
    let mut stage = actor_restore_stage(&store, "closing").await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/closing", a.addr))
        .await
        .unwrap();
    // Opening one is a write.
    let last = head_of(&store, "closing").await;
    let ms = i64::try_from(now_ms()).unwrap() + 60_000;
    stage.1.moment = Some(wasmkeep_cluster::actor_restore::Moment { ms, last });
    let key = actor_restore_submit(&store, "closing", "00000000000000a3", &stage).await;
    let close = tokio::time::timeout(Duration::from_secs(10), ws.next()).await;
    let close = close.unwrap().unwrap().unwrap();
    assert!(close.is_close(), "{close:?}");
    let r = send(a.addr, "POST", "/actor/t/closing/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));
    let _ = ws.close(None).await;
    drop(ws);
    let ended = async || restore_ended(&store, &key).await.is_some();
    super::removal::within("it ends", Duration::from_secs(30), ended).await;
    let (outcome, why) = restore_ended(&store, &key).await.unwrap();
    assert_eq!(outcome, "refused", "{why}");
    assert_eq!(read(a.addr, "closing").await, "2");
}

/// A request is carried out, and nobody can say so; the client that filed it had no
/// answer and writes it again, which gives it a later time. It is the same request:
/// what the actor wrote since stays.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_whose_request_is_written_again_is_carried_out_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let a = node_with("a", dir.path(), &seen, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "once", 1).await;
    let stage = actor_restore_stage(&store, "once").await;
    let write = async |n: &str| {
        let r = send(a.addr, "POST", "/actor/t/once/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n));
    };
    write("2").await;
    write("3").await;
    let id = "00000000000000f1";
    let key = format!("state/default/default/restores/t/6f6e6365/{id}");
    *flaky.fail_done_of.lock().unwrap() = Some(key.clone());
    assert_eq!(actor_restore_submit(&store, "once", id, &stage).await, key);
    eventually("carried out", async || read(a.addr, "once").await == "1").await;
    write("2").await;
    actor_restore_submit(&store, "once", id, &stage).await;
    *flaky.fail_done_of.lock().unwrap() = None;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(a.addr, "once").await, "2", "carried out again");
}

/// The head of an actor of `t`, by its history.
async fn head_of(
    store: &Arc<dyn ObjectStore>,
    name: &str,
) -> wasmkeep_cluster::replication::SegmentId {
    let folder = format!("state/default/default/actors/t/{name}/");
    let objects = wasmkeep_server::history::list_objects(store, &folder)
        .await
        .unwrap();
    let listing =
        wasmkeep_cluster::replication::Listing::from_keys(objects.keys().map(String::as_str));
    wasmkeep_cluster::replication::plan_restore(&listing)
        .unwrap()
        .head()
}

/// A pass writes its fence, cannot build the replacement, and the actor falls asleep
/// before the next one: the same node takes it again, under another hold with another
/// fence. Nobody has written.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_if_head_holds_when_the_node_takes_the_actor_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_millis(200);
    let a = node_with("a", dir.path(), &store, idle, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "again", 1).await;
    let mut stage = actor_restore_stage(&store, "again").await;
    let write = send(a.addr, "POST", "/actor/t/again/durable", "").await;
    assert_eq!(write.body.trim(), "2");
    let head = head_of(&store, "again").await;
    stage.1.if_head = Some(head);
    tokio::time::sleep(idle * 5).await;
    wasmkeep_storage::faults::fail_next("set_meta:operator_restore");
    let key = actor_restore_submit(&store, "again", "8888888888888888", &stage).await;
    let ended = async |how: &str| ended_as(&store, &key, how).await;
    eventually("restore ended", async || {
        ended("done").await || ended("conflict").await
    })
    .await;
    assert!(ended("done").await, "a conflict, and nobody wrote");
    // One hold for each pass.
    let now = head_of(&store, "again").await;
    assert!(now.generation >= head.generation + 2, "{now:?}");
    assert_eq!(read(a.addr, "again").await, "1");
}

/// A conditional request that is refused for what it stages has moved nothing: the
/// next one with the same head is carried out.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_that_is_refused_leaves_the_head() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let lease = Duration::from_secs(30);
    let a = node_with("a", dirs[0].path(), &store, lease, "t", test_actor_wasm()).await;
    super::deletes::write(a.addr, "left", 1).await;
    drop(a);
    let mut stage = actor_restore_stage(&store, "left").await;
    let head = head_of(&store, "left").await;
    stage.1.if_head = Some(head);
    let mut bad = stage.clone();
    bad.1.checksum ^= 1;
    let key = actor_restore_submit(&store, "left", "9999999999999999", &bad).await;
    let b = node_with("b", dirs[1].path(), &store, lease, "t", test_actor_wasm()).await;
    actor_restore_outcome(&store, &key, "refused").await;
    assert_eq!(head_of(&store, "left").await, head);
    let key = actor_restore_submit(&store, "left", "aaaaaaaaaaaaaaaa", &stage).await;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(b.addr, "left").await, "1");
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_retries_on_a_new_owner_after_upload_failure_and_moves() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    let a = node_with(
        "a",
        dirs[0].path(),
        &seen,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "retry", 1).await;
    let stage = actor_restore_stage(&store, "retry").await;
    assert_eq!(
        send(a.addr, "POST", "/actor/t/retry/durable", "")
            .await
            .body
            .trim(),
        "2"
    );
    flaky.fail_wal.store(100, Ordering::SeqCst);
    let key = actor_restore_submit(&store, "retry", "5555555555555555", &stage).await;
    eventually("restore upload attempted", async || {
        flaky.fail_wal.load(Ordering::SeqCst) < 100
    })
    .await;
    assert!(!ended_as(&store, &key, "done").await);
    drop(a);
    let b = node_with(
        "b",
        dirs[1].path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(read(b.addr, "retry").await, "1");
    let c = node_with(
        "c",
        dirs[2].path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    let moved = request_move(&store, "retry", "c").await;
    let next = actor_restore_submit(&store, "retry", "6666666666666666", &stage).await;
    actor_restore_outcome(&store, &next, "done").await;
    eventually("move completed", async || store.head(&moved).await.is_err()).await;
    assert_eq!(read(c.addr, "retry").await, "1");
    assert_eq!(
        send(c.addr, "POST", "/actor/t/retry/durable", "")
            .await
            .body
            .trim(),
        "2"
    );
    assert_eq!(read(b.addr, "retry").await, "2");
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_unexecutable_request_does_not_block_websocket() {
    leases_run_out();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-gate",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "gate", 1).await;
    let stage = actor_restore_stage(&store, "gate").await;
    let fence = Key::from("apps/default/default/restoring");
    store.put(&fence, b"{}".to_vec().into()).await.unwrap();
    let key = actor_restore_submit(&store, "gate", "7777777777777777", &stage).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!ended_as(&store, &key, "done").await);
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/gate", a.addr))
        .await
        .expect("an unexecutable request must not gate sockets");
    let _ = ws.close(None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_build_failure_cleans_fresh_alarm_entries() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "restore-cleanup",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    super::deletes::write(a.addr, "cleanup", 1).await;
    assert_eq!(
        send(a.addr, "POST", "/actor/t/cleanup/alarm?in=120000", "")
            .await
            .status,
        200
    );
    assert_eq!(
        send(a.addr, "POST", "/actor/t/cleanup/flush", "")
            .await
            .status,
        200
    );
    let stage = actor_restore_stage(&store, "cleanup").await;
    for _ in 0..100 {
        wasmkeep_storage::faults::fail_next("set_meta:operator_restore");
    }
    actor_restore_submit(&store, "cleanup", "8888888888888888", &stage).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        index_entries_for(&store, "cleanup").await.len(),
        1,
        "failed builds leaked fresh entries"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_marker_read_error_does_not_break_strict_durable_delete() {
    for mode in ["delete", "delete-durable"] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = tempfile::tempdir().unwrap();
        let a = node_with(
            "delete-meta-error",
            dir.path(),
            &store,
            Duration::from_secs(30),
            "t",
            test_actor_wasm(),
        )
        .await;
        super::deletes::write(a.addr, "meta-error", 1).await;
        let stage = actor_restore_stage(&store, "meta-error").await;
        let gate = Key::from("apps/default/default/restoring");
        store.put(&gate, vec![1].into()).await.unwrap();
        let key = actor_restore_submit(&store, "meta-error", "9999999999999999", &stage).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        wasmkeep_storage::faults::fail_next("meta:operator_restore");
        let reply = send(a.addr, "POST", &format!("/actor/t/meta-error/{mode}"), "").await;
        assert_eq!(reply.status, 200, "{}", reply.body);
        assert_eq!(read(a.addr, "meta-error").await, "0");
        store.delete(&gate).await.unwrap();
        actor_restore_outcome(&store, &key, "superseded").await;
        assert_eq!(
            read(a.addr, "meta-error").await,
            "0",
            "unreadable marker allowed replay"
        );
    }
}

// Age only the old history's bucket timestamps: no hour-long wall-clock wait,
// and collection itself must remove the reset and after-delete snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_after_delete_reset_collected() {
    for retention_secs in [3600, 3002] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
        let seen: Arc<dyn ObjectStore> = flaky.clone();
        let dir = tempfile::tempdir().unwrap();
        let a = node_configured(
            "collected",
            dir.path(),
            &seen,
            Duration::from_millis(200),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |c| {
                let cluster = c.cluster.as_mut().unwrap();
                cluster.history_retention = Duration::from_secs(retention_secs);
                // Default skew: bound = 3000 s + 2 * 1 s + 1 s = 3003 s.
                cluster.lease = LeaseConfig::default_safe();
            },
        )
        .await;
        super::deletes::write(a.addr, "aged", 1).await;
        let stage = actor_restore_stage(&store, "aged").await;
        assert_eq!(
            send(a.addr, "POST", "/actor/t/aged/delete-durable", "")
                .await
                .status,
            200
        );
        eventually("delete snapshot", async || {
            let (snapshots, segments) = history_of(&store, "aged").await;
            snapshots.len() == 1 && segments.len() == 1 && snapshots == segments
        })
        .await;
        let old = actor_keys(&store, "aged").await;
        flaky
            .aged_history
            .lock()
            .unwrap()
            .extend(old.iter().cloned());
        super::deletes::write(a.addr, "aged", 64).await;
        eventually("ordinary collection removed delete evidence", async || {
            let keys = actor_keys(&store, "aged").await;
            old.iter().all(|key| !keys.contains(key))
        })
        .await;
        assert!(
            actor_restore_meta(&store, "aged", "replaced")
                .await
                .unwrap()
                .starts_with("delete ")
        );
        let key = actor_restore_submit(&store, "aged", "7777777777777777", &stage).await;
        if retention_secs == 3600 {
            actor_restore_outcome(&store, &key, "done").await;
            assert_eq!(read(a.addr, "aged").await, "1");
        } else {
            let error = actor_restore_outcome(&store, &key, "refused").await;
            assert!(error.contains("history retention"), "{error}");
            assert!(error.contains("3003000"), "{error}");
        }
    }
}

/// `actor restore` rewinds rows, never the blob incarnation (ADR 0030,
/// section 5): a restore to a point before a delete keeps the incarnation
/// the delete drew (none of the old files comes back), and a restore
/// within one incarnation keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_keeps_the_current_blob_incarnation() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_configured(
        "restore-incarnation",
        dir.path(),
        &store,
        Duration::from_millis(200),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |_| {},
    )
    .await;
    super::deletes::write(a.addr, "inc", 2).await;
    // Staged before the delete: the incarnation of its creation.
    let before = actor_restore_stage(&store, "inc").await;
    let first = actor_restore_meta(&store, "inc", "blob_incarnation")
        .await
        .expect("drawn at its creation");
    let r = send_runnable(a.addr, "POST", "/actor/t/inc/delete-durable", "").await;
    assert_eq!(r.body.trim(), "deleted", "{}", r.body);
    let drawn = actor_restore_meta(&store, "inc", "blob_incarnation")
        .await
        .expect("the delete drew an incarnation");
    assert!(wasmkeep_cluster::blob_sweep::is_incarnation(&drawn) && drawn != "0");
    assert_ne!(drawn, first);
    super::deletes::write(a.addr, "inc", 1).await;
    let key = actor_restore_submit(&store, "inc", "4444444444444444", &before).await;
    actor_restore_outcome(&store, &key, "done").await;
    // The rows of before the delete, in the incarnation the delete drew.
    assert_eq!(super::deletes::read(a.addr, "inc").await, "2");
    assert_eq!(
        actor_restore_meta(&store, "inc", "blob_incarnation").await,
        Some(drawn.clone())
    );
    // Within one incarnation: staged now, restored, the same.
    let now = actor_restore_stage(&store, "inc").await;
    let key = actor_restore_submit(&store, "inc", "5555555555555555", &now).await;
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(
        actor_restore_meta(&store, "inc", "blob_incarnation").await,
        Some(drawn)
    );
}

/// The backup-restore drill's files sequence: written, staged (the
/// backup), written again, restored, deleted durably, recreated and
/// restored again from the same stage. Each restore ends `done`, and no
/// request is deleted before its outcome exists: the command waiting on
/// it reads a request gone with no outcome as dropped.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_twice_around_a_durable_delete_always_publishes_before_ending() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let a = node_configured(
        "restore-twice",
        dir.path(),
        &seen,
        Duration::from_millis(200),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |_| {},
    )
    .await;
    super::deletes::write(a.addr, "drill", 2).await;
    let backup = actor_restore_stage(&store, "drill").await;
    let r = send_runnable(a.addr, "POST", "/actor/t/drill/durable", "").await;
    assert_eq!(r.body.trim(), "3", "{}", r.body);
    let first = actor_restore_submit(&store, "drill", "6666666666666666", &backup).await;
    actor_restore_outcome(&store, &first, "done").await;
    assert_eq!(super::deletes::read(a.addr, "drill").await, "2");
    let r = send_runnable(a.addr, "POST", "/actor/t/drill/delete-durable", "").await;
    assert_eq!(r.body.trim(), "deleted", "{}", r.body);
    // A whole second later, as the drill waits for Last-Modified.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let r = send_runnable(a.addr, "POST", "/actor/t/drill/durable", "").await;
    assert_eq!(r.body.trim(), "1", "{}", r.body);
    let second = actor_restore_submit(&store, "drill", "7777777777777777", &backup).await;
    actor_restore_outcome(&store, &second, "done").await;
    assert_eq!(super::deletes::read(a.addr, "drill").await, "2");
    eventually("both requests ended", async || {
        store.head(&Key::from(first.clone())).await.is_err()
            && store.head(&Key::from(second.clone())).await.is_err()
    })
    .await;
    assert_eq!(
        flaky
            .restore_requests_ended_without_outcome
            .load(Ordering::SeqCst),
        0
    );
}

/// The quiet wait of a whole-app restore counts from the last write of the
/// app's stopped node (its node lease), not from the restore fence: a restore
/// right after the node stopped waits until that write plus the late bound,
/// and one after the bound passed does not wait.
#[tokio::test(flavor = "multi_thread")]
async fn restore_quiet_wait_counts_from_a_stopped_nodes_last_write() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let (node, follow) = app_node_following("stopped", dir.path(), &store)
        .await
        .unwrap();
    assert_eq!(read(node.addr, "kept").await, "0");
    assert_eq!(
        send(node.addr, "POST", "/actor/t/kept/durable", "")
            .await
            .body
            .trim(),
        "1"
    );
    let run = archive_command(
        &[
            "create",
            "--bucket",
            "s3://live",
            "--to",
            "s3://archive",
            "--app",
            "default/shop",
        ],
        &store,
        &archive,
    )
    .await
    .unwrap();
    follow.abort();
    drop(node);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !wasmkeep_server::apps::live_nodes(
            store.clone(),
            "",
            "default",
            "shop",
            super::now_ms(),
        )
        .await
        .unwrap()
        .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let bucket =
        wasmkeep_cluster::object_store::ObjectStoreBucket::new(store.clone(), String::new());
    let written = wasmkeep_cluster::membership::all_heartbeats(&bucket)
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.app == "default/shop")
        .map(|n| n.written_at_ms)
        .max()
        .expect("the stopped node's lease");
    let restore = [
        "restore",
        "--from",
        "s3://archive",
        "--bucket",
        "s3://live",
        "--app",
        "default/shop",
        "--in-place",
        "--run",
        run.as_str(),
    ];
    let late = Duration::from_secs(3);
    archive_command_late(&restore, &archive, &store, late).await;
    let now = || {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    assert!(
        now() >= written + 3_000,
        "restored {} ms after the node's last write",
        now() - written
    );
    // Once the bound has passed, a restore has nothing to wait for.
    let start = std::time::Instant::now();
    archive_command_late(&restore, &archive, &store, late).await;
    assert!(start.elapsed() < late, "{:?}", start.elapsed());
    let (restarted, follow) = app_node_following("stopped", dir.path(), &store)
        .await
        .unwrap();
    assert_eq!(
        read(restarted.addr, "kept").await,
        "1",
        "archived actor lost"
    );
    follow.abort();
}

async fn archive_command_late(
    args: &[&str],
    source: &Arc<dyn ObjectStore>,
    target: &Arc<dyn ObjectStore>,
    late: Duration,
) {
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let cli = Cli::parse_from(std::iter::once("backup").chain(args.iter().copied()));
    wasmkeep_cli::backup::execute_with_stores(&cli.command, source, "", target, "", late)
        .await
        .unwrap();
}

/// ADR 0043, section 3, "A restore": an app on manifest format 8 (a
/// per-class `spread`), finalized at 0.19, restored into another bucket. The
/// restore creates the app's upgrade floor before its state and deploy, beside
/// a live node of 0.18 that serves another app there (the floor is the app's
/// own), so a node of 0.18 started on the restored app stops at the floor,
/// with no lease, and a node of 0.20 serves the state, whatever this build's
/// version.
#[tokio::test(flavor = "multi_thread")]
async fn restore_of_a_gated_deploy_goes_through_the_gate_and_carries_the_floor() {
    use super::app_delete::app_node_following_as;
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    use wasmkeep_server::apps::Changes;
    const NINETEEN: Minor = floor::OLDEST;
    const FLOOR: &str = "formats/default/shop/floor";
    let keys_of = async |store: &Arc<dyn ObjectStore>| -> Vec<String> {
        use futures_util::TryStreamExt as _;
        let mut keys: Vec<String> = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    };
    let floor_of = async |store: &Arc<dyn ObjectStore>| match store.get(&Key::from(FLOOR)).await {
        Ok(got) => Some(got.bytes().await.unwrap().to_vec()),
        Err(_) => None,
    };

    // The source: a new app, born finalized at 0.19 by its first deploy,
    // which carries `spread`.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop").as_version(NINETEEN);
    let done = app
        .deploy_changes(
            &deploy_runtime(),
            Changes {
                classes: Some(vec![("t".to_owned(), test_actor_wasm().to_vec())]),
                spread: vec![("t".to_owned(), Some(true))],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        app.manifest(&done.current.version)
            .await
            .unwrap()
            .format_number(),
        8
    );
    assert_eq!(floor_of(&store).await, Some(floor::encode(NINETEEN)));
    let source_dir = tempfile::tempdir().unwrap();
    let (node, follow) = app_node_following_as("source", source_dir.path(), &store, Some("0.19.0"))
        .await
        .unwrap();
    node.service.node_id_checked().await.unwrap();
    assert_eq!(
        send_runnable(node.addr, "POST", "/actor/t/saved/durable", "")
            .await
            .body
            .trim(),
        "1"
    );
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let run = archive_command(
        &[
            "create",
            "--bucket",
            "s3://live",
            "--to",
            "s3://archive",
            "--app",
            "default/shop",
        ],
        &store,
        &archive,
    )
    .await
    .unwrap();
    follow.abort();
    drop(node);

    let restore = async |target: &Arc<dyn ObjectStore>, version: Option<Minor>| {
        use clap::Parser;
        #[derive(Parser)]
        struct Cli {
            #[command(subcommand)]
            command: wasmkeep_cli::backup::Command,
        }
        let cli = Cli::parse_from([
            "backup",
            "restore",
            "--from",
            "s3://archive",
            "--run",
            &run,
            "--app",
            "default/shop",
            "--bucket",
            "s3://other",
        ]);
        let command = match version {
            Some(minor) => cli.command.as_version(minor),
            None => cli.command,
        };
        wasmkeep_cli::backup::execute_with_stores(
            &command,
            &archive,
            "",
            target,
            "",
            Duration::from_millis(10),
        )
        .await
        .map(drop)
    };

    // A live node of 0.18 under the target prefix, serving another app.
    let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    super::upgrade::lease_of(&target, "old", "0.18.6", "live", "take front restore").await;
    // The floor is the app's own: the restore creates it beside that
    // node, which it names as one that cannot serve the app, then the app.
    let check = AppRef::new(Arc::clone(&target), "", "default", "shop")
        .as_version(NINETEEN)
        .check_restore(Some(NINETEEN), &[], false, super::now_ms())
        .await
        .unwrap();
    assert_eq!(check.shut_out, ["old (default/default, 0.18.6)"]);
    restore(&target, Some(NINETEEN)).await.unwrap();
    assert_eq!(floor_of(&target).await, Some(floor::encode(NINETEEN)));
    let restored = AppRef::new(Arc::clone(&target), "", "default", "shop");
    assert_eq!(
        restored.current().await.unwrap().unwrap().version,
        done.current.version
    );

    // A node of 0.18 started on the restored app stops at the floor,
    // before any lease write: it never reads the manifest it could not.
    let old_dir = tempfile::tempdir().unwrap();
    let (old, old_follow) = app_node_following_as("back", old_dir.path(), &target, Some("0.18.6"))
        .await
        .unwrap();
    let why = old.service.node_id_checked().await.unwrap_err();
    assert!(
        why.contains("finalized at 0.19") && why.contains("older than the floor"),
        "{why}"
    );
    assert!(
        matches!(
            target.head(&Key::from("nodes/back")).await,
            Err(object_store::Error::NotFound { .. })
        ),
        "no lease written"
    );
    old_follow.abort();
    drop(old);

    // The restore writes a generation floor, and no marker.
    assert!(
        keys_of(&target)
            .await
            .iter()
            .all(|key| !key.starts_with("state/default/shop/leases/"))
    );
    let new_dir = tempfile::tempdir().unwrap();
    let (new, new_follow) = app_node_following_as("new", new_dir.path(), &target, Some("0.20.0"))
        .await
        .unwrap();
    new.service.node_id_checked().await.unwrap();
    assert_eq!(read(new.addr, "saved").await, "1");
    new_follow.abort();
}

/// ADR 0045, exit criterion: a whole-app restore in place,
/// then the actor deleted and recreated: every ownership record it
/// gets is above every generation its deleted history carried, the
/// restore leaves the app's generation floor and no marker, and a node
/// seeds from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_in_place_then_a_delete_and_recreate_keeps_generations_above() {
    use super::app_delete::app_node_following_as;
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    use wasmkeep_cluster::generation_floor as gf;
    const NINETEEN: Minor = floor::OLDEST;
    let owner_generation = async |store: &Arc<dyn ObjectStore>| -> u64 {
        let body = store
            .get(&Key::from("state/default/shop/owners/t/saved"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        body.lines().nth(2).unwrap().parse().unwrap()
    };
    let stop = async |node: Node, follow: tokio::task::JoinHandle<()>| {
        node.service.shutdown(Duration::from_secs(2)).await;
        follow.abort();
        stop_listening(node).await;
    };
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Deployed by a `wasmkeep` of 0.19: a first deploy by this build would
    // create the floor at its own version, above the 0.19 nodes below.
    super::app_delete::deploy_as(&store, Some(NINETEEN))
        .await
        .unwrap();
    floor::raise(
        &wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&store), ""),
        "formats/default/shop/floor",
        NINETEEN,
    )
    .await
    .unwrap();
    let start = async |id: &str, dir: &Path| {
        let (node, follow) = app_node_following_as(id, dir, &store, Some("0.20.0"))
            .await
            .unwrap();
        node.service.node_id_checked().await.unwrap();
        (node, follow)
    };
    let (da, db, dc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );

    // The actor at generation 1, backed up; then a second holder writes
    // at generation 2, the history the restore deletes.
    let (a, follow) = start("a", da.path()).await;
    assert_eq!(
        send_runnable(a.addr, "POST", "/actor/t/saved/durable", "")
            .await
            .body
            .trim(),
        "1"
    );
    assert!(
        store
            .head(&Key::from("state/default/shop/leases/t/saved"))
            .await
            .is_err(),
        "no marker"
    );
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let run = archive_command(
        &[
            "create",
            "--bucket",
            "s3://live",
            "--to",
            "s3://archive",
            "--app",
            "default/shop",
        ],
        &store,
        &archive,
    )
    .await
    .unwrap();
    stop(a, follow).await;
    let (b, follow) = start("b", db.path()).await;
    assert_eq!(read(b.addr, "saved").await, "1");
    assert_eq!(
        send_runnable(b.addr, "POST", "/actor/t/saved/durable", "")
            .await
            .body
            .trim(),
        "2"
    );
    let deleted_history = owner_generation(&store).await;
    assert!(deleted_history >= 2, "{deleted_history}");
    stop(b, follow).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !wasmkeep_server::apps::live_nodes(
            store.clone(),
            "",
            "default",
            "shop",
            super::now_ms(),
        )
        .await
        .unwrap()
        .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    // The restore in place, by a `wasmkeep` of 0.19.
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let cli = Cli::parse_from([
        "backup",
        "restore",
        "--from",
        "s3://archive",
        "--bucket",
        "s3://live",
        "--app",
        "default/shop",
        "--in-place",
        "--run",
        &run,
    ]);
    wasmkeep_cli::backup::execute_with_stores(
        &cli.command.as_version(NINETEEN),
        &archive,
        "",
        &store,
        "",
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    let body = store
        .get(&Key::from("state/default/shop/generation-floor"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let restored = gf::decode(Some(&body)).unwrap();
    assert!(restored.generation > deleted_history, "{restored:?}");
    assert_eq!(restored.markers, gf::Markers::None);
    assert!(
        store
            .head(&Key::from("state/default/shop/owners/t/saved"))
            .await
            .is_err(),
        "the restore clears the ownership records"
    );

    // A node serves the restored state, above the floor.
    let (c, follow) = start("c", dc.path()).await;
    assert_eq!(read(c.addr, "saved").await, "1");
    let first = owner_generation(&store).await;
    assert!(first > restored.generation, "{first} <= {restored:?}");
    // Deleted, then created again: above its own record, which a delete
    // keeps (ADR 0028).
    let r = send_runnable(c.addr, "POST", "/actor/t/saved/delete-durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        send_runnable(c.addr, "POST", "/actor/t/saved/durable", "")
            .await
            .body
            .trim(),
        "1"
    );
    let again = owner_generation(&store).await;
    assert!(again > first, "{again} <= {first}");
    assert!(
        store
            .head(&Key::from("state/default/shop/leases/t/saved"))
            .await
            .is_err(),
        "no marker, before or after"
    );
    stop(c, follow).await;
}

/// A restore over a deleted actor reads when the delete came from the
/// bucket's listing of the actor's history. One failed listing there is a
/// passing bucket error: the request is kept (no `.refused`) and restores
/// once the bucket answers again.
#[tokio::test(flavor = "multi_thread")]
async fn actor_restore_over_a_delete_survives_a_failed_history_listing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Arc<dyn ObjectStore> = flaky.clone();
    let dir = tempfile::tempdir().unwrap();
    let a = node_configured(
        "restore-relist",
        dir.path(),
        &seen,
        // Resident throughout: no recovery lists the actor's history.
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |_| {},
    )
    .await;
    super::deletes::write(a.addr, "relist", 1).await;
    let stage = actor_restore_stage(&store, "relist").await;
    let r = send_runnable(a.addr, "POST", "/actor/t/relist/delete-durable", "").await;
    assert_eq!(r.body.trim(), "deleted", "{}", r.body);
    eventually("delete recorded", async || {
        actor_restore_meta(&store, "relist", "replaced")
            .await
            .is_some_and(|m| m.starts_with("delete "))
    })
    .await;
    assert_eq!(read(a.addr, "relist").await, "0");
    // The actor stays resident from here on, so the only listing of its
    // history is the restore's read of the delete's order: no recovery
    // (which would read the history) takes the failure instead.
    let gets = flaky.history_gets.load(Ordering::SeqCst);
    let history = "state/default/default/actors/t/relist";
    *flaky.fail_next_list_of.lock().unwrap() = Some(history.to_owned());
    let key = actor_restore_submit(&store, "relist", "5555555555555555", &stage).await;
    eventually("the restore read the delete's order", async || {
        flaky.fail_next_list_of.lock().unwrap().is_none()
    })
    .await;
    // `actor_restore_outcome` fails at once on a `.refused` outcome.
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(
        flaky.history_gets.load(Ordering::SeqCst),
        gets,
        "the actor was recovered during the restore"
    );
    assert!(!ended_as(&store, &key, "refused").await);
    assert_eq!(read(a.addr, "relist").await, "1");
}

/// A history copied by hand under another actor's name (#648): the
/// restore replays it, and the open refuses the database, naming both
/// actors, instead of rewriting its address in a local commit no segment
/// holds, after which every write would answer 503 without the cause.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_copied_under_another_name_is_refused_naming_both() {
    use futures_util::TryStreamExt as _;
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=info")
        .with_test_writer()
        .try_init();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    for expected in ["1", "2"] {
        let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, expected), "{}", r.body);
    }
    let from = "state/default/default/actors/t/x/";
    let listed: Vec<_> = store
        .list(Some(&Key::from(from)))
        .try_collect()
        .await
        .unwrap();
    assert!(!listed.is_empty(), "no history under {from}");
    for meta in listed {
        let key = meta.location.to_string();
        let bytes = store
            .get(&meta.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let to = format!("state/default/default/actors/t/y/{}", &key[from.len()..]);
        store.put(&Key::from(to), bytes.into()).await.unwrap();
    }
    // Refused as an actor error (logged with its cause), every time, rather
    // than served, and the restored file is left as it is: no local
    // commit rewrote its address.
    for _ in 0..2 {
        let r = send(a.addr, "GET", "/actor/t/y/durable", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (500, "actor error"),
            "served a copy of another actor"
        );
    }
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(dir.path()),
        wasmkeep_server::state_dir(&StateRoot::new("", "default", "default")),
    );
    let refused = storage.open("t", "y").unwrap_err().to_string();
    assert!(
        refused.contains("default/t/x") && refused.contains("default/t/y"),
        "{refused}"
    );
    // The actor whose history it is still serves.
    let r = send(a.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}

/// The remedy the troubleshooting guide gives for #648 (#812): the copied
/// objects removed from the bucket prefix, then, once the actor's hold
/// ended, the node's local files of it: the next restore finds an empty
/// history and nothing local to adopt, and the actor serves again, empty.
/// Below the 0.15 upgrade floor (as here), removing the objects alone is
/// not enough: a restore that finds nothing in the bucket adopts the local
/// database, which is the copy. Only the four files of the set go, never
/// `.replaced*` copies.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_history_removed_from_the_prefix_and_the_node_lets_the_actor_serve() {
    use futures_util::TryStreamExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_with(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(500),
        "t",
        test_actor_wasm(),
    )
    .await;
    settle().await;
    for expected in ["1", "2"] {
        let r = send(a.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, expected), "{}", r.body);
    }
    let from = "state/default/default/actors/t/x/";
    let to = "state/default/default/actors/t/y/";
    let listed: Vec<_> = store
        .list(Some(&Key::from(from)))
        .try_collect()
        .await
        .unwrap();
    for meta in listed {
        let key = meta.location.to_string();
        let bytes = store
            .get(&meta.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let copy = format!("{to}{}", &key[from.len()..]);
        store.put(&Key::from(copy), bytes.into()).await.unwrap();
    }
    let r = send(a.addr, "GET", "/actor/t/y/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (500, "actor error"),
        "{}",
        r.body
    );
    // The fix is in the bucket: the copied objects go.
    let copied: Vec<_> = store
        .list(Some(&Key::from(to)))
        .try_collect()
        .await
        .unwrap();
    assert!(!copied.is_empty());
    for meta in copied {
        store.delete(&meta.location).await.unwrap();
    }
    eventually("y's hold ends", async || a.service.resident() == 0).await;
    // Not enough alone: a restore that finds nothing in the bucket adopts
    // the local database (one from before the node joined a cluster), and
    // the local one is the copy.
    let r = send(a.addr, "GET", "/actor/t/y/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (500, "actor error"),
        "{}",
        r.body
    );
    // So the node's local files of the actor go too, once its hold ended.
    eventually("y's hold ends again", async || a.service.resident() == 0).await;
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(dir.path()),
        wasmkeep_server::state_dir(&StateRoot::new("", "default", "default")),
    );
    let db = storage.db_path("t", "y");
    for file in ["", "-wal", "-shm", ".replica"] {
        let path = format!("{}{file}", db.display());
        if std::path::Path::new(&path).exists() {
            std::fs::remove_file(&path).unwrap();
        }
    }
    let r = send(a.addr, "GET", "/actor/t/y/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "0"), "{}", r.body);
    let r = send(a.addr, "POST", "/actor/t/y/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let r = send(a.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}
