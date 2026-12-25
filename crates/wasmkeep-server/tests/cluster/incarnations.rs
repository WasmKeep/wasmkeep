//! An actor's incarnation (ADR 0049, amendment of 2026-12-22): the two
//! headers that carry it on calls between actors, what changes it and what
//! does not, and the operator restore that counts in it.

use super::*;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as Key;
use wasmkeep_cluster::incarnation::{COUNTED_KEY, LIFE_KEY, RESTORES_KEY};

use super::removal::{keys_under, owners_key, removing, within};
use super::restore::{
    actor_restore_meta, actor_restore_outcome, actor_restore_stage, actor_restore_submit,
};

pub(super) type Store = Arc<dyn ObjectStore>;
pub(super) type Stage = (Vec<u8>, wasmkeep_cluster::actor_restore::Request);

const CALLER: &str = "x-wasmkeep-caller-incarnation";
const CALLEE: &str = "x-wasmkeep-incarnation";

/// A node serving the test actor as `t`, wake-ups never placed elsewhere.
pub(super) async fn node_t(id: &str, data: &Path, store: &Store) -> Node {
    node_as(id, data, store, test_actor_wasm(), |_| {}).await
}

pub(super) async fn node_as(
    id: &str,
    data: &Path,
    store: &Store,
    wasm: &[u8],
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_secs(30),
        &["t"],
        wasm,
        Duration::from_secs(30),
        "",
        |config| {
            no_placement(config);
            adjust(config);
        },
    )
    .await
}

/// What `t/<to>` sees in header `name` on a call from `t/<from>`. Just after
/// a restore the callee's node can still be ending its hold: it says to
/// retry, and no event ran. Nor did one where the callee is still read as
/// held by a node that has stopped: nothing connects to it.
async fn header_seen(addr: SocketAddr, from: &str, to: &str, name: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let r = send_runnable(
            addr,
            "POST",
            &format!("/actor/t/{from}/call?to=t/{to}&path=%2Fheader%3Fname%3D{name}"),
            "",
        )
        .await;
        let body = r.body.trim();
        if let Some(seen) = body.strip_prefix("200:") {
            return seen.to_owned();
        }
        // The caller's own node may have stopped too: `503`, "retry". A
        // read, so it may be sent again whatever became of it.
        let again = (r.status == 503 || body.starts_with("failed:"))
            && ["retry", "client error (Connect)", " is not reachable"]
                .iter()
                .any(|end| body.ends_with(end));
        assert!(
            again && tokio::time::Instant::now() < deadline,
            "{} {body}",
            r.status
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The incarnation of `t/<name>`: what it is told it is, on a call and in
/// its environment, which is also what an actor it calls is told of it.
/// Checked to be `<scope>.<n>`.
pub(super) async fn incarnation(addr: SocketAddr, name: &str) -> String {
    let own = header_seen(addr, "maker", name, CALLEE).await;
    assert_eq!(header_seen(addr, name, "echo", CALLER).await, own);
    let env = format!("/actor/t/{name}/env?name=WASMKEEP_HOST_INCARNATION");
    let env = send_runnable(addr, "GET", &env, "").await;
    assert_eq!(env.body.trim(), format!("{own} wasi=unset"));
    let (scope, n) = own.split_once('.').unwrap_or_else(|| panic!("{own}"));
    assert!(
        scope.len() == 16 && scope.bytes().all(|b| b.is_ascii_hexdigit()),
        "{own}"
    );
    assert_eq!(n.parse::<u64>().unwrap().to_string(), n, "{own}");
    own
}

/// A durable write of `t/x`, whatever it holds: what `on-init` recorded
/// before it is in the bucket too.
async fn write_again(addr: SocketAddr) {
    let r = send(addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
}

pub(super) fn scope(incarnation: &str) -> &str {
    incarnation.split_once('.').unwrap().0
}

pub(super) fn count(incarnation: &str) -> u64 {
    incarnation.split_once('.').unwrap().1.parse().unwrap()
}

/// The value of a life that names none (`0`), restored `n` times.
fn legacy(n: u64) -> String {
    let epoch = wasmkeep_server::blobs::epoch(None, None);
    let hash = sha256_hex(format!("wasmkeep-incarnation 1\n{epoch}\n0").as_bytes());
    format!("{}.{n}", &hash[..16])
}

/// Every value given so far: none is given to two lives, nor twice to one
/// that was restored between.
#[derive(Default)]
struct Given(Vec<String>);

impl Given {
    fn new_one(&mut self, value: String, when: &str) -> String {
        assert!(
            !self.0.contains(&value),
            "{when}: {value} was given before: {:?}",
            self.0
        );
        self.0.push(value.clone());
        value
    }
}

/// `stage` with its host metadata changed by `edit`.
pub(super) fn edited(
    name: &str,
    stage: &Stage,
    edit: impl FnOnce(&mut wasmkeep_storage::ActorDb),
) -> Stage {
    let txid = wasmkeep_storage::ltx::decode(&stage.0)
        .unwrap()
        .header
        .max_txid;
    let all = rebuilt(name, stage, edit);
    let bytes = all.to_ltx(1, txid, 1).unwrap();
    let request = wasmkeep_cluster::actor_restore::Request {
        size: bytes.len() as u64,
        checksum: all.post_apply.value(),
        ..stage.1.clone()
    };
    (bytes, request)
}

/// The whole database of `stage`, of `t/<name>` or of the `<class>/<name>` given,
/// changed by `edit`.
fn rebuilt(
    name: &str,
    stage: &Stage,
    edit: impl FnOnce(&mut wasmkeep_storage::ActorDb),
) -> wasmkeep_storage::wal::Changes {
    let (class, name) = name.split_once('/').unwrap_or(("t", name));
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
    let mut replay = wasmkeep_storage::wal::Restorer::create(&path, 1 << 20).unwrap();
    replay.apply(&stage.0).unwrap();
    replay.finish().unwrap();
    let mut db = storage.open(class, name).unwrap();
    edit(&mut db);
    db.start_capture().unwrap();
    db.snapshot().unwrap()
}

/// Leaves `stage` as the whole history of `t/<name>`, at its head: what a
/// restore by a node of another version left. No node runs meanwhile.
pub(super) async fn replace_history(store: &Store, name: &str, stage: &Stage) {
    let keys = actor_keys(store, name).await;
    let prefix = format!("{}/", test_key(Family::History, &format!("t/{name}")));
    let head = wasmkeep_cluster::replication::plan_restore(
        &wasmkeep_cluster::replication::Listing::from_keys(
            keys.iter().map(|k| k.strip_prefix(&prefix).unwrap()),
        ),
    )
    .unwrap()
    .head();
    for key in &keys {
        store.delete(&Key::from(key.as_str())).await.unwrap();
    }
    // As a replacement leaves it: its segment, and the snapshot there.
    let all = rebuilt(name, stage, |_| {});
    let segment = wasmkeep_cluster::replication::Segment {
        id: head,
        parent_generation: head.generation,
    };
    for (key, from) in [
        (
            wasmkeep_cluster::replication::segment_key(&segment),
            head.txid,
        ),
        (wasmkeep_cluster::replication::snapshot_key(head), 1),
    ] {
        store
            .put(
                &Key::from(format!("{prefix}{key}")),
                all.to_ltx(from, head.txid, 1).unwrap().into(),
            )
            .await
            .unwrap();
    }
}

/// What an `actor restore` to `stage` by a node before 0.18 leaves: the
/// marker of the restore, and the snapshot's own metadata for the rest.
pub(super) fn restored_by_0_17(name: &str, stage: &Stage, marker: &str) -> Stage {
    edited(name, stage, |db| {
        db.set_meta("operator_restore", marker).unwrap();
        db.set_meta("replaced", &format!("restore 9 {marker}"))
            .unwrap();
    })
}

/// Restores `t/<name>` to `stage` and waits until it is done.
pub(super) async fn restore(store: &Store, name: &str, id: u32, stage: &Stage) {
    let key = actor_restore_submit(store, name, &format!("{id:016x}"), stage).await;
    actor_restore_outcome(store, &key, "done").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_headers_reach_the_callee_here_and_across_a_hop() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_t("a", dirs.0.path(), &store).await;
    let b = node_t("b", dirs.1.path(), &store).await;
    settle().await;
    for (node, name) in [(&a, "x"), (&a, "here"), (&b, "there")] {
        super::deletes::write(node.addr, name, 1).await;
    }
    assert_eq!(holder(&store, "t", "x").await.as_deref(), Some("a"));
    assert_eq!(holder(&store, "t", "there").await.as_deref(), Some("b"));
    let own = header_seen(a.addr, "here", "x", CALLEE).await;
    assert_ne!(own, "none");
    assert_eq!(header_seen(b.addr, "there", "x", CALLEE).await, own);
    // Each caller's own, not the callee's nor each other's.
    let here = header_seen(a.addr, "here", "x", CALLER).await;
    let there = header_seen(b.addr, "there", "x", CALLER).await;
    assert_eq!(header_seen(a.addr, "x", "here", CALLEE).await, here);
    assert_eq!(header_seen(b.addr, "x", "there", CALLEE).await, there);
    assert!(here != there && here != own && there != own);
    // From outside, at the owner and through the other node: neither, and
    // a client that sets them is not believed.
    let forged = format!("{CALLER}: {own}\r\n{CALLEE}: {own}\r\n");
    for addr in [a.addr, b.addr] {
        for name in [CALLER, CALLEE] {
            let r = send(
                addr,
                "GET",
                &format!("/actor/t/x/header?name={name}"),
                &forged,
            )
            .await;
            assert_eq!((r.status, r.body.trim()), (200, "none"), "{name}");
        }
    }
}

/// H3: an eviction, a restart, a failover, a redeploy, and the two together
/// leave it as it was.
#[tokio::test(flavor = "multi_thread")]
async fn it_stays_across_evictions_restarts_failovers_and_deploys() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // The same code under another version: a component's custom section.
    let mut redeployed = test_actor_wasm().to_vec();
    redeployed.extend([0, 5, 4, b'n', b'o', b'o', b'p']);
    let short = |config: &mut ActorConfig| config.mailbox.idle_timeout = Duration::from_millis(200);
    let a = node_as("a", dirs.0.path(), &store, test_actor_wasm(), short).await;
    super::deletes::write(a.addr, "x", 1).await;
    let first = incarnation(a.addr, "x").await;
    assert_eq!(count(&first), 0);
    let version = actor_restore_meta(&store, "x", "init_version").await;
    eventually("x evicted", async || {
        holder(&store, "t", "x").await.is_none()
    })
    .await;
    assert_eq!(incarnation(a.addr, "x").await, first, "evicted");
    stop_listening(a).await;
    let a = node_as("a", dirs.0.path(), &store, &redeployed, |_| {}).await;
    assert_eq!(incarnation(a.addr, "x").await, first, "redeployed");
    write_again(a.addr).await;
    assert_ne!(
        actor_restore_meta(&store, "x", "init_version").await,
        version,
        "on-init did not run again"
    );
    let b = node_as("b", dirs.1.path(), &store, &redeployed, |_| {}).await;
    settle().await;
    drop(a);
    eventually("b serves x", async || {
        send(b.addr, "GET", "/actor/t/x/durable", "").await.status == 200
    })
    .await;
    assert_eq!(incarnation(b.addr, "x").await, first, "failed over");
}

/// `n` is one higher after each restore, whatever the staged snapshot
/// says: the counts and lives of its past, or of another's, are not used.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_adds_one_to_the_count_of_what_it_replaces() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "x", 1).await;
    let first = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    let other = "ab".repeat(16);
    let stages = [
        stage.clone(),
        edited("x", &stage, |db| db.set_meta(RESTORES_KEY, "40").unwrap()),
        edited("x", &stage, |db| {
            db.set_meta(LIFE_KEY, &other).unwrap();
            db.set_meta(RESTORES_KEY, "0").unwrap();
        }),
        edited("x", &stage, |db| {
            db.delete_meta(LIFE_KEY).unwrap();
            db.delete_meta(RESTORES_KEY).unwrap();
        }),
    ];
    for (i, stage) in (1..).zip(&stages) {
        restore(&store, "x", i, stage).await;
        let now = incarnation(a.addr, "x").await;
        assert_eq!(now, format!("{}.{i}", scope(&first)));
    }
    // One of a command before 0.19 is not carried out, and told so where it looks.
    let body = String::from_utf8(stage.1.encode()).unwrap();
    let v1 = body.replacen("wasmkeep-restore 3\n", "wasmkeep-restore 1\n", 1);
    assert_ne!(v1, body);
    let key = wasmkeep_cluster::control::checked_restore_key(
        &StateRoot::new("", "default", "default"),
        "t",
        "x",
        "00000000000000bb",
    )
    .unwrap();
    store
        .put(&Key::from(format!("{key}.ltx")), stage.0.clone().into())
        .await
        .unwrap();
    store
        .put(&Key::from(key.clone()), v1.into_bytes().into())
        .await
        .unwrap();
    announce_intent(&store).await;
    eventually("the request goes", async || {
        store.head(&Key::from(key.clone())).await.is_err()
    })
    .await;
    let told = store.get(&Key::from(format!("{key}.refused"))).await;
    let told = told.unwrap().bytes().await.unwrap();
    assert!(String::from_utf8_lossy(&told).contains("older command"));
    assert_eq!(super::restore::restore_ended(&store, &key).await, None);
    assert_eq!(count(&incarnation(a.addr, "x").await), 4);
}

/// A node lost in the middle of a restore, before its reset landed or
/// after it did but before its outcome: the next holder leaves the count
/// one higher, never two, and the life where one attempt drew it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failover_in_the_middle_of_a_restore_counts_it_once() {
    for landed in [false, true] {
        for deleted in [false, true] {
            let store: Store = Arc::new(InMemory::new());
            let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
            let seen: Store = flaky.clone();
            let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let a = node_t("a", dirs.0.path(), &seen).await;
            super::deletes::write(a.addr, "x", 1).await;
            let first = incarnation(a.addr, "x").await;
            let stage = actor_restore_stage(&store, "x").await;
            if deleted {
                let r = send(a.addr, "POST", "/actor/t/x/delete-durable", "").await;
                assert_eq!(r.body.trim(), "deleted", "{}", r.body);
                tokio::time::sleep(Duration::from_millis(1_100)).await;
            }
            let id = "00000000000000cc";
            let mut written = None;
            if landed {
                *flaky.fail_done_of.lock().unwrap() = Some(
                    wasmkeep_cluster::control::checked_restore_key(
                        &StateRoot::new("", "default", "default"),
                        "t",
                        "x",
                        id,
                    )
                    .unwrap(),
                );
            } else {
                flaky.fail_wal.store(100, Ordering::SeqCst);
            }
            let key = actor_restore_submit(&store, "x", id, &stage).await;
            eventually("the reset sent", async || {
                if !landed {
                    return flaky.fail_wal.load(Ordering::SeqCst) < 100;
                }
                // The count first: the life read before it could be of the
                // database being replaced.
                let n = actor_restore_meta(&store, "x", RESTORES_KEY).await;
                written = actor_restore_meta(&store, "x", LIFE_KEY).await;
                n.as_deref() == Some("1")
            })
            .await;
            drop(a);
            assert!(!super::restore::ended_as(&store, &key, "done").await);
            let b = node_t("b", dirs.1.path(), &store).await;
            actor_restore_outcome(&store, &key, "done").await;
            let after = incarnation(b.addr, "x").await;
            assert_eq!(count(&after), 1, "landed {landed}, deleted {deleted}");
            assert_eq!(
                scope(&after) == scope(&first),
                !deleted,
                "landed {landed}, deleted {deleted}: {first} then {after}"
            );
            if landed {
                assert_eq!(actor_restore_meta(&store, "x", LIFE_KEY).await, written);
            }
        }
    }
}

/// Every way an actor ends begins another life when it is used again.
#[tokio::test(flavor = "multi_thread")]
async fn every_delete_ends_the_incarnation() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_as("a", dir.path(), &store, test_actor_wasm(), |config| {
        config
            .expire_after_idle
            .insert("t".into(), Duration::from_secs(4));
        config.cluster.as_mut().unwrap().expiry_every = Duration::from_millis(300);
        config.mailbox.idle_timeout = Duration::from_millis(200);
    })
    .await;
    let mut given = Given::default();
    super::deletes::write(a.addr, "x", 1).await;
    let mut last = given.new_one(incarnation(a.addr, "x").await, "created");
    for how in ["delete", "delete-durable", "operator", "expiry"] {
        let before = actor_restore_meta(&store, "x", LIFE_KEY).await;
        assert!(before.is_some());
        match how {
            "operator" => {
                request_delete_of(&store, "t", "x").await;
            }
            "expiry" => {}
            _ => {
                let r = send(a.addr, "POST", &format!("/actor/t/x/{how}"), "").await;
                assert_eq!(r.status, 200, "{}", r.body);
            }
        }
        within(how, Duration::from_secs(40), async || {
            actor_restore_meta(&store, "x", "replaced")
                .await
                .is_some_and(|m| m.starts_with("delete "))
                && actor_restore_meta(&store, "x", LIFE_KEY).await.is_none()
        })
        .await;
        super::deletes::write(a.addr, "x", 1).await;
        let now = given.new_one(incarnation(a.addr, "x").await, how);
        assert_ne!(scope(&now), scope(&last), "{how}");
        assert_eq!(count(&now), 0, "{how}");
        last = now;
    }
}

/// Created, restored, deleted, its record and history removed (ADR 0054),
/// created again: a value of an earlier life never comes back.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_actor_created_again_is_given_no_earlier_incarnation() {
    let store: Store = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let a = removing("a", data.path(), &store, |config| {
        config.access = wasmkeep_server::AccessRules::default();
    })
    .await;
    settle().await;
    let history = format!("{}/", test_key(Family::History, "t/x"));
    let mut given = Given::default();
    for life in 1..=2 {
        super::deletes::write(a.addr, "x", 1).await;
        let created = given.new_one(incarnation(a.addr, "x").await, "created");
        assert_eq!(count(&created), 0);
        let stage = actor_restore_stage(&store, "x").await;
        restore(&store, "x", life, &stage).await;
        let restored = given.new_one(incarnation(a.addr, "x").await, "restored");
        assert_eq!(restored, format!("{}.1", scope(&created)));
        let r = send(a.addr, "POST", "/actor/t/x/delete-durable", "").await;
        assert_eq!(r.body.trim(), "deleted", "{}", r.body);
        within("removed", Duration::from_secs(40), async || {
            owners_key(&store, "t", "x").await.is_none()
                && keys_under(&store, &history).await.is_empty()
        })
        .await;
    }
    super::deletes::write(a.addr, "x", 1).await;
    given.new_one(incarnation(a.addr, "x").await, "created last");
}

/// Restored over a delete, with no event between, twice: the restore is
/// the first write of the new life, so it draws it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_over_a_deleted_actor_begins_another_life_each_time() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "x", 1).await;
    let mut given = Given::default();
    given.new_one(incarnation(a.addr, "x").await, "created");
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    let mut last = given.new_one(incarnation(a.addr, "x").await, "restored");
    for id in 2..=3 {
        let r = send(a.addr, "POST", "/actor/t/x/delete-durable", "").await;
        assert_eq!(r.body.trim(), "deleted", "{}", r.body);
        assert_eq!(actor_restore_meta(&store, "x", LIFE_KEY).await, None);
        // The restore must not predate the delete by the bucket's clock.
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        restore(&store, "x", id, &stage).await;
        let now = given.new_one(incarnation(a.addr, "x").await, "restored over a delete");
        assert_ne!(scope(&now), scope(&last));
        assert_eq!(count(&now), 1);
        last = now;
    }
}

/// An actor whose life began before 0.18 names none: it reads as `0`,
/// across a redeploy too, and its first restore ends that. `0` is never
/// raised, so no other life of the address can meet a value above it.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_from_before_reads_the_legacy_life_until_its_first_restore() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_t("a", dirs.0.path(), &store).await;
    super::deletes::write(a.addr, "x", 1).await;
    let stage = actor_restore_stage(&store, "x").await;
    stop_listening(a).await;
    // Its history as an older node leaves it: no life, no count.
    let old = edited("x", &stage, |db| db.delete_meta(LIFE_KEY).unwrap());
    replace_history(&store, "x", &old).await;

    let mut redeployed = test_actor_wasm().to_vec();
    redeployed.extend([0, 5, 4, b'n', b'o', b'o', b'p']);
    let b = node_as("b", dirs.1.path(), &store, &redeployed, |_| {}).await;
    let mut given = Given::default();
    let first = given.new_one(incarnation(b.addr, "x").await, "before 0.18");
    assert_eq!(first, legacy(0));
    write_again(b.addr).await;
    assert_eq!(incarnation(b.addr, "x").await, first);
    assert_eq!(actor_restore_meta(&store, "x", LIFE_KEY).await, None);
    let mut scopes = vec![];
    for id in 1..=2 {
        restore(&store, "x", id, &old).await;
        let now = given.new_one(incarnation(b.addr, "x").await, "restored");
        assert_eq!(count(&now), u64::from(id));
        assert_ne!(now, legacy(1));
        scopes.push(scope(&now).to_owned());
    }
    assert!(scopes[0] == scopes[1] && scopes[0] != scope(&first));
    // And a delete ends it as it ends any other.
    let r = send(b.addr, "POST", "/actor/t/x/delete", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    given.new_one(incarnation(b.addr, "x").await, "created again");
}

/// A node that carries out a restore without counting it (an older owner,
/// asked by an older command) leaves the snapshot's life and count, values
/// already given. The next node that counts begins a new life, once, before
/// the actor says anything.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_nothing_counted_begins_another_life_once() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let mut given = Given::default();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "x", 1).await;
    given.new_one(incarnation(a.addr, "x").await, "created");
    let before = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &before).await;
    given.new_one(incarnation(a.addr, "x").await, "restored");
    let after = actor_restore_stage(&store, "x").await;
    stop_listening(a).await;
    // From a snapshot of before the counted restore, then of after it: the
    // life and count they name were given both times.
    for (i, stage) in [&before, &after].into_iter().enumerate() {
        let marker = format!("{} 00000000000000e{i}", now_ms());
        replace_history(&store, "x", &restored_by_0_17("x", stage, &marker)).await;
        let dir = tempfile::tempdir().unwrap();
        let a = node_t(&format!("n{i}"), dir.path(), &store).await;
        let now = given.new_one(incarnation(a.addr, "x").await, "restored, not counted");
        // 1, not 0: `.0` says "never restored" (ADR 0058, section 1.1).
        assert_eq!(count(&now), 1);
        // In the bucket, though no event wrote anything.
        let life = actor_restore_meta(&store, "x", LIFE_KEY).await;
        assert_eq!(
            actor_restore_meta(&store, "x", COUNTED_KEY).await,
            Some(marker)
        );
        stop_listening(a).await;
        let dir = tempfile::tempdir().unwrap();
        let a = node_t(&format!("m{i}"), dir.path(), &store).await;
        assert_eq!(incarnation(a.addr, "x").await, now, "drawn once");
        assert_eq!(actor_restore_meta(&store, "x", LIFE_KEY).await, life);
        stop_listening(a).await;
    }
    // Counted again right after one that was not, no event between.
    let marker = format!("{} 00000000000000ef", now_ms());
    replace_history(&store, "x", &restored_by_0_17("x", &before, &marker)).await;
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("last", dir.path(), &store).await;
    restore(&store, "x", 2, &before).await;
    given.new_one(incarnation(a.addr, "x").await, "restored, counted");
}

/// The new life is in the bucket before the actor's first call: while it
/// cannot be uploaded, no event runs.
#[tokio::test(flavor = "multi_thread")]
async fn no_event_runs_before_the_life_after_an_uncounted_restore_is_uploaded() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = node_t("a", dirs.0.path(), &store).await;
    super::deletes::write(a.addr, "x", 1).await;
    let first = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    stop_listening(a).await;
    let marker = "9000000000000 00000000000000ee";
    replace_history(&store, "x", &restored_by_0_17("x", &stage, marker)).await;
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Store = flaky.clone();
    let b = node_t("b", dirs.1.path(), &seen).await;
    flaky.fail_wal.store(1_000, Ordering::SeqCst);
    let r = send(b.addr, "GET", "/actor/t/x/durable", "").await;
    assert!(r.status >= 500, "{} {}", r.status, r.body);
    assert_eq!(actor_restore_meta(&store, "x", COUNTED_KEY).await, None);
    flaky.fail_wal.store(0, Ordering::SeqCst);
    eventually("x runs", async || {
        send(b.addr, "GET", "/actor/t/x/durable", "").await.status == 200
    })
    .await;
    assert_ne!(incarnation(b.addr, "x").await, first);
}

/// The epoch an app runs under, which a whole-app restore renews, is part of
/// every scope; the count stays.
#[tokio::test(flavor = "multi_thread")]
async fn the_apps_epoch_is_part_of_the_scope() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "x", 1).await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    let before = incarnation(a.addr, "x").await;
    stop_listening(a).await;
    let a = node_as("a", dir.path(), &store, test_actor_wasm(), |config| {
        config.blob_epoch = wasmkeep_server::blobs::epoch(None, Some(b"restored once"));
    })
    .await;
    let after = incarnation(a.addr, "x").await;
    assert_ne!(scope(&after), scope(&before));
    assert_eq!((count(&before), count(&after)), (1, 1));
}

/// The life is recorded with the first `on-init`, in one statement: a call
/// made from inside it has no incarnation to give, and a record that fails
/// leaves neither.
#[tokio::test(flavor = "multi_thread")]
async fn there_is_no_incarnation_before_the_first_on_init_is_recorded() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "echo", 1).await;
    let r = send(a.addr, "GET", "/actor/t/call-on-init/init-called", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    incarnation(a.addr, "call-on-init").await;
    // Nor is it the deleted life's, in the first `on-init` of the next.
    let r = send(a.addr, "POST", "/actor/t/call-on-init/delete", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = send(a.addr, "GET", "/actor/t/call-on-init/init-called", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);

    wasmkeep_storage::faults::fail_next("set_meta:life");
    let r = send(a.addr, "POST", "/actor/t/late/durable", "").await;
    assert_eq!(r.status, 500, "{}", r.body);
    for key in ["init_version", LIFE_KEY] {
        assert_eq!(actor_restore_meta(&store, "late", key).await, None, "{key}");
    }
    super::deletes::write(a.addr, "late", 1).await;
    incarnation(a.addr, "late").await;
}

/// `actor restore` waits for a node of the app, live or not, that does not
/// announce the word: it would carry one out without counting it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_waits_until_every_node_announces_the_word() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let settle = Duration::from_secs(2);
    let a = node_as("a", dir.path(), &store, test_actor_wasm(), |config| {
        config.cluster.as_mut().unwrap().incarnations_settle = Some(settle);
    })
    .await;
    super::deletes::write(a.addr, "x", 1).await;
    let stage = actor_restore_stage(&store, "x").await;
    let old = Key::from("nodes/old");
    let beat = |app: &str, at: u64, words: &str| {
        format!(
            "wasmkeep-node 3\nreleased i{at}\n{at}\nold\nhttp://old\n0.17.5\n{app}\n\n\nserving\n\n\
             take ends restore actor-restore blobs{words}\n"
        )
        .into_bytes()
    };
    store
        .put(&old, beat("default/default", now_ms() - 60_000, "").into())
        .await
        .unwrap();
    let key = actor_restore_submit(&store, "x", "00000000000000dd", &stage).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let ended = async || super::restore::restore_ended(&store, &key).await;
    assert_eq!(ended().await, None);
    assert_eq!(count(&incarnation(a.addr, "x").await), 0);
    // On 0.18: it would run a call from before the restore (ADR 0058,
    // section 1.2).
    let half = beat("default/default", now_ms(), " incarnations");
    store.put(&old, half.into()).await.unwrap();
    tokio::time::sleep(settle + Duration::from_secs(1)).await;
    assert_eq!(ended().await, None, "restored beside a 0.18");
    // Upgraded, after a while on a version that has neither word.
    let none = beat("default/default", now_ms(), "");
    store.put(&old, none.into()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    store
        .put(
            &old,
            beat(
                "default/default",
                now_ms(),
                " incarnations restore-wait restore-state",
            )
            .into(),
        )
        .await
        .unwrap();
    // Not at once: another node may still hold its older heartbeat, and a
    // call it sent by it may still be on its way.
    let upgraded = std::time::Instant::now();
    eventually("the restore's outcome", async || ended().await.is_some()).await;
    assert!(upgraded.elapsed() >= settle);
    actor_restore_outcome(&store, &key, "done").await;
    assert_eq!(count(&incarnation(a.addr, "x").await), 1);
}

/// A node without a bucket: a delete begins another life, and a deploy
/// that adds files (which draws the actor's blob incarnation) does not.
#[tokio::test(flavor = "multi_thread")]
async fn on_a_node_alone_a_delete_ends_it_and_a_deploy_with_files_does_not() {
    if over_tls() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let start = async |wasm: &[u8]| {
        super::blobs::class_node_with(None, dir.path(), "t", wasm, |_| {}).await
    };
    let node = start(test_actor_wasm()).await;
    let mut given = Given::default();
    let mut last = String::new();
    for how in ["", "delete", "delete-durable"] {
        if !how.is_empty() {
            let r = send(node.addr, "POST", &format!("/actor/t/x/{how}"), "").await;
            assert_eq!(r.status, 200, "{}", r.body);
        }
        last = given.new_one(incarnation(node.addr, "x").await, how);
        assert_eq!(count(&last), 0);
    }
    stop_listening(node).await;
    let node = start(super::blobs::blob_actor()).await;
    let r = send(node.addr, "GET", "/actor/t/x/list", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "next=-"), "{}", r.body);
    stop_listening(node).await;
    let node = start(test_actor_wasm()).await;
    assert_eq!(incarnation(node.addr, "x").await, last);
}
