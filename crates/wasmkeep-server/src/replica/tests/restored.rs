//! What a restore leaves on its node beside the database: what the actor's next snapshot goes
//! by, and why the next hold waits after one that opened nothing.

use wasmkeep_cluster::recorded_head::{Completeness, NodeName, StoreId, Tail};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::{Storage, StorageConfig};

use super::*;
use crate::ClusterConfig;
use crate::cluster::Cooldown;

struct App {
    node: Arc<Cluster>,
    x: ActorAddress,
}

impl App {
    async fn new() -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = ClusterConfig::over_one_client("a", "http://a", store);
        let node = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        // It knows that the app is not encrypted.
        node.sealing().gate(node.lease_epoch()).await.unwrap();
        Self {
            node,
            x: ActorAddress::new("t", "c", "x").unwrap(),
        }
    }

    async fn restored(
        &self,
        storage: &Storage,
        lease: LeaseView,
        generation: u64,
    ) -> Result<Replica, ReplicaError> {
        let path = storage.db_path("c", "x");
        Replica::restore(&self.node, &self.x, lease, generation, path, 1 << 30).await
    }

    /// A first snapshot at transaction 1, and a segment at 2 and at 3: where that ends.
    async fn written(&self) -> Position {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let lease = LeaseView::always_valid(1);
        let mut replica = self.restored(&storage, lease, 1).await.unwrap();
        let mut db = storage.open("c", "x").unwrap();
        db.exec("CREATE TABLE t(v)", &[]).unwrap();
        db.start_capture().unwrap();
        let all = db.snapshot().unwrap();
        let first = replica.ship_snapshot(&all, SnapshotKind::First);
        assert!(first.await.unwrap());
        for _ in 0..2 {
            db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
            let changes = db.take_changes().unwrap().unwrap();
            replica.ship(&changes).await.unwrap();
        }
        replica.verified_head()
    }
}

fn storage(dir: &Path) -> Storage {
    let root = StateRoot::new("", "t", "default");
    Storage::new(StorageConfig::new(dir), crate::state_dir(&root))
}

/// Read from the bucket or found on the node, the actor is at the end of its history, with
/// that database's checksum, and its next snapshot counts what lies past the last one.
#[tokio::test]
async fn an_actor_goes_on_from_the_end_of_its_history() {
    let app = App::new().await;
    let end = app.written().await;
    let folder = format!("{}/wal/", app.node.history_key(&app.x));
    let segments = super::restore::list_listed(&app.node.store, &folder, None);
    let segments = segments.await.unwrap();
    let bytes: u64 = segments.iter().map(|(_, meta)| meta.size).sum();
    let dir = tempfile::tempdir().unwrap();
    for generation in [2, 3] {
        let lease = LeaseView::always_valid(generation);
        let r = app.restored(&storage(dir.path()), lease, generation).await;
        let r = r.unwrap();
        assert_eq!(r.verified_head(), end);
        assert_eq!((r.since_snapshot, r.needs_snapshot), (2, false));
        assert_eq!(r.batched.bytes_since_snapshot, bytes);
    }
}

/// A recorded head that no listing shows, and a tail whose witness does not answer: the next
/// hold waits, and says for which of them.
#[tokio::test(start_paused = true)]
async fn the_next_hold_waits_after_a_restore_that_must_be_tried_later() {
    for (tail, waits) in [(false, Cooldown::Visibility), (true, Cooldown::Witness)] {
        let app = App::new().await;
        app.written().await;
        let (lease, _validity) = LeaseView::lapsable(5);
        {
            let mut cell = lease.cell.lock().unwrap();
            let head = &mut cell.as_mut().unwrap().head;
            head.recorded = true;
            head.inherited = Some(Requirement {
                head: Position::Known {
                    generation: 1,
                    txid: 9,
                    checksum: 1,
                },
                set_at: 1,
                completeness: Completeness::Complete,
                in_bucket: None,
            });
            head.peers.tail = tail.then(|| Tail {
                node: NodeName::new("w").unwrap(),
                store: StoreId([7; 16]),
                generation: 1,
            });
        }
        let dir = tempfile::tempdir().unwrap();
        let failed = app.restored(&storage(dir.path()), lease, 5).await.err();
        let why = app.node.pending.cooldown("owners/test").map(|(_, why)| why);
        assert_eq!(why, Some(waits), "{failed:?}");
    }
}

/// A database on this node where the bucket has no history becomes it, but not once an actor
/// of the app may have been removed: it may be that one's, and is set aside.
#[tokio::test]
async fn a_database_over_no_history_is_set_aside_once_an_actor_may_have_been_removed() {
    use wasmkeep_cluster::generation_floor::{GenerationFloor, key};
    for (removed_up_to, stays) in [(0, true), (4, false)] {
        let app = App::new().await;
        let floor = GenerationFloor {
            generation: removed_up_to,
            ..GenerationFloor::ABSENT
        };
        let at = StorePath::from(key(&StateRoot::new("", "t", "default")));
        let put = app.node.store.put(&at, floor.encode().into());
        put.await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let mut db = storage.open("c", "x").unwrap();
        db.exec("CREATE TABLE t(v)", &[]).unwrap();
        drop(db);
        let path = storage.db_path("c", "x");
        assert!(path.exists());
        let restored = app.restored(&storage, LeaseView::always_valid(5), 5).await;
        assert!(restored.unwrap().needs_snapshot);
        assert_eq!(path.exists(), stays, "{removed_up_to}");
        // Its number is the time.
        let mut files = std::fs::read_dir(path.parent().unwrap()).unwrap();
        let aside = files.any(|file| {
            let name = file.unwrap().file_name().into_string().unwrap();
            name.starts_with("x.db.replaced.")
        });
        assert_eq!(aside, !stays, "{removed_up_to}");
    }
}
