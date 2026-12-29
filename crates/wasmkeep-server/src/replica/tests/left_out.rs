//! A restore beside an object that its app takes no more (ADR 0051, section 7): left
//! out if the rest is whole and has every acknowledged write, and otherwise the actor
//! stays closed.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::replication::{Segment, segment_key, snapshot_key};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::{Storage, StorageConfig};

use crate::ClusterConfig;
use crate::cluster::sealing::SealingConfig;
use crate::cluster::{Cluster, LeaseHold, LeaseReturn};
use crate::replica::restore::Listings;
use crate::replica::{Replica, ReplicaError, SegmentId, SnapshotKind};
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, StateKeys, Use};

/// An encrypted app on one node, and its actor `c/x`: a table with one row, snapshot at
/// transaction 1 and segment at 2, let go.
struct App {
    store: Arc<dyn ObjectStore>,
    node: Arc<Cluster>,
    keys: StateKeys,
    secret: SecretsKey,
    x: wasmkeep_runtime::ActorAddress,
    /// The generation that wrote both.
    generation: u64,
}

fn storage_in(dir: &std::path::Path) -> Storage {
    let root = StateRoot::new("", "t", "default");
    Storage::new(StorageConfig::new(dir), crate::state_dir(&root))
}

const fn line(number: u64, oldest: u64, used: Use) -> Current {
    Current {
        number,
        oldest,
        used,
        files: None,
        turn: wasmkeep_cluster::sealed_state::Turn {
            links: None,
            since: None,
        },
    }
}

impl App {
    /// `recorded`: its records say where the acknowledged writes of a hold ended.
    /// By a version that does not go by the ownership records alone (ADR 0068): from that one
    /// on, most of what these tests let land is left out before anybody looks at it.
    async fn new(recorded: bool) -> Self {
        Self::of_version(recorded, Some("0.27.0".into())).await
    }

    /// The same on a node that reports `version`, whose app is finalized at it.
    async fn of_version(recorded: bool, version: Option<String>) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        if recorded {
            use wasmkeep_cluster::app_format::{ENABLED_BODY, key};
            let at = StorePath::from(key("", "t", "default"));
            store.put(&at, ENABLED_BODY.to_vec().into()).await.unwrap();
        }
        let secret = SecretsKey::generate().unwrap();
        let keys = StateKeys::new(Arc::clone(&store), "", "t", "default");
        let keys = keys.with_floor().await;
        let secrets = std::slice::from_ref(&secret);
        keys.first(secrets).await.unwrap();
        keys.advance(secrets, line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
            .await
            .unwrap();
        let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
        config.app = "t/default".into();
        config.version = version;
        config.heartbeat = Duration::from_millis(100);
        config.lease = wasmkeep_cluster::lease::LeaseConfig::new(3_000, 200, 200, 100).unwrap();
        config.sealing = SealingConfig {
            secrets: vec![secret.clone()],
            on: true,
            serves: true,
            reseals: false,
            ..SealingConfig::default()
        };
        let node = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        node.identity().await.unwrap();
        let started = std::time::Instant::now();
        while !node.node_lease_valid() {
            assert!(started.elapsed() < Duration::from_secs(5), "never valid");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut app = Self {
            store,
            node,
            keys,
            secret,
            x: wasmkeep_runtime::ActorAddress::new("t", "c", "x").unwrap(),
            generation: 0,
        };
        app.writes().await;
        app
    }

    async fn writes(&mut self) {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage_in(dir.path());
        let hold = LeaseHold::acquire(&self.node, &self.x).await.unwrap();
        self.generation = hold.generation().unwrap();
        let path = storage.db_path("c", "x");
        let restored = Replica::restore(
            &self.node,
            &self.x,
            hold.view(),
            self.generation,
            path,
            1 << 30,
        );
        let mut replica = restored.await.unwrap();
        let mut db = storage.open("c", "x").unwrap();
        db.exec("CREATE TABLE t(v)", &[]).unwrap();
        db.start_capture().unwrap();
        let all = db.snapshot().unwrap();
        let first = replica.ship_snapshot(&all, SnapshotKind::First);
        assert!(first.await.unwrap());
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        let changes = db.take_changes().unwrap().unwrap();
        replica.ship(&changes).await.unwrap();
        drop((db, replica));
        assert_eq!(hold.release().await, LeaseReturn::Released);
    }

    /// The end of a conversion: the app takes nothing in the clear any more.
    async fn ends(&self) {
        let to = line(0, 0, Use::SealedOnly);
        self.moves(line(0, 0, Use::Sealed), to).await;
    }

    async fn moves(&self, from: Current, to: Current) {
        let secrets = std::slice::from_ref(&self.secret);
        self.keys.advance(secrets, from, to).await.unwrap();
        self.node
            .sealing()
            .read_again(self.node.lease_epoch())
            .await;
    }

    fn at(&self, key: &str) -> StorePath {
        StorePath::from(format!("{}/{key}", self.node.history_key(&self.x)))
    }

    fn segment(&self, generation: u64, txid: u64) -> StorePath {
        self.at(&segment_key(&Segment {
            id: SegmentId { generation, txid },
            parent_generation: self.generation,
        }))
    }

    fn snapshot(&self, txid: u64) -> StorePath {
        let generation = self.generation;
        self.at(&snapshot_key(SegmentId { generation, txid }))
    }

    /// An object in the clear, as one that landed late, or from somebody else.
    async fn lands(&self, at: &StorePath) {
        let body = b"LTX1 and more".to_vec();
        self.store.put(at, body.into()).await.unwrap();
    }

    /// The next hold's restore, into an empty directory: the head, and the rows.
    async fn opens(&self) -> Result<(u64, usize), ReplicaError> {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage_in(dir.path());
        let hold = LeaseHold::acquire(&self.node, &self.x).await.unwrap();
        let generation = hold.generation().unwrap();
        let path = storage.db_path("c", "x");
        let restored =
            Replica::restore(&self.node, &self.x, hold.view(), generation, path, 1 << 30);
        let restored = restored.await;
        let result = match restored {
            Ok(replica) => {
                let mut db = storage.open("c", "x").unwrap();
                let rows = db.query("SELECT v FROM t", &[]).unwrap().values.len();
                Ok((replica.head().txid, rows))
            }
            Err(e) => Err(e),
        };
        assert_eq!(hold.release().await, LeaseReturn::Released);
        result
    }

    async fn stays_closed(&self, because: &str, object: &StorePath) {
        let before = left_out(&self.node);
        let Err(ReplicaError::Restore(why)) = self.opens().await else {
            panic!("it opened, or for another reason did not");
        };
        for part in ["stays closed", "copy each", because, object.as_ref()] {
            assert!(why.contains(part), "{part}: {why}");
        }
        self.store.head(object).await.unwrap();
        assert_eq!(left_out(&self.node), before);
    }
}

fn left_out(node: &Cluster) -> u64 {
    let labels = node.sealing().labels();
    let counter = crate::metrics::METRICS.left_out.get_in(labels, &[]);
    counter.load(Ordering::Relaxed)
}

/// After a clean hand-over, whatever lies past the recorded head was acknowledged to
/// nobody: it is left out, counted, and stays where it is. The next hold goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_object_past_a_recorded_head_is_left_out() {
    let app = App::new(true).await;
    app.ends().await;
    assert_eq!(app.opens().await.unwrap(), (2, 1));
    assert_eq!(left_out(&app.node), 0);
    let late = app.segment(app.generation, 3);
    app.lands(&late).await;
    assert_eq!(app.opens().await.unwrap(), (2, 1));
    assert_eq!(left_out(&app.node), 1);
    app.store.head(&late).await.unwrap();
}

/// One that nobody would have read, since no plan can be made with it: a segment whose
/// parent never landed, or one of a hold in between that hides the recorded head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_that_spoils_the_plan_is_left_out() {
    let app = App::new(true).await;
    app.ends().await;
    // Holds that only read: each records the same head as its own.
    for _ in 0..3 {
        app.opens().await.unwrap();
    }
    let alone = app.segment(app.generation, 4);
    let between = app.segment(app.generation + 1, 1);
    for (n, late) in [alone, between].iter().enumerate() {
        app.lands(late).await;
        let started = std::time::Instant::now();
        assert_eq!(app.opens().await.unwrap(), (2, 1), "{late}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "nothing to wait for"
        );
        assert_eq!(left_out(&app.node), n as u64 + 1, "{late}");
        app.store.delete(late).await.unwrap();
    }
}

/// ADR 0068, in an encrypted app: what the ownership record leaves out needs no key, and
/// is no reason to stay closed. The last hold crashed, so what lies past the recorded head
/// might be its own; but this one is of a hold below the stamp, not of the history that
/// the stamp took. It is left out before any object is looked at.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_record_leaves_out_is_not_looked_at() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::Completeness;
    use wasmkeep_cluster::upgrade::{HISTORY_BY_RECORD_RELEASE, this_minor};
    let release = HISTORY_BY_RECORD_RELEASE;
    let before = format!("{}.0", release.previous().unwrap());
    let since = format!("{}.0", this_minor().unwrap().max(release));
    for (version, open) in [(before, false), (since, true)] {
        let app = App::of_version(true, Some(version)).await;
        app.ends().await;
        // Two holds that only read: the first one's stamp is above the hold that wrote.
        for _ in 0..2 {
            app.opens().await.unwrap();
        }
        let key = app.node.location(&app.node.owner_key(&app.x));
        let body = app.store.get(&key).await.unwrap().bytes().await.unwrap();
        let mut crashed = OwnerRecord::decode(&body).unwrap();
        let recorded = crashed.recorded.as_mut().unwrap();
        assert!(recorded.set_at > app.generation);
        recorded.completeness = Completeness::LowerBound;
        let body = crashed.encode();
        app.store.put(&key, body.into()).await.unwrap();
        let late = app.segment(app.generation, 3);
        app.lands(&late).await;
        let by_record = |node: &Cluster| {
            let labels = node.sealing().labels();
            let counter = crate::metrics::METRICS.late_objects.get_in(labels, &[]);
            counter.load(Ordering::Relaxed)
        };
        if open {
            assert_eq!(app.opens().await.unwrap(), (2, 1));
            assert_eq!((left_out(&app.node), by_record(&app.node)), (0, 1));
        } else {
            app.stays_closed("did not record where", &late).await;
            assert_eq!(by_record(&app.node), 0);
        }
        app.store.head(&late).await.unwrap();
    }
}

/// The same under an older data key than the app takes, the actor's own bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_under_an_older_data_key_is_left_out_too() {
    let mut app = App::new(true).await;
    let old = app.segment(app.generation, 2);
    let old = app.store.get(&old).await.unwrap().bytes().await.unwrap();
    // All of it again under the next key, and nothing of before.
    let secrets = std::slice::from_ref(&app.secret);
    app.keys.rotate(secrets, 0).await.unwrap();
    let epoch = app.node.lease_epoch();
    app.node.sealing().read_again(epoch).await;
    for key in [app.snapshot(1), app.segment(app.generation, 2)] {
        app.store.delete(&key).await.unwrap();
    }
    app.x = wasmkeep_runtime::ActorAddress::new("t", "c", "y").unwrap();
    app.writes().await;
    app.moves(line(1, 0, Use::Sealed), line(1, 1, Use::Sealed))
        .await;
    let late = app.segment(app.generation, 3);
    app.store.put(&late, old.into()).await.unwrap();
    assert_eq!(app.opens().await.unwrap(), (2, 1));
    assert_eq!(left_out(&app.node), 1);
}

/// The object at the recorded head is what the app takes no more: it was acknowledged,
/// so nothing opens without it, and nothing waits for a listing either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_stays_closed_without_its_recorded_head() {
    let app = App::new(true).await;
    app.ends().await;
    let head = app.segment(app.generation, 2);
    app.lands(&head).await;
    let started = std::time::Instant::now();
    app.stays_closed("recorded end of the acknowledged writes", &head)
        .await;
    assert!(started.elapsed() < Duration::from_secs(5));
    // Once it is back as it was, the actor is too: nothing was given up.
    app.store.delete(&head).await.unwrap();
}

/// Without a recorded end of the acknowledged writes, the last object may be one of them.
/// A stray one that others lie past, or that stands beside a whole chain, may not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_object_of_a_history_without_a_recorded_end_is_needed() {
    let app = App::new(false).await;
    app.ends().await;
    let beside = app.snapshot(2);
    app.lands(&beside).await;
    assert_eq!(app.opens().await.unwrap(), (2, 1));
    assert_eq!(left_out(&app.node), 1);
    let last = app.segment(app.generation, 3);
    app.lands(&last).await;
    app.stays_closed("did not record where", &last).await;
    // As the text says.
    app.store.delete(&last).await.unwrap();
    assert_eq!(app.opens().await.unwrap(), (2, 1));
}

/// A listing that is behind, beside an object that is in nobody's way: later, not damage.
/// It opens once the head is listed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_that_is_not_listed_yet_is_waited_for_beside_one() {
    let app = App::new(true).await;
    app.ends().await;
    let head = app.segment(app.generation, 2);
    let good = app.store.get(&head).await.unwrap().bytes().await.unwrap();
    for stray in [app.snapshot(2), app.segment(app.generation, 3)] {
        app.store.delete(&head).await.unwrap();
        app.lands(&stray).await;
        let behind = app.opens().await;
        let Err(ReplicaError::Visibility(why)) = behind else {
            panic!("{stray}: {behind:?}");
        };
        assert!(why.contains(stray.as_ref()), "{why}");
        app.store.put(&head, good.clone().into()).await.unwrap();
        // The node waits a little before it tries such an actor again.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(app.opens().await.unwrap(), (2, 1), "{stray}");
        app.store.delete(&stray).await.unwrap();
    }
}

/// A gap that every listing shows is one, with a recorded head too: not "later" for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gap_that_stays_is_damage() {
    let app = App::new(true).await;
    app.ends().await;
    let first = app.snapshot(1);
    app.lands(&first).await;
    app.stays_closed("missing", &first).await;
}

/// The rest has a gap where it was, or is nothing: closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rest_must_be_whole() {
    let app = App::new(false).await;
    app.ends().await;
    let first = app.snapshot(1);
    app.lands(&first).await;
    app.stays_closed("missing", &first).await;
    let only = app.segment(app.generation, 2);
    app.store.delete(&only).await.unwrap();
    app.stays_closed("nothing else", &first).await;
}

/// How a hold ended decides, not that there is a recorded head: after a crash it is the
/// one of before.
#[test]
fn only_a_complete_record_says_that_the_last_object_is_not_needed() {
    use super::super::restore::Without;
    use wasmkeep_cluster::local_heads::Requirement;
    use wasmkeep_cluster::recorded_head::{Completeness, Position};
    use wasmkeep_cluster::replication::Plan;
    let id = |generation, txid| SegmentId { generation, txid };
    let floor = |completeness| Requirement {
        in_bucket: None,
        head: Position::Known {
            generation: 1,
            txid: 2,
            checksum: 7,
        },
        set_at: 1,
        completeness,
    };
    let plan = Plan {
        snapshot: Some(id(1, 1)),
        segments: vec![id(1, 2)],
    };
    let without = |generation, txid| {
        let segment = Segment {
            id: id(generation, txid),
            parent_generation: 1,
        };
        Without::of(segment_key(&segment))
    };
    let (complete, crashed) = (
        floor(Completeness::Complete),
        floor(Completeness::LowerBound),
    );
    for (left, floor, needed) in [
        (without(1, 3), Some(&complete), false),
        (without(1, 3), Some(&crashed), true),
        // Of a later hold, whatever its transaction.
        (without(2, 1), Some(&crashed), true),
        (without(2, 1), None, true),
        (without(1, 3), None, true),
        (without(1, 1), Some(&crashed), false),
        (without(1, 1), None, false),
    ] {
        let why = left.may_be_needed(&plan, floor);
        assert_eq!(why.is_some(), needed, "{floor:?}: {why:?}");
    }
    let nothing = without(1, 3).may_be_needed(&Plan::default(), Some(&complete));
    assert!(nothing.is_some());
}

/// What the plan is made from changes, after some listings that showed no gap: a gap is one
/// once the ten after that show it, not one more, and never for want of the ones before.
#[test]
fn the_listings_count_anew_once_something_is_left_out() {
    let ten = |listings: &mut Listings| {
        let mut seen = 0;
        loop {
            listings.saw(true);
            seen += 1;
            if listings.pause().is_none() {
                return seen;
            }
            listings.attempt += 1;
        }
    };
    let mut listings = Listings::NONE;
    assert_eq!(ten(&mut listings), 10);
    for missing in [false, true] {
        listings.saw(missing);
        assert_eq!(listings.all_missing, missing);
        listings = Listings::NONE;
        assert_eq!((ten(&mut listings), listings.all_missing), (10, true));
    }
}
