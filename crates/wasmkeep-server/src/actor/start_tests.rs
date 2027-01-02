//! The start of an actor (`tenure::activate`, with what a node does of it, [`Starting`]) on a
//! real `ActorState`: what it asks of the bucket and in which order, and what is left where if
//! it fails. The first snapshot is in the bucket before anything is read of the database, that
//! is known before the ownership record is written, and only then the hold says that it ran the
//! actor.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test code

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutOptions, PutPayload};
use wasmkeep_cluster::app_format::{self, floor};
use wasmkeep_cluster::incarnation::LIFE_KEY;
use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::RecordedHead;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::tenure;
use wasmkeep_storage::{Storage, StorageConfig};

use super::activating::Starting;
use super::batched_state_tests::state;
use super::*;
use crate::cluster::{ClusterConfig, LeaseView};

/// As `ActorState::prepare` does it.
async fn starts(actor: &mut ActorState, db: ResidentDb) -> &'static str {
    let mut starting = Starting::new(actor, db);
    match tenure::activate(&mut starting).await {
        Ok(activated) => {
            assert!(starting.started(activated).is_some());
            "runs"
        }
        Err(tenure::NotActivated::Failed(_)) => "fails",
        Err(tenure::NotActivated::NotAnchored(_)) => "not anchored",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unknown {
    Nothing,
    /// Where the actor's files are.
    Files,
    /// Its incarnation.
    Life,
}

#[derive(Debug, Clone, Copy)]
struct Script {
    /// The bucket has a history of the actor.
    history: bool,
    /// A hold before this one was lost.
    lost: bool,
    /// What the actor's database does not say so that it can be read.
    unknown: Unknown,
    /// From the request with this number on, each does nothing and says so.
    fails: Option<usize>,
}

/// One start under way: what it asked for, and what it is to meet.
struct Watched {
    script: Script,
    view: LeaseView,
    log: Vec<String>,
}

/// A bucket that writes down the requests of each actor whose start is watched, by its name.
#[derive(Default)]
struct Bucket {
    inner: InMemory,
    watched: Mutex<HashMap<String, Watched>>,
}

impl std::fmt::Debug for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Bucket")
    }
}

impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Bucket")
    }
}

impl Bucket {
    /// Writes a request down, and says whether it fails.
    fn asked(&self, what: &str, key: &StorePath) -> object_store::Result<()> {
        let mut watched = self.watched.lock().unwrap();
        let of = |(name, _): &(&String, &mut Watched)| {
            key.parts().any(|part| part.as_ref() == name.as_str())
        };
        let Some((_, start)) = watched.iter_mut().find(of) else {
            return Ok(());
        };
        let ran = ran(&start.view);
        let key = key.as_ref();
        let of = ["/owners/", "/snapshot/"]
            .into_iter()
            .find(|of| key.contains(of));
        let of = of.map_or(key, |of| of.trim_matches('/'));
        let line = format!("{what} {of}{}", if ran { " once it ran" } else { "" });
        start.log.push(line);
        if start.script.fails.is_some_and(|n| start.log.len() >= n) {
            return Err(object_store::Error::Generic {
                store: "Bucket",
                source: "no answer".into(),
            });
        }
        Ok(())
    }

    fn watch(&self, name: &str, start: Watched) {
        self.watched.lock().unwrap().insert(name.to_owned(), start);
    }
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.asked("PUT", location)?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.asked("GET", location)?;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A node of an app that goes by its ownership records.
#[derive(Clone)]
struct Node {
    bucket: Arc<Bucket>,
    cluster: Arc<Cluster>,
    mailboxes: Mailboxes<ActorState>,
}

async fn node() -> (tempfile::TempDir, Node) {
    let bucket = Arc::new(Bucket::default());
    let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    let root = StateRoot::new("", "t", "default");
    for (key, body) in [
        (app_format::key_of(&root), app_format::ENABLED_BODY.to_vec()),
        (floor::key_of(&root), floor::encode(release)),
    ] {
        let key = StorePath::from(key);
        bucket.inner.put(&key, body.into()).await.unwrap();
    }
    let store = Arc::clone(&bucket) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a-starts", store);
    config.version = Some(format!("{release}.0"));
    config.heartbeat = Duration::from_millis(100);
    // A machine that stands still for a while ends no hold here.
    config.lease = LeaseConfig::new(6_000, 200, 200, 100).unwrap();
    let cluster = Cluster::new(&config, &root).unwrap();
    cluster.identity().await.unwrap();
    while !cluster.node_lease_valid() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(StorageConfig::new(dir.path()), crate::state_dir(&root));
    let made_with = Arc::clone(&cluster);
    let mailboxes = Mailboxes::new_with_residency(
        wasmkeep_runtime::MailboxConfig::default(),
        move |address: ActorAddress, residency| {
            let (storage, cluster) = (storage.clone(), Arc::clone(&made_with));
            async move {
                Ok::<_, wasmkeep_runtime::BoxError>(state(address, residency, storage, cluster))
            }
        },
    );
    let node = Node {
        bucket,
        cluster,
        mailboxes,
    };
    (dir, node)
}

fn open(s: &ActorState) -> ResidentDb {
    let db = s.storage.open(s.address.class(), s.address.name()).unwrap();
    s.residency.retain(db)
}

fn view(s: &ActorState) -> Option<LeaseView> {
    s.held.as_ref().map(|held| held.lease().view())
}

/// Whether the hold says that it ran the actor. Not one that ended.
fn ran(view: &LeaseView) -> bool {
    let cell = view.cell.lock().unwrap();
    cell.as_ref()
        .is_some_and(|hold| hold.head.by_record.activated)
}

impl Node {
    /// What the bucket has of the actor before the start.
    async fn prepare(&self, address: &ActorAddress, script: Script) {
        let key = self.cluster.location(&self.cluster.owner_key(address));
        if script.history {
            let made = self.mailboxes.submit(address, |s: &mut ActorState| {
                Box::pin(async move {
                    s.ensure_owner().await.unwrap();
                    let db = open(s);
                    let db = s.start_replication(db).await.unwrap();
                    view(s).unwrap().activated();
                    s.db = Some(db);
                })
            });
            made.await.unwrap();
            self.mailboxes.hibernate(address);
            let released = async {
                loop {
                    let body = self.bucket.inner.get(&key).await.unwrap();
                    let body = body.bytes().await.unwrap();
                    let record = OwnerRecord::decode(&body).unwrap();
                    if record.holder.is_none() {
                        return record;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            let released = tokio::time::timeout(Duration::from_secs(20), released);
            let mut record = released.await.expect("never released");
            if script.lost {
                record.generation += 1;
                let put = self.bucket.inner.put(&key, record.encode().into());
                put.await.unwrap();
            }
        } else if script.lost {
            let record = OwnerRecord {
                holder: None,
                generation: 1,
                recorded: Some(RecordedHead::UNKNOWN),
            };
            let put = self.bucket.inner.put(&key, record.encode().into());
            put.await.unwrap();
        }
    }

    /// One start, and what is to be seen of it.
    async fn start(&self, name: &str, script: Script) -> String {
        let address = ActorAddress::new("t", "c", name).unwrap();
        self.prepare(&address, script).await;
        let (bucket, name) = (Arc::clone(&self.bucket), name.to_owned());
        let started = self.mailboxes.submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                s.ensure_owner().await.unwrap();
                let mut db = open(s);
                match script.unknown {
                    Unknown::Nothing => {}
                    Unknown::Files => db.set_meta(BLOB_INCARNATION_KEY, "none").unwrap(),
                    Unknown::Life => db.set_meta(LIFE_KEY, "none").unwrap(),
                }
                let hold = view(s).unwrap();
                let watched = Watched {
                    script,
                    view: hold.clone(),
                    log: Vec::new(),
                };
                bucket.watch(&name, watched);
                let end = starts(s, db).await;
                let mut seen = bucket.watched.lock().unwrap().remove(&name).unwrap().log;
                seen.push(end.into());
                if ran(&hold) {
                    seen.push("ran".into());
                }
                if s.db.is_some() {
                    seen.push("keeps its database".into());
                }
                if s.activation_interrupted {
                    seen.push("told to come back".into());
                }
                s.db = None;
                s.drop_hold(Dropped::Failure);
                seen.join(", ")
            })
        });
        let seen = started.await.unwrap();
        self.mailboxes.hibernate(&address);
        seen
    }
}

/// With and without a history, after a hold that was lost or not, with a database that says
/// where the actor's files are and which incarnation it is, or not, and with a bucket that
/// fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_runs_once_its_history_is_there_known_and_anchored() {
    use Unknown::{Files, Life, Nothing};
    let (_dir, node) = node().await;
    let (new, kept) = (false, true);
    for (n, (history, lost, unknown, fails, expected)) in [
        (new, false, Nothing, None, "PUT snapshot, runs, ran"),
        (
            new,
            true,
            Nothing,
            None,
            "PUT snapshot, PUT owners, runs, ran",
        ),
        (kept, false, Nothing, None, "runs, ran"),
        (kept, true, Nothing, None, "PUT owners, runs, ran"),
        (
            new,
            true,
            Files,
            None,
            "PUT snapshot, fails, keeps its database",
        ),
        (
            new,
            true,
            Life,
            None,
            "PUT snapshot, fails, keeps its database",
        ),
        (kept, true, Files, None, "fails, keeps its database"),
        (kept, true, Life, None, "fails, keeps its database"),
        (
            new,
            true,
            Nothing,
            Some(1),
            "PUT snapshot, PUT snapshot, PUT snapshot, fails, told to come back",
        ),
        (
            new,
            true,
            Nothing,
            Some(2),
            "PUT snapshot, PUT owners, GET owners, PUT owners, GET owners, not anchored",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let script = Script {
            history,
            lost,
            unknown,
            fails,
        };
        let seen = node.start(&format!("x{n}"), script).await;
        assert_eq!(seen, expected, "{script:?}");
    }
}
