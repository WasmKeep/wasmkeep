//! The start of an actor (`tenure::activate`, with what a node does of it, [`Starting`])
//! against a copy of what it was: both on a real `ActorState` and one script of its bucket.
//! The same requests in the same order, and the same end: the answer, the hold, and where the
//! database is.
//!
//! Not here: the wait after an operator restore, which refuses an event as the other failures
//! before the anchor do. And what the caller does once an anchor failed did not move.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutOptions, PutPayload};
use wasmkeep_cluster::app_format::{self, floor};
use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::incarnation::LIFE_KEY;
use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::{Position, RecordedHead};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::tenure;
use wasmkeep_storage::{Storage, StorageConfig};

use super::activating::Starting;
use super::batched_state_tests::state;
use super::*;
use crate::cluster::{ClusterConfig, LeaseView};

/// `ActorState::prepare` from the open database to the actor's own code, and
/// `ActorState::anchor`, as they were, but for what they logged.
async fn before(actor: &mut ActorState, db: ResidentDb) -> Result<(ResidentDb, String), String> {
    let mut db = actor.start_replication(db).await?;
    if let Err(e) = actor.count_put_back(&mut db).await {
        actor.db = Some(db);
        return Err(e);
    }
    let blobs = actor.blobs();
    let incarnation = match actor.blob_incarnation(&mut db, blobs.as_deref()).await {
        Ok(incarnation) => incarnation,
        Err(e) => {
            actor.db = Some(db);
            return Err(e);
        }
    };
    if let Err(e) = actor.learn_incarnation(&mut db) {
        actor.db = Some(db);
        return Err(e);
    }
    match actor.wait_after_restore(&mut db) {
        Ok(None) => {}
        Ok(Some(left)) => {
            actor.db = Some(db);
            actor.waiting = Some(left);
            return Err(super::restore_wait::why(left));
        }
        Err(e) => {
            actor.db = Some(db);
            return Err(e);
        }
    }
    if let Err(why) = anchor_before(actor).await {
        drop(db);
        return Err(format!("activation not anchored: {why}; retry"));
    }
    Ok((db, incarnation))
}

async fn anchor_before(actor: &mut ActorState) -> Result<(), String> {
    let (Some(cluster), Some(slot)) = (actor.cluster.clone(), actor.replica().cloned()) else {
        return Ok(());
    };
    let (lease, waits) = slot.lock().await.unanchored();
    if !waits {
        lease.activated();
        return Ok(());
    }
    let anchored = cluster.anchor_hold(&actor.address, &lease).await;
    if anchored.is_ok() {
        lease.activated();
    }
    anchored
}

/// As the caller has it now.
async fn now(actor: &mut ActorState, db: ResidentDb) -> Result<(ResidentDb, String), String> {
    let mut starting = Starting::new(actor, db);
    match tenure::activate(&mut starting).await {
        Ok(activated) => {
            let (db, _, incarnation) = starting.started(activated).unwrap();
            Ok((db, incarnation))
        }
        Err(tenure::NotActivated::Failed(e)) => Err(e),
        Err(tenure::NotActivated::NotAnchored(why)) => {
            drop(starting.not_started());
            Err(format!("activation not anchored: {why}; retry"))
        }
    }
}

/// What becomes of one request of a start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// It does nothing, and says so.
    Fails,
    /// It is done, and its answer is lost.
    AnswerLost,
    /// The start is given up while it is on its way: it does nothing.
    CutBefore,
    /// The same, and it lands.
    CutAfter,
    /// The hold ends as it is sent.
    HoldEnds,
    /// Another node took the actor just before it.
    Rival,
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
    /// Of the request with this number.
    fate: Option<(usize, Fate)>,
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
    cut: tokio::sync::Notify,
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

fn is_record(at: &StorePath) -> bool {
    at.as_ref().contains("owners/")
}

/// What a record says, without what is random in it.
fn said(body: &[u8]) -> String {
    let Some(record) = OwnerRecord::decode(body) else {
        return "no record".into();
    };
    let holder = record.holder.as_ref().map(|(node, _)| node.as_str());
    let head = record.recorded.map(|r| (at(r.head), r.set_at));
    format!("{holder:?} {} {head:?}", record.generation)
}

fn at(position: Position) -> String {
    match position {
        Position::Known {
            generation, txid, ..
        } => format!("{generation}-{txid}"),
        other => format!("{other:?}"),
    }
}

impl Bucket {
    /// Writes a request down, and says what becomes of it.
    fn asked(&self, what: &str, key: &StorePath, body: Option<&[u8]>) -> Option<Fate> {
        let mut watched = self.watched.lock().unwrap();
        let of = |(name, _): &(&String, &mut Watched)| {
            key.parts().any(|part| part.as_ref() == name.as_str())
        };
        let (name, start) = watched.iter_mut().find(of)?;
        let ran = {
            let cell = start.view.cell.lock().unwrap();
            cell.as_ref().map(|hold| hold.head.by_record.activated)
        };
        let said = body.filter(|_| is_record(key)).map(said);
        let line = format!("{what} {key} {said:?}, ran: {ran:?}").replace(name.as_str(), "NAME");
        start.log.push(line);
        let fate = start.script.fate.filter(|(n, _)| *n == start.log.len());
        let fate = fate.map(|(_, fate)| fate);
        if fate == Some(Fate::HoldEnds) {
            hold_cell::end(&start.view.cell);
        }
        fate
    }

    fn watch(&self, name: &str, start: Watched) {
        self.watched.lock().unwrap().insert(name.to_owned(), start);
    }

    async fn cut_here(&self) -> ! {
        self.cut.notify_waiters();
        std::future::pending().await
    }
}

fn no_answer() -> object_store::Error {
    object_store::Error::Generic {
        store: "Bucket",
        source: "no answer".into(),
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
        let body: bytes::Bytes = payload.clone().into();
        let fate = self.asked("PUT", location, Some(&body));
        match fate {
            Some(Fate::Fails) => return Err(no_answer()),
            Some(Fate::CutBefore) => self.cut_here().await,
            Some(Fate::Rival) if is_record(location) => {
                let rival = OwnerRecord {
                    holder: Some(("rival".into(), "i".into())),
                    generation: 9,
                    recorded: Some(RecordedHead::UNKNOWN),
                };
                let put = self.inner.put(location, rival.encode().into());
                put.await?;
            }
            _ => {}
        }
        let answer = self.inner.put_opts(location, payload, opts).await;
        match fate {
            Some(Fate::AnswerLost) => Err(no_answer()),
            Some(Fate::CutAfter) => self.cut_here().await,
            _ => answer,
        }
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
        let fate = self.asked("GET", location, None);
        match fate {
            Some(Fate::Fails | Fate::AnswerLost) => Err(no_answer()),
            Some(Fate::CutBefore | Fate::CutAfter) => self.cut_here().await,
            _ => self.inner.get_opts(location, options).await,
        }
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

    /// One start, and everything that is to be seen of it.
    async fn start(&self, name: String, script: Script, old: bool) -> Vec<String> {
        let address = ActorAddress::new("t", "c", &name).unwrap();
        self.prepare(&address, script).await;
        let bucket = Arc::clone(&self.bucket);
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
                let cut = async {
                    let met = |all: &HashMap<String, Watched>| {
                        script.fate.is_some_and(|(n, fate)| {
                            matches!(fate, Fate::CutBefore | Fate::CutAfter)
                                && all[&name].log.len() >= n
                        })
                    };
                    loop {
                        // Woken for whichever start is to be given up.
                        let woken = bucket.cut.notified();
                        tokio::pin!(woken);
                        woken.as_mut().enable();
                        woken.await;
                        if met(&bucket.watched.lock().unwrap()) {
                            return;
                        }
                    }
                };
                let starting = async {
                    if old {
                        before(s, db).await
                    } else {
                        now(s, db).await
                    }
                };
                let end = tokio::select! {
                    end = starting => match end {
                        Ok((_, incarnation)) => format!("runs, files named: {}", !incarnation.is_empty()),
                        Err(why) => format!("fails: {why}"),
                    },
                    () = cut => "given up".into(),
                };
                let mut seen = bucket.watched.lock().unwrap().remove(&name).unwrap().log;
                seen.push(end.replace(&name, "NAME"));
                let cell = hold.cell.lock().unwrap().clone().map(|hold| {
                    let head = hold.head;
                    format!(
                        "{} at {:?}, ran {}, anchored {}, unconfirmed {}, writes {:?}",
                        hold.generation,
                        head.acknowledged.map(at),
                        head.by_record.activated,
                        head.anchored,
                        head.by_record.unconfirmed,
                        head.peers.rewrite.map(|w| (at(w.head), w.anchors, w.sent)),
                    )
                });
                seen.push(format!("hold: {cell:?}"));
                seen.push(format!(
                    "its database is with the actor: {}, held: {}, waits: {:?}",
                    s.db.is_some(),
                    s.held.is_some(),
                    s.waiting
                ));
                s.db = None;
                s.drop_hold(Dropped::Failure);
                seen
            })
        });
        let seen = started.await.unwrap();
        self.mailboxes.hibernate(&address);
        seen
    }
}

fn scripts() -> Vec<Script> {
    let fates = [
        Fate::Fails,
        Fate::AnswerLost,
        Fate::CutBefore,
        Fate::CutAfter,
        Fate::HoldEnds,
        Fate::Rival,
    ];
    let met = (1..=3).flat_map(|n| fates.map(|fate| Some((n, fate))));
    let met: Vec<_> = std::iter::once(None).chain(met).collect();
    let mut all = Vec::new();
    for (history, lost) in [(false, false), (false, true), (true, false), (true, true)] {
        for unknown in [Unknown::Nothing, Unknown::Files, Unknown::Life] {
            // How many requests such a start has, sent again or read back too.
            let asks = match (history, lost, unknown) {
                (true, false, _) | (true, true, Unknown::Files | Unknown::Life) => 0,
                (false, _, Unknown::Files | Unknown::Life) => 1,
                (_, _, Unknown::Nothing) => 3,
            };
            for &fate in met.iter().filter(|m| m.is_none_or(|(n, _)| n <= asks)) {
                all.push(Script {
                    history,
                    lost,
                    unknown,
                    fate,
                });
            }
        }
    }
    all
}

/// Each start of an actor, with and without a history, whose hold has to anchor or not, whose
/// database can be read or not, and with each of its requests answered, lost, or given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_actor_starts_as_it_did() {
    let (_dir, node) = node().await;
    let node = &node;
    let runs = scripts()
        .into_iter()
        .enumerate()
        .map(|(n, script)| async move {
            let old = node.start(format!("x{n}-old"), script, true).await;
            let new = node.start(format!("x{n}-new"), script, false).await;
            assert_eq!(old, new, "{script:?}");
            (script, new)
        });
    let all: Vec<_> = futures_util::stream::iter(runs)
        .buffer_unordered(8)
        .collect()
        .await;
    let mut reached = BTreeMap::<&str, u64>::new();
    for (script, seen) in &all {
        let has = |what: &str| seen.iter().any(|line| line.contains(what));
        let snapshot = has("/snapshot/");
        let record = seen
            .iter()
            .any(|l| l.starts_with("PUT") && l.contains("/owners/"));
        for (what, is) in [
            ("runs", has("runs, ")),
            ("runs anchored", has("runs, ") && record),
            ("anchored after its first snapshot", record && snapshot),
            ("not anchored", has("activation not anchored")),
            (
                "kept for what could not be read",
                script.unknown != Unknown::Nothing && has("with the actor: true"),
            ),
            ("failed at its first snapshot", has("fails: replication")),
            ("given up at its first snapshot", has("given up") && !record),
            ("given up at its anchor", has("given up") && record),
        ] {
            *reached.entry(what).or_default() += u64::from(is);
        }
    }
    eprintln!("{} starts: {reached:?}", all.len());
    for (what, times) in reached {
        assert!(times >= 2, "{what}: {times}");
    }
}
