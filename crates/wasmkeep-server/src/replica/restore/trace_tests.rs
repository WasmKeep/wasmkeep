//! A restore by `wasmkeep_cluster::tenure` against a copy of what it was here ([`old`]), both
//! on one script of a bucket, of a local file and of a hold, under a held clock: the same
//! requests at the same times, the same outcome, and the hold and the files left the same.
#![allow(clippy::unwrap_used, clippy::expect_used)] // test code

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt as _};
use object_store::memory::InMemory;
use tokio::time::Instant;
use wasmkeep_cluster::hold_cell::HoldHead;
use wasmkeep_cluster::recorded_head::{Completeness, NodeName, StoreId, Tail};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::{Storage, StorageConfig};

use super::*;
use crate::ClusterConfig;
use crate::cluster::sealing::SealingConfig;
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, StateKeys, Use};

mod old;

/// The hold that restores.
const GENERATION: u64 = 5;

/// A number that depends on all of `of`.
fn mix(of: [u64; 3]) -> u64 {
    of.iter().fold(0x9e37_79b9_7f4a_7c15, |z, n| {
        let z = (z ^ n).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (z ^ (z >> 29)).wrapping_mul(0x94d0_49bb_1331_11eb) ^ (z >> 31)
    })
}

fn of_text(text: &str) -> u64 {
    text.bytes().fold(7, |n, byte| mix([n, u64::from(byte), 0]))
}

/// A bucket that lists each object of an actor's history from its own time on, and answers
/// as `seed` says, written down with its time.
#[derive(Debug)]
struct Scripted {
    inner: Arc<InMemory>,
    seed: u64,
    /// It takes long to list.
    slow: bool,
    /// Its second and third listing do not show the last hold's objects, which the first did.
    forgets: bool,
    began: Instant,
    /// Nothing is slow or fails, and nothing is written down, until it is.
    on: AtomicBool,
    /// How often each request was made.
    asked: Mutex<HashMap<String, u64>>,
    /// When an object is listed first; at once if it is not here.
    listed_from: HashMap<StorePath, Duration>,
    log: Mutex<Vec<(u64, String)>>,
}

impl std::fmt::Display for Scripted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scripted")
    }
}

fn broken() -> object_store::Error {
    object_store::Error::Generic {
        store: "scripted",
        source: "connection reset".into(),
    }
}

impl Scripted {
    /// Writes `what` down, and gives what it meets: that depends on it and on how often it was
    /// asked, and not on what else is under way.
    fn asks(&self, what: String) -> impl Fn(u64) -> u64 + Send + 'static {
        let n = {
            let mut asked = self.asked.lock().unwrap();
            let n = asked.entry(what.clone()).or_default();
            *n += 1;
            *n
        };
        let of = [self.seed, of_text(&what), n * 8];
        let at = u64::try_from(self.began.elapsed().as_millis()).unwrap();
        self.log.lock().unwrap().push((at, format!("{what} {n}")));
        move |k| mix([of[0], of[1], of[2] + k])
    }

    /// Whether the request is answered, once it is time.
    async fn begin(&self, what: String) -> object_store::Result<()> {
        // The node probes the bucket on a task of its own, under a name drawn anew.
        if !self.on.load(Ordering::Relaxed) || what.contains(" probe/") {
            return Ok(());
        }
        let of = self.asks(what);
        tokio::time::sleep(Duration::from_millis(1 + of(1) % 40)).await;
        if of(2).is_multiple_of(40) {
            Err(broken())
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl ObjectStore for Scripted {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.begin(format!("PUT {location}")).await?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        _: &StorePath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        Err(broken())
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let kind = if options.head { "HEAD" } else { "GET" };
        self.begin(format!("{kind} {location} {:?}", options.range))
            .await?;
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
        if !self.on.load(Ordering::Relaxed) {
            return self.inner.list(prefix);
        }
        let what = format!("LIST {}", prefix.map_or("", |p| p.as_ref()));
        let of = self.asks(what.clone());
        let forgets = self.forgets && (2..=3).contains(&self.asked.lock().unwrap()[&what]);
        let least = if self.slow { 2_500 } else { 1 };
        let (inner, began) = (Arc::clone(&self.inner), self.began);
        let (prefix, listed_from) = (prefix.cloned(), self.listed_from.clone());
        let listed = async move {
            tokio::time::sleep(Duration::from_millis(least + of(1) % 40)).await;
            if of(2).is_multiple_of(40) {
                return vec![Err(broken())];
            }
            let mut listed: Vec<_> = inner.list(prefix.as_ref()).collect().await;
            let since = began.elapsed();
            listed.retain(|meta| {
                let of_the_last = |at: &StorePath| at.as_ref().contains("-0000000000000003");
                if forgets && meta.as_ref().is_ok_and(|m| of_the_last(&m.location)) {
                    return false;
                }
                let from = meta
                    .as_ref()
                    .ok()
                    .and_then(|m| listed_from.get(&m.location));
                from.is_none_or(|from| *from <= since)
            });
            listed
        };
        futures_util::stream::once(listed)
            .flat_map(futures_util::stream::iter)
            .boxed()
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

/// An app's state in the bucket, with one actor's history: three holds, a late upload of the
/// first, and two snapshots.
struct World {
    secret: Option<SecretsKey>,
    /// What is not of the history.
    beside: Vec<(StorePath, bytes::Bytes)>,
    history: Vec<(StorePath, bytes::Bytes)>,
    /// Where the actor was, and the files of a node that restored it there.
    states: Vec<(Position, BTreeMap<String, Vec<u8>>)>,
}

fn root() -> StateRoot {
    StateRoot::new("", "t", "traced")
}

fn actor() -> ActorAddress {
    ActorAddress::new("t", "c", "x").unwrap()
}

fn storage_in(dir: &std::path::Path) -> Storage {
    Storage::new(StorageConfig::new(dir), crate::state_dir(&root()))
}

/// The files of the actor below `dir`, by name.
fn files(dir: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
    let path = storage_in(dir).db_path("c", "x");
    let Ok(entries) = std::fs::read_dir(path.parent().unwrap()) else {
        return BTreeMap::new();
    };
    let files = entries.map(|entry| {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        (name, std::fs::read(entry.path()).unwrap())
    });
    files.collect()
}

async fn everything(store: &InMemory) -> Vec<(StorePath, bytes::Bytes)> {
    let listed: Vec<_> = store.list(None).collect().await;
    let mut all = Vec::new();
    for meta in listed {
        let at = meta.unwrap().location;
        let bytes = store.get(&at).await.unwrap().bytes().await.unwrap();
        all.push((at, bytes));
    }
    all
}

/// A node of the app over `store`, which knows how that is encrypted.
async fn node(store: Arc<dyn ObjectStore>, secret: Option<&SecretsKey>) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.app = "t/traced".into();
    if let Some(secret) = secret {
        config.sealing = SealingConfig {
            secrets: vec![secret.clone()],
            on: true,
            serves: true,
            reseals: false,
            ..SealingConfig::default()
        };
    }
    let node = Cluster::new(&config, &root()).unwrap();
    node.sealing().gate(node.lease_epoch()).await.unwrap();
    node
}

async fn opened(
    cluster: &Cluster,
    generation: u64,
    dir: &std::path::Path,
) -> (Replica, wasmkeep_storage::ActorDb) {
    let storage = storage_in(dir);
    let path = storage.db_path("c", "x");
    let lease = LeaseView::always_valid(generation);
    let address = actor();
    let replica = Replica::restore(cluster, &address, lease, generation, path, 1 << 30);
    let replica = replica.await.unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE IF NOT EXISTS t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    (replica, db)
}

const fn line(used: Use) -> Current {
    Current {
        number: 0,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_cluster::sealed_state::Turn {
            links: None,
            since: None,
        },
    }
}

/// `sealed`: the app is encrypted, and takes nothing in the clear any more, but some of that
/// is there.
async fn world(sealed: bool) -> World {
    let store = Arc::new(InMemory::new());
    let client: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
    let secret = sealed.then(|| SecretsKey::generate().unwrap());
    let secrets = secret.as_slice();
    let keys = StateKeys::new(Arc::clone(&client), "", "t", "traced");
    let keys = keys.with_floor().await;
    if sealed {
        keys.first(secrets).await.unwrap();
        let to = line(Use::Sealed);
        keys.advance(secrets, line(Use::Unused), to).await.unwrap();
    }
    let cluster = node(client, secret.as_ref()).await;
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut at = Vec::new();
    let write = async |(replica, db): &mut (Replica, wasmkeep_storage::ActorDb), n: u32| {
        db.exec(&format!("INSERT INTO t VALUES ({n})"), &[])
            .unwrap();
        let changes = db.take_changes().unwrap().unwrap();
        replica.ship(&changes).await.unwrap();
        replica.verified_head()
    };
    let mut first = opened(&cluster, 1, dirs[0].path()).await;
    let all = first.1.snapshot().unwrap();
    first
        .0
        .ship_snapshot(&all, SnapshotKind::First)
        .await
        .unwrap();
    at.push((first.0.verified_head(), everything(&store).await));
    for n in 0..2 {
        let head = write(&mut first, n).await;
        at.push((head, everything(&store).await));
    }
    let mut second = opened(&cluster, 2, dirs[1].path()).await;
    // It lands on what the second one restored without it.
    write(&mut first, 9).await;
    for n in 2..5 {
        let head = write(&mut second, n).await;
        at.push((head, everything(&store).await));
        if n == 3 {
            let all = second.1.snapshot().unwrap();
            let snapshot = second.0.ship_snapshot(&all, SnapshotKind::Periodic);
            assert!(snapshot.await.unwrap());
        }
    }
    let mut third = opened(&cluster, 3, dirs[2].path()).await;
    let all = third.1.snapshot().unwrap();
    assert!(
        third
            .0
            .ship_snapshot(&all, SnapshotKind::Periodic)
            .await
            .unwrap()
    );
    let head = write(&mut third, 5).await;
    at.push((head, everything(&store).await));
    drop((first, second, third));
    let prefix = format!("{}/", cluster.history_key(&actor()));
    let (address, mut states) = (actor(), Vec::new());
    for (head, there) in at {
        // A node that restored from what was there then.
        let past = Arc::new(InMemory::new());
        for (at, bytes) in there {
            past.put(&at, bytes.into()).await.unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let node = node(past, secret.as_ref()).await;
        let path = storage_in(dir.path()).db_path("c", "x");
        let lease = LeaseView::always_valid(4);
        let restored = Replica::restore(&node, &address, lease, 4, path, 1 << 30);
        assert_eq!(restored.await.unwrap().verified_head(), head);
        states.push((head, files(dir.path())));
    }
    if sealed {
        let to = line(Use::SealedOnly);
        keys.advance(secrets, line(Use::Sealed), to).await.unwrap();
        for (generation, txid) in [(2, 9), (3, 8), (1, 5), (4, 2)] {
            let id = SegmentId { generation, txid };
            let key = segment_key(&Segment {
                id,
                parent_generation: generation,
            });
            let at = StorePath::from(format!("{prefix}{key}"));
            let body = b"LTX1 and more".to_vec();
            store.put(&at, body.into()).await.unwrap();
        }
    }
    let all = everything(&store).await.into_iter();
    let (history, beside) = all.partition(|(at, _)| at.as_ref().starts_with(&prefix));
    World {
        secret,
        beside,
        history,
        states,
    }
}

/// What a restore did: its requests, how it ended and when, and what it left behind.
#[derive(Debug, PartialEq, Eq)]
struct Trace {
    requests: Vec<(u64, String)>,
    ended: (u64, String),
    hold: String,
    /// The local files by name, and a number that depends on all their bytes.
    files: BTreeMap<String, u64>,
    /// The next acquisition waits, and what for.
    waits: String,
    /// Objects counted as left out: taken no more, and not of the record's history.
    left_out: [u64; 2],
    /// The hold was over at the end.
    over: bool,
    /// What it went through ([`went_through`]).
    seen: Vec<&'static str>,
}

/// What no other field says by itself, for the floors of the test. `there`: where the local
/// file was, if there was one.
fn went_through(
    trace: &Trace,
    restored: Option<&Replica>,
    there: Option<Position>,
    head: &HoldHead,
    last: Position,
) -> Vec<&'static str> {
    let (at, end) = &trace.ended;
    let tenth = tenth(trace);
    // Whole objects of the history: a look at one reads a part.
    let read = trace
        .requests
        .iter()
        .any(|(_, r)| r.starts_with("GET ") && r.contains(".ltx None"));
    let not_listed = end.starts_with("Visibility");
    let known = |at: Option<Position>| at.filter(|at| matches!(at, Position::Known { .. }));
    let floor = head.inherited.map(|found| found.head);
    let damaged = end.contains("still after the discovery bound");
    let set_aside = trace.files.keys().any(|name| name.contains(".replaced"));
    let came_to = restored.map(Replica::verified_head);
    [
        ("damaged in all ten listings", damaged && tenth),
        ("not in ten listings", not_listed && tenth),
        // The last pause would have ended after it.
        ("deadline spent", not_listed && !tenth && *at >= 13_000),
        ("tail resolved", head.peers.tail_resolved),
        ("must anchor", restored.is_some_and(|r| r.must_anchor)),
        ("local file taken", known(came_to).is_some() && !read),
        ("replayed", known(came_to).is_some() && read),
        ("local file set aside", set_aside),
        (
            "local file over nothing",
            came_to == Some(Position::Empty) && there.is_some(),
        ),
        (
            "local file differs",
            end.contains("another checksum") && there == Some(last) && differs(there, floor),
        ),
    ]
    .into_iter()
    .filter_map(|(what, so)| so.then_some(what))
    .collect()
}

/// Whether it listed the history as often as it may.
fn tenth(trace: &Trace) -> bool {
    let lists = trace.requests.iter();
    lists.filter(|(_, r)| r.starts_with("LIST ")).count() >= 10
}

/// Whether both are at one place, with another checksum.
fn differs(a: Option<Position>, b: Option<Position>) -> bool {
    let place = |at| match at {
        Some(Position::Known {
            generation, txid, ..
        }) => Some((generation, txid)),
        _ => None,
    };
    a != b && place(a).is_some() && place(a) == place(b)
}

fn counted(cluster: &Cluster) -> [u64; 2] {
    let (labels, metrics) = (cluster.sealing().labels(), &crate::metrics::METRICS);
    [&metrics.left_out, &metrics.late_objects]
        .map(|counter| counter.get_in(labels, &[]).load(Ordering::Relaxed))
}

fn trace(world: &World, seed: u64, old: bool) -> Trace {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(traced(world, seed, old))
}

#[allow(clippy::too_many_lines)]
async fn traced(world: &World, seed: u64, old: bool) -> Trace {
    let of = |n: u64, what: u64| mix([seed, 1_000, what]) % n;
    // Three that little else comes to: a link of the history is never there, a bucket that
    // lists slowly never shows its end, or a listing is behind the one that a tail was
    // resolved by. Nothing else happens to these.
    let (damaged, behind) = (of(12, 30) == 0, of(12, 30) == 1);
    let forgets = of(12, 30) == 2;
    let quiet = damaged || behind || forgets;
    // Of the first, half end in the last pause before the tenth listing.
    let ends_late = damaged && of(2, 32) == 0;
    let link = segment_key(&Segment {
        id: SegmentId {
            generation: 2,
            txid: 5,
        },
        parent_generation: 2,
    });
    let inner = Arc::new(InMemory::new());
    for (at, bytes) in &world.beside {
        inner.put(at, bytes.clone().into()).await.unwrap();
    }
    // Some of the history, listed at once or later. A few have none of it.
    let mut listed_from = HashMap::new();
    let (none, whole, late) = (of(12, 1) == 0, of(3, 2) == 0, of(2, 3) == 0);
    for (n, (at, bytes)) in (100..).step_by(3).zip(&world.history) {
        let key = at.as_ref();
        let there = match (damaged, behind) {
            (true, _) => {
                !key.ends_with(&link) && (key.contains("/wal/") || key.contains("0001.ltx"))
            }
            (_, true) => key.contains("0001.ltx"),
            _ => forgets || !none && (whole || of(9, n) > 0),
        };
        if !there {
            continue;
        }
        inner.put(at, bytes.clone().into()).await.unwrap();
        if late && !quiet && of(3, n + 1) == 0 {
            let most = if of(4, n + 2) == 0 { 25_000 } else { 3_000 };
            let from = Duration::from_millis(of(most, n + 2));
            listed_from.insert(at.clone(), from);
        }
    }
    let store = Arc::new(Scripted {
        inner,
        seed,
        slow: behind || of(9, 31) == 0,
        forgets,
        began: Instant::now(),
        on: AtomicBool::new(false),
        asked: Mutex::default(),
        listed_from,
        log: Mutex::default(),
    });
    let client = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let cluster = node(client, world.secret.as_ref()).await;
    if of(5, 4) > 0 {
        cluster.goes_by_record(of(2, 5) == 0).await;
    }
    // What is on this node of the actor.
    let state = |k: u64| match of(2, k + 100) {
        0 => world.states.last().unwrap(),
        _ => &world.states[usize::try_from(of(world.states.len() as u64, k)).unwrap()],
    };
    let dir = tempfile::tempdir().unwrap();
    let path = storage_in(dir.path()).db_path("c", "x");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let there = (of(3, 6) > 0).then(|| state(7));
    if let Some((_, files)) = there {
        for (name, bytes) in files {
            // Without what says where it is, now and then.
            if of(10, 8) > 0 || path.ends_with(name) {
                std::fs::write(path.with_file_name(name), bytes).unwrap();
            }
        }
    }
    let (lease, validity) = LeaseView::lapsable(GENERATION);
    {
        let mut cell = lease.cell.lock().unwrap();
        let hold = cell.as_mut().unwrap();
        let head = &mut hold.head;
        head.acknowledged = None;
        head.recorded = of(8, 9) > 0;
        head.first_record = of(8, 10) == 0;
        if quiet || of(5, 11) > 0 {
            let mut position = if forgets {
                world.states[0].0
            } else if quiet {
                world.states.last().unwrap().0
            } else {
                state(12).0
            };
            if let Position::Known {
                generation,
                checksum,
                ..
            } = &mut position
            {
                if !quiet && of(6, 13) == 0 {
                    *checksum ^= 1;
                }
                let above = GENERATION - *generation;
                head.inherited = Some(Requirement {
                    set_at: *generation + of(above, 14),
                    completeness: match of(2, 15) {
                        0 => Completeness::Complete,
                        _ => Completeness::LowerBound,
                    },
                    in_bucket: None,
                    head: position,
                });
            }
        }
        if forgets || !quiet && of(6, 16) == 0 {
            head.peers.tail = Some(Tail {
                node: NodeName::new("w").unwrap(),
                store: StoreId([7; 16]),
                generation: if forgets { 1 } else { 1 + of(3, 17) },
            });
        }
    }
    let cut = Duration::from_millis(if !quiet && of(8, 18) == 0 {
        of(1_500, 19)
    } else {
        1 << 30
    });
    let ends = tokio::spawn({
        let lease = lease.clone();
        let after = Duration::from_millis(if ends_late {
            8_500 + of(1_000, 21)
        } else {
            of(if of(2, 20) == 0 { 150 } else { 4_000 }, 21)
        });
        let how = match (ends_late, quiet) {
            (true, _) => of(3, 22),
            (_, true) => 3,
            _ => of(8, 22),
        };
        async move {
            tokio::time::sleep(after).await;
            match how {
                0 => validity.invalidate(),
                1 => validity.bump_epoch(),
                2 => drop(wasmkeep_cluster::hold_cell::end(&lease.cell)),
                _ => {}
            }
        }
    });
    crate::replica::JITTER.with(|jitter| jitter.set(Some(0)));
    let (before, address) = (counted(&cluster), actor());
    store.on.store(true, Ordering::Relaxed);
    let (view, generation) = (lease.clone(), GENERATION);
    let restored = async {
        if old {
            old::restore_activation(&cluster, &address, view, generation, path, 1 << 30)
                .await
                .map_err(ReplicaError::from)
        } else {
            Replica::restore_activation(&cluster, &address, view, generation, path, 1 << 30).await
        }
    };
    let restored = tokio::time::timeout(cut, restored).await;
    let ended = match &restored {
        Ok(Ok(replica)) => format!(
            "Ok {:?} {} {} {} {} {}",
            replica.verified_head(),
            replica.must_anchor,
            replica.needs_snapshot,
            replica.since_snapshot,
            replica.batched.bytes_since_snapshot,
            replica.prefix,
        ),
        Ok(Err(e)) => format!("{e:?}"),
        Err(_) => "cut".into(),
    };
    let at = u64::try_from(store.began.elapsed().as_millis()).unwrap();
    ends.abort();
    let mut requests = store.log.lock().unwrap().clone();
    // Those of one moment in any order: some are of tasks beside each other.
    requests.sort();
    let after = counted(&cluster);
    let files = files(dir.path()).into_iter();
    let number = |bytes: Vec<u8>| bytes.iter().fold(7, |n, b| mix([n, u64::from(*b), 0]));
    let waits = cluster.pending.cooldown("owners/test");
    let hold = lease.cell.lock().unwrap().clone();
    let mut trace = Trace {
        requests,
        ended: (at, ended),
        hold: format!("{hold:?}"),
        // One that was set aside has the time of that in its name.
        files: files
            .map(|(name, bytes)| {
                let name = name.trim_end_matches(|c: char| c.is_ascii_digit());
                (name.to_owned(), number(bytes))
            })
            .collect(),
        waits: format!("{:?}", waits.map(|(_, why)| why)),
        left_out: [after[0] - before[0], after[1] - before[1]],
        over: !lease.is_valid(),
        seen: Vec::new(),
    };
    let opened = restored.as_ref().ok().and_then(|r| r.as_ref().ok());
    if let Some(hold) = &hold {
        let last = world.states.last().unwrap().0;
        trace.seen = went_through(&trace, opened, there.map(|(at, _)| *at), &hold.head, last);
        if forgets && opened.is_some_and(|r| r.head.generation == 3) {
            trace.seen.push("listed behind the tail");
        }
    }
    trace
}

#[test]
fn a_restore_goes_as_it_did() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let worlds = [false, true].map(|sealed| runtime.block_on(world(sealed)));
    let mut ends = BTreeMap::<&str, u32>::new();
    for seed in 0..2_500 {
        let world = &worlds[usize::from(seed % 3 == 0)];
        let (mut old, new) = (trace(world, seed, true), trace(world, seed, false));
        // The one difference that is meant: a hold that ended before the tenth listing is
        // late too, whatever that listing showed, and the next acquisition need not wait.
        if new.over && new.ended.1 == "Late" && old.ended.1 != "Late" {
            assert!(tenth(&old), "seed {seed}: {old:?}");
            assert_eq!(old.ended.0, new.ended.0, "seed {seed}");
            old.ended.1.clone_from(&new.ended.1);
            (old.waits, old.seen) = (new.waits.clone(), new.seen.clone());
            *ends.entry("late at the tenth listing").or_default() += 1;
        }
        assert_eq!(old, new, "seed {seed}");
        let judged = ["Visibility", "still after the discovery bound"];
        let judged = judged.iter().any(|text| new.ended.1.contains(text));
        assert!(!new.over || !judged, "seed {seed}: {:?}", new.ended);
        let end = new.ended.1.as_str();
        let kinds = [
            ("Ok Empty", "empty"),
            ("Ok", "Ok"),
            ("Late", "late"),
            ("cut", "cut"),
            ("Witness", "witness"),
            ("the listing's chain ends", "not listed"),
            ("another checksum", "conflict"),
            ("stays closed", "closed"),
            ("connection reset", "bucket"),
            ("missing from the current history", "missing"),
            ("nothing else of its history is there", "nothing else"),
        ];
        let kind = kinds.iter().find(|(text, _)| end.contains(text));
        let (_, kind) = kind.unwrap_or_else(|| panic!("seed {seed}: {end}"));
        *ends.entry(kind).or_default() += 1;
        for (kind, n) in ["taken no more", "late objects"]
            .into_iter()
            .zip(new.left_out)
        {
            *ends.entry(kind).or_default() += u32::from(n > 0);
        }
        for what in new.seen {
            *ends.entry(what).or_default() += 1;
        }
    }
    eprintln!("{ends:?}");
    // Each way that a restore ends, and what is left out of one, was compared.
    let seen = |kind: &str| ends.get(kind).copied().unwrap_or(0);
    for kind in ["Ok", "bucket", "closed", "late", "late objects", "witness"] {
        assert!(seen(kind) >= 100, "{kind}: {ends:?}");
    }
    for kind in [
        "conflict",
        "cut",
        "empty",
        "missing",
        "not listed",
        "nothing else",
        "taken no more",
        "damaged in all ten listings",
        "not in ten listings",
        "deadline spent",
        "tail resolved",
        "must anchor",
        "local file taken",
        "replayed",
        "local file set aside",
        "local file over nothing",
        "local file differs",
        "listed behind the tail",
        "late at the tenth listing",
    ] {
        assert!(seen(kind) >= 10, "{kind}: {ends:?}");
    }
}
