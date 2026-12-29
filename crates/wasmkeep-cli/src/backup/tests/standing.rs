//! A run of an app that goes by its ownership records (ADR 0068, section 5): what it says of
//! each actor's history, and what a restore makes of that.

use super::*;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::{
    Completeness, NodeName, Position, RecordedHead, StoreId, Tail,
};

const TWENTY_EIGHT: Minor = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
const OWNER: &str = "state/acme/shop/owners/counter/alice";

async fn goes_by_records(store: &Store) {
    set_floor(store, TWENTY_EIGHT).await;
    let format = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    put(store, "formats/acme/shop/recorded-head", format, true)
        .await
        .unwrap();
}

/// The record of hold `generation`, which nobody has now: hold `set_at` took `head`.
fn record(generation: u64, head: (u64, u64), set_at: u64) -> Vec<u8> {
    let record = OwnerRecord {
        holder: None,
        generation,
        recorded: Some(RecordedHead {
            head: Position::Known {
                generation: head.0,
                txid: head.1,
                checksum: 1 << 63,
            },
            set_at,
            completeness: Completeness::LowerBound,
            ..RecordedHead::UNKNOWN
        }),
    };
    record.encode()
}

async fn own(store: &Store, record: Vec<u8>) {
    put(store, OWNER, record, true).await.unwrap();
}

/// Hold 1 wrote up to transaction 2. Hold 2 left nothing; hold 3 has the actor, has listed it,
/// and has not told anybody yet.
async fn beside_a_wake() -> Fixture {
    let mut f = Fixture::new().await;
    goes_by_records(&f.source).await;
    f.increment().await;
    own(&f.source, record(3, (1, 1), 1)).await;
    f
}

/// What hold 2 had on its way lands: its transaction 2, on transaction 1.
async fn a_late_upload(f: &Fixture) -> String {
    let id = SegmentId {
        generation: 2,
        txid: 2,
    };
    let late = Segment {
        id,
        parent_generation: 1,
    };
    let of = |generation| {
        let id = SegmentId {
            generation,
            txid: 2,
        };
        let parent_generation = 1;
        segment_key(&Segment {
            id,
            parent_generation,
        })
    };
    let folder = "state/acme/shop/actors/counter/alice/";
    let bytes = read(&f.source, &format!("{folder}{}", of(1)), MAX)
        .await
        .unwrap();
    let name = segment_key(&late);
    put(&f.source, &format!("{folder}{name}"), bytes, false)
        .await
        .unwrap();
    name
}

async fn only_actor(f: &Fixture, id: &str) -> Value {
    disk_actor(&load(&f.dest, "", id).await.unwrap().actors[0]).unwrap()
}

fn restoring(id: &str, in_place: bool) -> Restore {
    Restore {
        writer: Some(TWENTY_EIGHT),
        ..restore_args(id, in_place)
    }
}

async fn restore(f: &Fixture, args: &Restore, target: &Store) -> anyhow::Result<()> {
    restore::execute(args, &f.dest, "", target, "", std::time::Duration::ZERO).await
}

fn empty() -> Store {
    Arc::new(object_store::memory::InMemory::new())
}

/// A hold that has listed and not yet written its record may take another end than the one
/// that is listed now. The run says so, and nobody restores it without being told.
#[tokio::test]
async fn a_backup_beside_a_hold_that_has_not_told_anything_is_provisional_and_not_restored() {
    let f = beside_a_wake().await;
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    let run = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(run.complete["format"], 4);
    assert_eq!(run.complete["provisional"], 1);
    let actor = only_actor(&f, &id).await;
    let why = actor["provisional"].as_str().unwrap();
    assert!(why.contains("does not say yet"), "{why}");
    assert_eq!(
        (&actor["generation"], &actor["txid"]),
        (&json!(1), &json!(2))
    );

    let target = empty();
    let refused = restore(&f, &restoring(&id, false), &target).await;
    let refused = refused.unwrap_err().to_string();
    for part in [
        "1 of the 1 actors",
        "counter/alice",
        "lack the last writes",
        "a branch that the app left out",
        "--accept-provisional",
        "Nothing was changed",
    ] {
        assert!(refused.contains(part), "{part}: {refused}");
    }
    assert!(keys_of(&target).await.is_empty());
    let accepted = Restore {
        accept_provisional: true,
        ..restoring(&id, false)
    };
    restore(&f, &accepted, &target).await.unwrap();

    // So does whoever takes one actor out of it.
    let dir = tempfile::tempdir().unwrap();
    let from = from_run(&f, &id, &dir.path().join("alice.db")).await;
    assert_eq!(from.provisional.as_deref(), Some(why));

    // The hold says what it took: the next run is certified.
    own(&f.source, record(3, (1, 2), 3)).await;
    let id = f.create().await;
    let actor = only_actor(&f, &id).await;
    assert!(actor.get("provisional").is_none(), "{actor}");
    restore(&f, &restoring(&id, false), &empty()).await.unwrap();
}

async fn from_run(f: &Fixture, id: &str, output: &std::path::Path) -> ActorExport {
    let (archive, scratch) = (actor_archive(&f.dest, ""), ActorScratch::new().unwrap());
    let (point, live) = (history::Point::Head, (&f.source, ""));
    let (tenant, app, class, name) = ("acme", "shop", "counter", "alice");
    export_actor(
        &archive,
        Some(id),
        tenant,
        app,
        class,
        name,
        point,
        output,
        &[],
        live,
        &scratch,
    )
    .await
    .unwrap()
}

/// Released by hold 1 with a tail on `node-b`: the last write that it acknowledged is `head`,
/// or no more is known than that it reached that.
fn left_on_a_witness(head: (u64, u64), completeness: Completeness) -> OwnerRecord {
    let mut left = OwnerRecord::decode(&record(1, head, 1)).unwrap();
    let recorded = left.recorded.as_mut().unwrap();
    recorded.completeness = completeness;
    let there = OwnerRecord::decode(&record(1, (1, 2), 1)).unwrap();
    let there = there.recorded.unwrap().head;
    recorded.in_bucket = (there != recorded.head).then_some(there);
    recorded.tail = Some(Tail {
        node: NodeName::new("node-b").unwrap(),
        store: StoreId([7; 16]),
        generation: 1,
    });
    left
}

/// Its history is not in doubt, so nothing refuses it; but the bucket does not have its last
/// writes, and nobody keeps silent about that.
#[tokio::test]
async fn an_actor_with_its_last_writes_on_a_witness_is_certified_and_counted_apart() {
    let mut f = Fixture::new().await;
    goes_by_records(&f.source).await;
    f.increment().await;
    let left = left_on_a_witness((1, 4), Completeness::Complete);
    own(&f.source, left.encode()).await;
    // The second run asks nothing of the actor, and says the same.
    for _ in 0..2 {
        let id = f.create().await;
        verify_now(&f.dest, "", &id, None).await.unwrap();
        let run = load(&f.dest, "", &id).await.unwrap();
        assert_eq!(run.complete["provisional"], 0);
        assert_eq!(run.complete["on_witness"], 1);
        let actor = only_actor(&f, &id).await;
        assert!(actor.get("provisional").is_none(), "{actor}");
        assert_eq!(actor["on_witness"], "node-b");

        let dir = tempfile::tempdir().unwrap();
        let from = from_run(&f, &id, &dir.path().join("alice.db")).await;
        assert_eq!(from.on_witness.as_deref(), Some("node-b"));
        restore(&f, &restoring(&id, false), &empty()).await.unwrap();
    }

    // What the witness had was given up: nobody waits for it any more.
    let folder = "state/acme/shop/actors/counter/alice/";
    let keys = keys_of(&f.source).await;
    let names = keys.iter().filter_map(|key| key.strip_prefix(folder));
    let listing = Listing::from_keys(names);
    let given_up = wasmkeep_cluster::takeover::loss_accepted_by_record(&left, &listing);
    let (given_up, _) = given_up.unwrap().unwrap();
    for (record, counted) in [
        (given_up, 0),
        // It reached the bucket after the release.
        (left_on_a_witness((1, 2), Completeness::Complete), 0),
        // The record of a hold that died: what it acknowledged after this head it did not say.
        (left_on_a_witness((1, 2), Completeness::LowerBound), 1),
    ] {
        own(&f.source, record.encode()).await;
        let id = f.create().await;
        let run = load(&f.dest, "", &id).await.unwrap();
        assert_eq!(run.complete["on_witness"], counted, "{record:?}");
        assert_eq!(run.complete["provisional"], 0, "{record:?}");
        let marked = only_actor(&f, &id).await.get("on_witness").is_some();
        assert_eq!(marked, counted == 1, "{record:?}");
    }
}

/// An archive of `--history all` holds what the app left out too, and is read as the app is:
/// by the record that the run was made by.
#[tokio::test]
async fn an_archive_of_all_history_is_read_by_the_record_that_the_run_was_made_by() {
    let f = beside_a_wake().await;
    own(&f.source, record(3, (1, 2), 3)).await;
    let late = a_late_upload(&f).await;
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    let actor = only_actor(&f, &id).await;
    assert_eq!(
        (&actor["generation"], &actor["txid"]),
        (&json!(1), &json!(2))
    );
    assert!(actor.get("provisional").is_none(), "{actor}");
    assert!(actor["objects"].get(&late).is_some(), "kept: {actor}");
    assert_eq!(
        actor["ranges"],
        json!([{"generation":1,"start":1,"end":2}]),
        "what was left out is no point to go back to"
    );
    let dir = tempfile::tempdir().unwrap();
    let from = from_run(&f, &id, &dir.path().join("alice.db")).await;
    let end = from.export.position;
    assert_eq!((end.generation, end.txid), (1, 2));
}

/// The source, which counts the reads of the ownership record.
#[derive(Debug, Default)]
struct Watch {
    reads: std::sync::atomic::AtomicUsize,
    /// Before which read of it, and with what, the record is written.
    then: std::sync::Mutex<Option<(usize, Vec<u8>)>>,
    /// Whoever asks may not read it.
    denied: bool,
}

#[derive(Debug)]
struct Watched(Store, Arc<Watch>);

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a watched source")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Watched {
    async fn put_opts(
        &self,
        _: &Key,
        _: object_store::PutPayload,
        _: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("source PUT")
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("source multipart")
    }
    async fn get_opts(
        &self,
        path: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if path.as_ref() == OWNER {
            if self.1.denied {
                return Err(object_store::Error::PermissionDenied {
                    path: OWNER.into(),
                    source: "not for this key".into(),
                });
            }
            let order = std::sync::atomic::Ordering::SeqCst;
            let read = self.1.reads.fetch_add(1, order) + 1;
            let due = self.1.then.lock().unwrap().take_if(|(at, _)| *at == read);
            if let Some((_, record)) = due {
                own(&self.0, record).await;
            }
        }
        self.0.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("source COPY")
    }
}

/// A run of the fixture's source as `watch` has it: the reads of the record, and the actor.
async fn watched(f: &Fixture, args: &Create, watch: Watch) -> (usize, Value) {
    let watch = Arc::new(watch);
    let source: Store = Arc::new(Watched(f.source.clone(), watch.clone()));
    create(args, &source, "", &f.dest, "").await.unwrap();
    let id = latest(&f.dest, "").await.unwrap().unwrap();
    verify_now(&f.dest, "", &id, None).await.unwrap();
    let reads = watch.reads.load(std::sync::atomic::Ordering::SeqCst);
    (reads, only_actor(f, &id).await)
}

/// A run after another asks nothing for an actor that nothing has touched: one listing of the
/// records tells. A record that was written since is looked at, though no object is new.
#[tokio::test]
async fn an_actor_that_nothing_touched_is_not_looked_at_again() {
    for history in [History::Head, History::All] {
        let f = beside_a_wake().await;
        own(&f.source, record(3, (1, 2), 3)).await;
        let args = Create {
            history,
            ..f.args()
        };
        let (reads, first) = watched(&f, &args, Watch::default()).await;
        assert_eq!(reads, 2, "{history:?}: before the listing and after");
        let (reads, second) = watched(&f, &args, Watch::default()).await;
        assert_eq!(reads, 0, "{history:?}");
        for same in ["objects", "plan", "read_by", "record_etag", "ranges"] {
            assert_eq!(first[same], second[same], "{history:?}: {same}");
        }
        // Another hold took it, and has told nothing yet: nothing of the history is new.
        own(&f.source, record(5, (1, 1), 1)).await;
        let (reads, actor) = watched(&f, &args, Watch::default()).await;
        assert!(reads > 0, "{history:?}");
        assert!(actor.get("provisional").is_some(), "{history:?}: {actor}");
        // An upload that the record leaves out is new, and changes nothing.
        own(&f.source, record(5, (1, 2), 5)).await;
        watched(&f, &args, Watch::default()).await;
        a_late_upload(&f).await;
        let (_, actor) = watched(&f, &args, Watch::default()).await;
        assert_eq!(actor["generation"], 1, "{history:?}");
        assert!(actor.get("provisional").is_none(), "{history:?}: {actor}");
    }
}

/// A provisional actor is read once more before the run ends: a hold that was waking then has
/// said by now what it took.
#[tokio::test]
async fn a_provisional_actor_is_read_once_more_at_the_end() {
    let f = beside_a_wake().await;
    let then = std::sync::Mutex::new(Some((3, record(3, (1, 2), 3))));
    let watch = Watch {
        then,
        ..Watch::default()
    };
    let (reads, actor) = watched(&f, &f.args(), watch).await;
    assert_eq!(reads, 4);
    assert!(actor.get("provisional").is_none(), "{actor}");
}

/// Credentials that may not read the ownership records still make a run: it cannot say that
/// it is certain.
#[tokio::test]
async fn a_run_without_the_ownership_records_is_provisional() {
    let f = beside_a_wake().await;
    own(&f.source, record(3, (1, 2), 3)).await;
    let watch = Watch {
        denied: true,
        ..Watch::default()
    };
    let (_, actor) = watched(&f, &f.args(), watch).await;
    let why = actor["provisional"].as_str().unwrap();
    assert!(why.contains("was not read"), "{why}");
}

/// Once the fence of a restore stands and every lease of the app is over, nobody can have
/// told what the undo backup does not have: it is made, and put back, whatever its actors'
/// records say.
#[tokio::test]
async fn an_undo_is_never_refused_for_a_provisional_actor() {
    let f = beside_a_wake().await;
    own(&f.source, record(3, (1, 2), 3)).await;
    let good = f.create().await;
    // In the app that it replaces, a hold wrote nothing since and its node died.
    own(&f.source, record(5, (1, 1), 1)).await;
    restore(&f, &restoring(&good, true), &f.source)
        .await
        .unwrap();
    let undo = list_bounded(&f.dest, "before-restore/").await.unwrap();
    let label = undo.keys().next().unwrap();
    let undo = read(&f.dest, &format!("before-restore/{label}"), MAX).await;
    let undo = String::from_utf8(undo.unwrap()).unwrap();
    let run = load(&f.dest, "", &undo).await.unwrap();
    assert_eq!(run.complete["undo"], true);
    assert_eq!(run.complete["provisional"], 1);
    restore(&f, &restoring(&undo, true), &f.source)
        .await
        .unwrap();
}

async fn owner_in(target: &Store) -> wasmkeep_cluster::node_lease::OwnerRecord {
    let body = read(target, OWNER, MAX).await.unwrap();
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap()
}

/// The record that a restore writes: nobody has the actor, and a hold just above every one of
/// before the restore says that its history ends where the run does. So a reader is certain of
/// it at once, and the first hold after it has nothing to say.
#[tokio::test]
async fn a_restore_writes_the_record_of_each_actor_before_the_app_opens() {
    let f = beside_a_wake().await;
    own(&f.source, record(3, (1, 2), 3)).await;
    let id = f.create().await;
    let checksum = only_actor(&f, &id).await["checksum"].as_u64().unwrap();
    let target = &f.source;
    // An actor of the replaced app that the run does not have: its record goes too.
    let other = "state/acme/shop/owners/counter/bob";
    put(target, other, record(7, (6, 1), 7), false)
        .await
        .unwrap();
    restore(&f, &restoring(&id, true), target).await.unwrap();
    let floor = optional(target, "state/acme/shop/generation-floor").await;
    let floor = wasmkeep_cluster::generation_floor::decode(floor.unwrap().as_deref()).unwrap();
    let restored = owner_in(target).await;
    assert_eq!(restored.holder, None);
    assert_eq!((restored.generation, floor.generation), (8, 8));
    let head = restored.recorded.unwrap();
    assert_eq!(head.set_at, 8);
    let end = Position::Known {
        generation: 1,
        txid: 2,
        checksum,
    };
    assert_eq!(head.head, end);
    assert_eq!(optional(target, other).await.unwrap(), None);
    let stamp = wasmkeep_cluster::ancestry::Stamp {
        hold: 8,
        end: SegmentId {
            generation: 1,
            txid: 2,
        },
    };
    let end = stamp.end;
    assert!(wasmkeep_cluster::ancestry::is_settled(
        end,
        9,
        Some(stamp),
        true
    ));
    // What a hold of before the restore had on its way is left out.
    a_late_upload(&f).await;
    let again = f.create().await;
    let actor = only_actor(&f, &again).await;
    assert_eq!(
        (&actor["generation"], &actor["txid"]),
        (&json!(1), &json!(2))
    );
    assert!(actor.get("provisional").is_none(), "{actor}");
}

/// Stopped at any of its writes and run again, a restore leaves the same record.
#[tokio::test]
async fn a_restore_that_is_run_again_writes_the_same_records() {
    let f = beside_a_wake().await;
    own(&f.source, record(3, (1, 2), 3)).await;
    let id = f.create().await;
    let whole = empty();
    goes_by_records(&whole).await;
    restore(&f, &restoring(&id, false), &whole).await.unwrap();
    let wanted = read(&whole, OWNER, MAX).await.unwrap();
    let mut stopped = 0;
    for lost in [false, true] {
        for fail in 0.. {
            let inner = empty();
            goes_by_records(&inner).await;
            let failing: Store = Arc::new(FailMutation {
                inner: inner.clone(),
                count: Default::default(),
                fail,
                lost,
                stray: false,
            });
            if restore(&f, &restoring(&id, false), &failing).await.is_ok() {
                break;
            }
            stopped += 1;
            // Whoever runs it again has seen to it that the first is over.
            let lock = Key::from("apps/acme/shop/restore-lock");
            let _ = inner.delete(&lock).await;
            restore(&f, &restoring(&id, false), &inner).await.unwrap();
            assert_eq!(read(&inner, OWNER, MAX).await.unwrap(), wanted, "{fail}");
        }
    }
    assert!(stopped > 10, "{stopped}");
}

/// An app that does not go by its records gets none: an older node could not read them.
#[tokio::test]
async fn a_restore_writes_no_record_while_the_gate_is_shut() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(run.complete["format"], 2);
    for field in ["provisional", "on_witness", "undo"] {
        assert!(run.complete.get(field).is_none(), "{field}");
    }
    for field in ["provisional", "on_witness", "read_by", "record_etag"] {
        assert!(only_actor(&f, &id).await.get(field).is_none(), "{field}");
    }
    let target = empty();
    restore(&f, &restore_args(&id, false), &target)
        .await
        .unwrap();
    assert_eq!(optional(&target, OWNER).await.unwrap(), None);
}
