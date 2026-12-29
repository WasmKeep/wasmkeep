//! ADR 0068 on real nodes: which history is an actor's is said by its ownership record,
//! once the app's upgrade floor and every live node allow it. The orders are those of the
//! model (`sim/tests/support/settled.rs`): holds that die with an upload on its way, which
//! lands later.
//!
//! The nodes report the version that has it, whatever this build's is, and each test says
//! where the app's floor stands. A child of the takeover tests, whose rig it uses; what
//! needs a witness runs in the copy of the suite over TLS only.

use super::*;

use wasmkeep_cluster::ancestry::decide;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{Listing, Segment, SegmentId, plan_restore, segment_key};

/// The version whose nodes go by the record: this build's own, once it has it.
fn new_minor() -> Minor {
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    this.max(wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE)
}

/// The app's upgrade floor, raised to `floor`.
async fn finalize_at(store: &Arc<dyn ObjectStore>, floor: Minor) {
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let key = floor::relative_key("default", "default");
    floor::raise(&bucket, &key, floor).await.unwrap();
}

/// A bucket with the app in it, whose records carry the head: finalized at `floor`.
async fn bucket_at(floor: Minor) -> Arc<dyn ObjectStore> {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let format = StorePath::from(wasmkeep_cluster::app_format::key("", "default", "default"));
    let body = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    shared.put(&format, body.into()).await.unwrap();
    markers_cleaned(&shared, "default", "default").await;
    finalize_at(&shared, floor).await;
    shared
}

fn goes_by_record(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().version = Some(format!("{}.0", new_minor()));
}

/// The history of x as it is listed.
async fn listed(store: &Arc<dyn ObjectStore>) -> Listing {
    let keys = bucket_keys(store).await;
    let of_x = keys.iter().filter(|k| k.contains("t/x/"));
    let relative = of_x.filter_map(|k| {
        let at = k.rfind("/wal/").or_else(|| k.rfind("/snapshot/"))?;
        Some(&k[at + 1..])
    });
    Listing::from_keys(relative)
}

/// The head and stamp of x's record.
async fn stamped(store: &Arc<dyn ObjectStore>) -> (SegmentId, u64, Requirement) {
    let recorded = record(store).await.unwrap().recorded.unwrap();
    let Position::Known {
        generation, txid, ..
    } = recorded.head
    else {
        panic!("no known head: {recorded:?}");
    };
    let requirement = Requirement {
        head: recorded.head,
        set_at: recorded.set_at,
        completeness: recorded.completeness,
    };
    let head = SegmentId { generation, txid };
    (head, recorded.set_at, requirement)
}

/// The nodes of an order in which two holds in a row are lost with an upload on its way.
struct Order {
    shared: Arc<dyn ObjectStore>,
    /// How the first and the second hold's nodes see the bucket.
    cut: [Arc<Flaky>; 2],
    dirs: Vec<tempfile::TempDir>,
}

impl Order {
    async fn new(floor: Minor) -> Self {
        let shared = bucket_at(floor).await;
        let flaky = || {
            Arc::new(Flaky::new(
                Arc::clone(&shared),
                Arc::new(AtomicBool::new(false)),
            ))
        };
        let cut = [flaky(), flaky()];
        Self {
            shared,
            cut,
            dirs: Vec::new(),
        }
    }

    /// A new node `id`, on `store`.
    async fn node_on(&mut self, id: &str, store: Arc<dyn ObjectStore>) -> Node {
        let dir = tempfile::tempdir().unwrap();
        let node = node_configured(
            id,
            dir.path(),
            &store,
            Duration::from_secs(300),
            &["t"],
            test_actor_wasm(),
            // Short of an upload's first attempt (6 s): one is sent.
            Duration::from_secs(4),
            "",
            |config| {
                goes_by_record(config);
                let cluster = config.cluster.as_mut().unwrap();
                cluster.lease = LeaseConfig::new(6_000, 600, 500, 400).unwrap();
                cluster.heartbeat = Duration::from_secs(1);
            },
        )
        .await;
        self.dirs.push(dir);
        node
    }

    async fn node(&mut self, id: &str) -> Node {
        let shared = Arc::clone(&self.shared);
        self.node_on(id, shared).await
    }

    /// The first two holds: a write that everybody has, one of the first hold that is cut
    /// mid-upload, and one of the second, which was built without that, cut too. Neither
    /// releases the actor: both nodes die.
    async fn two_lost(&mut self) {
        let a = self.node_on("a", self.cut[0].clone()).await;
        settle().await;
        let r = send(a.addr, "POST", PATH, "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        self.cut[0].strand_wal_puts.store(1, Ordering::SeqCst);
        self.cut[0]
            .fail_owner_releases
            .store(true, Ordering::SeqCst);
        unknown(&send(a.addr, "POST", PATH, "").await);
        self.cut[0].down.store(true, Ordering::SeqCst);
        stop_listening(a).await;

        let b = self.node_on("b", self.cut[1].clone()).await;
        assert_eq!(read_on(&b, "b").await, "1");
        self.cut[1].strand_wal_puts.store(1, Ordering::SeqCst);
        self.cut[1]
            .fail_owner_releases
            .store(true, Ordering::SeqCst);
        unknown(&send(b.addr, "GET", "/actor/t/x/visit", "").await);
        self.cut[1].down.store(true, Ordering::SeqCst);
        stop_listening(b).await;
    }

    /// The upload that was cut of the hold `which` lands: what it is.
    async fn lands(&self, which: usize) -> Segment {
        let before = listed(&self.shared).await.segments;
        self.cut[which].land_stranded.send_replace(true);
        eventually("the cut upload is in the bucket", async || {
            listed(&self.shared).await.segments.len() > before.len()
        })
        .await;
        let mut after = listed(&self.shared).await.segments;
        after.retain(|s| !before.contains(s));
        assert_eq!(after.len(), 1, "{after:?}");
        after.remove(0)
    }
}

fn unknown(r: &Reply) {
    let outcome = r.header("x-wasmkeep-outcome");
    assert_eq!(
        (r.status, outcome.as_deref()),
        (500, Some("unknown")),
        "{}{}",
        r.head,
        r.body
    );
}

/// What a read of x says on `node`, once that node answers one.
async fn read_on(node: &Node, id: &str) -> String {
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(node.addr, PATH).await;
        if r.status == 200 && r.node.as_deref() == Some(id) {
            return r.body.trim().to_owned();
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "{id} never served the actor: {}{}",
            r.head,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Stops `node`, which holds x: its release of it is in the bucket.
async fn released_by(store: &Arc<dyn ObjectStore>, node: Node) {
    stop_listening(node).await;
    eventually("the release of a clean stop", async || {
        record(store).await.unwrap().holder.is_none()
    })
    .await;
}

/// How many ownership records this process's nodes wrote once more before an actor ran, and
/// how many they could not.
async fn anchors() -> (u64, u64) {
    let page = metrics_page().await;
    let of = |outcome: &str| {
        let series = format!(
            "wasmkeep_ownership_anchors_total{{tenant=\"default\",app=\"default\",outcome=\"{outcome}\"}} "
        );
        let found = page.lines().find_map(|l| l.strip_prefix(series.as_str()));
        found.map_or(0, |n| n.trim().parse().unwrap())
    };
    (of("written"), of("failed"))
}

/// Fault 1. The third hold restores the first one's upload, which landed, answers a read and
/// is lost too. The second one's upload lands: of a later hold than the first, so a restore
/// by the listing alone goes on from it, and what the reader was told never was.
///
/// With the gate shut that is so: the released behaviour. With it open, the third hold
/// wrote its record once more before it ran anything, and the read stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_of_a_restored_history_is_not_taken_back_by_a_late_upload() {
    for open in [false, true] {
        let floor = match open {
            true => new_minor(),
            false => new_minor().previous().unwrap(),
        };
        let mut order = Order::new(floor).await;
        order.two_lost().await;
        let first = order.lands(0).await;
        let before = anchors().await;
        let shared = Arc::clone(&order.shared);
        let third = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
        let c = order.node_on("c", third.clone()).await;
        assert_eq!(read_on(&c, "c").await, "2", "the first hold's late write");
        let now = record(&order.shared).await.unwrap();
        let held = now.generation;
        assert!(now.holder.is_some());
        if open {
            // While it is held, and with nothing added to the history.
            let (head, stamp, _) = stamped(&order.shared).await;
            assert_eq!((head, stamp), (first.id, held));
            assert_eq!(anchors().await, (before.0 + 1, before.1));
        } else {
            assert_ne!(now.recorded.unwrap().set_at, held);
            assert_eq!(anchors().await, before);
        }
        let third_wrote = |l: &Listing| {
            let ids = l.segments.iter().map(|s| s.id);
            let mut all = ids.chain(l.snapshots.iter().copied());
            all.any(|id| id.generation == held)
        };
        assert!(!third_wrote(&listed(&order.shared).await));
        third.down.store(true, Ordering::SeqCst);
        let second = order.lands(1).await;
        assert!(second.id.generation > first.id.generation);
        let plan = plan_restore(&listed(&order.shared).await).unwrap();
        assert_eq!(plan.head(), second.id);

        let d = order.node("d").await;
        let told = if open { "2" } else { "1" };
        assert_eq!(read_on(&d, "d").await, told, "open: {open}");
        if open {
            // The third hold stamped this end: nothing more to write for it.
            assert_eq!(anchors().await, (before.0 + 1, before.1));
            let r = send(d.addr, "POST", PATH, "").await;
            assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
        }
        drop(c);
        stop_listening(d).await;
        if !open {
            continue;
        }
        // Clean hand-overs, after a write and after none: a record at the acquisition and
        // one at the release, as ever.
        for id in ["e", "f"] {
            let shared = Arc::clone(&order.shared);
            let counted = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
            let node = order.node_on(id, counted.clone()).await;
            assert_eq!(read_on(&node, id).await, "3");
            assert_eq!(counted.owner_puts.load(Ordering::SeqCst), 1);
            released_by(&order.shared, node).await;
            assert_eq!(counted.owner_puts.load(Ordering::SeqCst), 2);
        }
        assert_eq!(anchors().await, (before.0 + 1, before.1));
    }
}

/// Writes to x on `node` until its anchor failed for one of them, once the lease of the node
/// that held x is over: that one was refused before it ran anything.
async fn anchor_fails_on(node: &Node) {
    let (written, failed) = anchors().await;
    let started = std::time::Instant::now();
    loop {
        let r = send(node.addr, "POST", PATH, "").await;
        assert_eq!(r.status, 503, "{}{}", r.head, r.body);
        let now = anchors().await;
        assert_eq!(now.0, written);
        if now.1 > failed {
            // The one 503 that says so: to be sent again, and no "unknown" with it.
            assert_eq!(r.body, "this node cannot run the actor now; retry\n");
            assert!(r.retry_after.is_some(), "{}", r.head);
            assert_eq!(r.header("x-wasmkeep-outcome"), None, "{}", r.head);
            return;
        }
        assert!(started.elapsed() < Duration::from_secs(40), "{}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The bucket refuses the anchor: the event is not run, nothing is added to the history,
/// and the actor is given up. The next node opens it.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_refused_anchor_the_event_is_not_run_and_the_next_node_opens() {
    let mut order = Order::new(new_minor()).await;
    order.two_lost().await;
    let first = order.lands(0).await;
    let shared = Arc::clone(&order.shared);
    let refusing = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
    *refusing.anchors.lock().unwrap() = Some(Anchors::Refused);
    let c = order.node_on("c", refusing.clone()).await;
    settle().await;
    anchor_fails_on(&c).await;
    let plan = plan_restore(&listed(&order.shared).await).unwrap();
    assert_eq!(plan.head(), first.id, "nothing was written");
    let d = order.node("d").await;
    assert_eq!(read_on(&d, "d").await, "2");
    // The second hold's upload changes nothing of it any more.
    order.lands(1).await;
    stop_listening(d).await;
    let e = order.node("e").await;
    assert_eq!(read_on(&e, "e").await, "2");
    drop(c);
}

/// The anchor lands, and neither its answer nor a read of the record comes back: the event
/// is not run, and the hold does not know. Another node, or a reader, may have seen the
/// stamp, so the hold's release finds it and keeps it, and so does whoever comes next.
#[tokio::test(flavor = "multi_thread")]
async fn a_landed_anchor_with_its_answer_lost_is_not_taken_back() {
    let mut order = Order::new(new_minor()).await;
    order.two_lost().await;
    let first = order.lands(0).await;
    let shared = Arc::clone(&order.shared);
    let deaf = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
    *deaf.anchors.lock().unwrap() = Some(Anchors::Lost);
    let c = order.node_on("c", deaf.clone()).await;
    settle().await;
    anchor_fails_on(&c).await;
    let landed = record(&order.shared).await.unwrap();
    assert!(landed.holder.is_some());
    let (head, stamp, _) = stamped(&order.shared).await;
    assert_eq!((head, stamp), (first.id, landed.generation), "it landed");
    order.lands(1).await;
    // The bucket answers this node again: its release lands.
    *deaf.anchors.lock().unwrap() = None;
    *deaf.fail_gets_of.lock().unwrap() = None;
    eventually("the hold's release", async || {
        let now = record(&order.shared).await.unwrap();
        now.holder.is_none() && now.generation == landed.generation
    })
    .await;
    let (head, stamp, _) = stamped(&order.shared).await;
    assert_eq!((head, stamp), (first.id, landed.generation), "kept");
    let before = anchors().await;
    let d = order.node("d").await;
    assert_eq!(read_on(&d, "d").await, "2");
    assert_eq!(anchors().await, before, "settled by what landed");
    drop(c);
}

/// Fault 2. The third hold restores the first one's upload, which landed, and its release
/// records that, with its own hold as the stamp. The second one's then lands: of a hold
/// below the stamp and not built on the recorded head. The planner takes it.
///
/// With the gate shut, no node opens the actor: the released behaviour. Once the app is
/// finalized, the node that refused leaves the late object out, and serves what the third
/// hold's reader was told. So does the next one, and the one after a write.
#[tokio::test(flavor = "multi_thread")]
async fn a_recorded_head_is_not_hidden_for_good_by_a_late_upload() {
    let mut order = Order::new(new_minor().previous().unwrap()).await;
    order.two_lost().await;
    let first = order.lands(0).await;
    let c = order.node("c").await;
    assert_eq!(read_on(&c, "c").await, "2", "the first hold's late write");
    let second = order.lands(1).await;
    assert_eq!(read_on(&c, "c").await, "2");
    let held = record(&order.shared).await.unwrap().generation;
    released_by(&order.shared, c).await;

    // The order is the one it is named for.
    let (head, stamp, recorded) = stamped(&order.shared).await;
    assert_eq!((head, stamp), (first.id, held));
    assert!(first.id.generation < second.id.generation && second.id.generation < stamp);
    assert_eq!(
        first.parent(),
        second.parent(),
        "two branches of one history"
    );
    let listing = listed(&order.shared).await;
    assert_eq!(plan_restore(&listing).unwrap().head(), second.id);
    let decided = decide(listing, Some(&recorded)).unwrap();
    assert_eq!((decided.plan.head(), decided.left_out), (first.id, 1));

    let d = order.node("d").await;
    let started = std::time::Instant::now();
    let mut refused = 0;
    while started.elapsed() < Duration::from_secs(5) {
        let r = poll_get(d.addr, PATH).await;
        assert_ne!(r.status, 200, "served with the gate shut: {}", r.body);
        refused += usize::from(r.status == 503);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(refused > 0, "never refused");
    finalize_at(&order.shared, new_minor()).await;
    assert_eq!(read_on(&d, "d").await, "2", "what a reader was told");
    let page = metrics_page().await;
    let late = "wasmkeep_restore_late_objects_total{tenant=\"default\",app=\"default\"}";
    assert_eq!(value(&page, late), 1);

    // Handed over once more with nothing written, then with a write on it: the late
    // upload is in front of nothing any more.
    stop_listening(d).await;
    let e = order.node("e").await;
    assert_eq!(read_on(&e, "e").await, "2");
    let r = send(e.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
    stop_listening(e).await;
    let f = order.node("f").await;
    assert_eq!(read_on(&f, "f").await, "3");
}

/// A witness that held nothing, behind a late upload. The position that the restore must
/// reach is where the actor's history ends, not where the listing does: that one the
/// restore never reaches, and the actor would wait for good.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_tail_behind_a_late_upload_is_resolved() {
    use object_store::ObjectStoreExt as _;
    if !over_tls() {
        return;
    }
    let t = trio_on(
        bucket_at(new_minor()).await,
        None,
        None,
        &|config: &mut ActorConfig| goes_by_record(config),
    )
    .await;
    let (last, second) = owned_by_a(&t).await;
    let first = record(&t.shared).await.unwrap().generation;
    t.kill("a");
    // The second hold names its witness, with what it restored and its own stamp.
    let r = served_by(&t, second, Duration::from_secs(20)).await;
    assert_eq!(r.body.trim(), "1");
    let started = std::time::Instant::now();
    let named = loop {
        let rec = record(&t.shared).await.unwrap();
        if rec.generation > first && rec.witness().is_some() {
            break rec;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{rec:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let (head, stamp, _) = stamped(&t.shared).await;
    assert_eq!((head.generation, stamp), (first, named.generation));
    t.kill(second);
    // One more upload of the first hold, on its way for all this time. What is in it
    // does not matter: nobody reads it.
    let late = Segment {
        id: SegmentId {
            generation: first,
            txid: head.txid + 1,
        },
        parent_generation: head.generation,
    };
    let keys = bucket_keys(&t.shared).await;
    let one = keys.iter().find(|k| k.contains("t/x/wal/")).unwrap();
    let folder = &one[..one.rfind("wal/").unwrap()];
    let key = StorePath::from(format!("{folder}{}", segment_key(&late)));
    t.shared
        .put(&key, b"a late upload".to_vec().into())
        .await
        .unwrap();
    let plan = plan_restore(&listed(&t.shared).await).unwrap();
    assert_eq!(plan.head(), late.id, "the listing alone ends at it");

    let r = served_by(&t, last, Duration::from_secs(30)).await;
    assert_eq!(r.body.trim(), "1", "what the second hold's reader was told");
    let r = send(t.node(last).addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}
