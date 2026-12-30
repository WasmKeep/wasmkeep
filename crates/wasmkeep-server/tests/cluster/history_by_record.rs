//! ADR 0068 on real nodes: which history is an actor's is said by its ownership record,
//! once the app's upgrade floor and every live node allow it. The orders are those of the
//! model (`sim/tests/support/settled.rs`): holds that die with an upload on its way, which
//! lands later.
//!
//! The nodes report the version that has it, whatever this build's is, and each test says
//! where the app's floor stands. A child of the takeover tests, whose rig it uses; what
//! needs a witness runs in the copy of the suite over TLS only.

use super::*;

use wasmkeep_cluster::actor_restore;
use wasmkeep_cluster::ancestry::{decide, end_of};
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{Listing, Segment, SegmentId, plan_restore, segment_key};

/// The version whose nodes go by the record: this build's own, once it has it.
pub(crate) fn new_minor() -> Minor {
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    this.max(wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE)
}

/// The floor of an app that does not go by its ownership records yet, as a node of this version
/// may find it. `None` from the release after on: its nodes start on no floor that low.
fn gate_shut() -> Option<Minor> {
    let since = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    since.previous().filter(|_| new_minor() == since)
}

/// The app's upgrade floor, raised to `floor`.
async fn finalize_at(store: &Arc<dyn ObjectStore>, floor: Minor) {
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let key = floor::relative_key("default", "default");
    floor::raise(&bucket, &key, floor).await.unwrap();
}

/// A bucket with the app in it, whose records carry the head: finalized at `floor`.
pub(crate) async fn bucket_at(floor: Minor) -> Arc<dyn ObjectStore> {
    use object_store::ObjectStoreExt as _;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let format = StorePath::from(wasmkeep_cluster::app_format::key("", "default", "default"));
    let body = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    shared.put(&format, body.into()).await.unwrap();
    markers_cleaned(&shared, "default", "default").await;
    finalize_at(&shared, floor).await;
    shared
}

pub(crate) fn goes_by_record(config: &mut ActorConfig) {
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
pub(crate) async fn stamped(store: &Arc<dyn ObjectStore>) -> (SegmentId, u64, Requirement) {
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
        in_bucket: recorded.in_bucket,
    };
    let head = SegmentId { generation, txid };
    (head, recorded.set_at, requirement)
}

/// Whom x's record names, and its generation.
pub(crate) async fn held_at(store: &Arc<dyn ObjectStore>) -> (Option<String>, u64) {
    let now = record(store).await.unwrap();
    (now.holder.map(|(node, _)| node), now.generation)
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
        Self::on(bucket_at(floor).await)
    }

    fn on(shared: Arc<dyn ObjectStore>) -> Self {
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
pub(crate) async fn anchors() -> (u64, u64) {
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
async fn a_late_upload_after_a_read(open: bool, floor: Minor) {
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
        return;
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

/// Two tests, not one: each waits for three leases to end, and together they pass the time a test has.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_of_a_restored_history_is_not_taken_back_by_a_late_upload() {
    a_late_upload_after_a_read(true, new_minor()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_the_gate_shut_a_late_upload_takes_a_read_back() {
    let Some(floor) = gate_shut() else { return };
    a_late_upload_after_a_read(false, floor).await;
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
/// and the actor is given up. Nobody was told what that hold restored, so its release keeps
/// the head and stamp that it found, and the next node anchors, and opens the actor.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_refused_anchor_the_event_is_not_run_and_the_next_node_opens() {
    let mut order = Order::new(new_minor()).await;
    order.two_lost().await;
    let first = order.lands(0).await;
    let found = record(&order.shared).await.unwrap();
    let shared = Arc::clone(&order.shared);
    let refusing = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
    *refusing.anchors.lock().unwrap() = Some(Anchors::Refused);
    let c = order.node_on("c", refusing.clone()).await;
    settle().await;
    anchor_fails_on(&c).await;
    let plan = plan_restore(&listed(&order.shared).await).unwrap();
    assert_eq!(plan.head(), first.id, "nothing was written");
    eventually("the hold's release", async || {
        let now = record(&order.shared).await.unwrap();
        now.holder.is_none() && now.generation > found.generation
    })
    .await;
    let kept = record(&order.shared).await.unwrap().recorded.unwrap();
    let found = found.recorded.unwrap();
    assert_eq!((kept.head, kept.set_at), (found.head, found.set_at));
    let before = anchors().await;
    let d = order.node("d").await;
    assert_eq!(read_on(&d, "d").await, "2");
    assert_eq!(anchors().await, (before.0 + 1, before.1));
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
    let Some(floor) = gate_shut() else { return };
    let mut order = Order::new(floor).await;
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
async fn an_empty_tail_behind_a_late_upload_is_resolved_over_tls_only() {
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
    let late = late_upload_on(&t.shared, first, head).await;
    let plan = plan_restore(&listed(&t.shared).await).unwrap();
    assert_eq!(plan.head(), late, "the listing alone ends at it");

    let r = served_by(&t, last, Duration::from_secs(30)).await;
    assert_eq!(r.body.trim(), "1", "what the second hold's reader was told");
    let r = send(t.node(last).addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
}

/// A hold that first brought a witness's tail to the bucket, and then anchors: the hold
/// before it was lost between the two, so the tail is of an earlier one than the last. What
/// the record says after it is the end with the tail in it, by the hold's own stamp, and no
/// tail any more. A clean hand-over after it writes nothing more, and nothing is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_hold_that_brought_a_tail_to_the_bucket_anchors_what_it_makes_over_tls_only() {
    if !over_tls() {
        return;
    }
    let mut t = trio_on(
        bucket_at(new_minor()).await,
        None,
        None,
        &|config: &mut ActorConfig| goes_by_record(config),
    )
    .await;
    let (witness, other) = owned_by_a(&t).await;
    let of_a = record(&t.shared).await.unwrap().generation;
    backlog_on_a(&t, 4).await;
    t.kill("a");
    let lost = lost_with_the_tail_on_its_way(&t, other).await;
    let before = anchors().await;

    let r = served_by(&t, witness, Duration::from_secs(30)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
    let now = record(&t.shared).await.unwrap();
    assert!(now.generation > lost);
    assert_eq!(now.tail(), None, "it is in the bucket");
    let (head, stamp, _) = stamped(&t.shared).await;
    assert_eq!(stamp, now.generation);
    assert_eq!(head.generation, of_a, "the tail's own end");
    let listing = listed(&t.shared).await;
    assert_eq!(plan_restore(&listing).unwrap().head(), head);
    assert_eq!(anchors().await, (before.0 + 1, before.1));
    let r = send(t.node(witness).addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "5"), "{}", r.body);
    let i = t.index(witness);
    released_by(&t.shared, t.nodes.remove(i)).await;
    let (_, stamp, _) = stamped(&t.shared).await;
    assert_eq!(stamp, now.generation);
}

/// `node` takes x over, whose tail it brings to the bucket, and is lost with those uploads
/// on their way: the generation of its hold.
async fn lost_with_the_tail_on_its_way(t: &Trio, node: &str) -> u64 {
    let taker = t.index(node);
    t.flaky[taker].hold_wal_puts.send_replace(true);
    let addr = t.node(node).addr;
    let asking = tokio::spawn(async move {
        loop {
            let _ = poll_get(addr, PATH).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    eventually("the second hold brings the tail", async || {
        t.flaky[taker].held_wal_puts.load(Ordering::SeqCst) > 0
    })
    .await;
    asking.abort();
    t.kill(node);
    let lost = record(&t.shared).await.unwrap();
    assert!(lost.tail().is_some(), "{lost:?}");
    lost.generation
}

/// The same, and the bucket refuses the anchor. That hold ran nothing, but it brought
/// acknowledged writes to the bucket and its record lets go of the tail: so its release says
/// how far they reach, by its own stamp. The next hold has them.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_that_lets_go_of_a_tail_names_a_head_that_reaches_it_over_tls_only() {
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
    let (witness, other) = owned_by_a(&t).await;
    let of_a = record(&t.shared).await.unwrap().generation;
    backlog_on_a(&t, 4).await;
    t.kill("a");
    let lost = lost_with_the_tail_on_its_way(&t, other).await;
    let last = &t.flaky[t.index(witness)];
    *last.anchors.lock().unwrap() = Some(Anchors::Refused);
    let failed = anchors().await.1;
    let started = std::time::Instant::now();
    while anchors().await.1 == failed {
        let r = poll_get(t.node(witness).addr, PATH).await;
        assert_ne!(r.status, 200, "{}", r.body);
        assert!(started.elapsed() < Duration::from_secs(30), "{}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eventually("the hold's release", async || {
        let now = record(&t.shared).await.unwrap();
        now.holder.is_none() && now.generation > lost
    })
    .await;
    let now = record(&t.shared).await.unwrap();
    assert_eq!(now.tail(), None);
    let (head, stamp, _) = stamped(&t.shared).await;
    assert_eq!((head.generation, stamp), (of_a, now.generation));
    assert_eq!(plan_restore(&listed(&t.shared).await).unwrap().head(), head);
    *last.anchors.lock().unwrap() = None;
    let r = served_by(&t, witness, Duration::from_secs(20)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}

/// Nobody answers for the uploads of the tail: whether they are in the bucket is not known.
/// So the hold's release says nothing of them: the record keeps the tail, and the head and
/// stamp that it had. The next hold brings the tail again.
#[tokio::test(flavor = "multi_thread")]
async fn a_tail_whose_uploads_are_not_known_to_be_there_stays_in_the_record_over_tls_only() {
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
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    let found = record(&t.shared).await.unwrap();
    // The witness would take the actor over, and has the writes at hand.
    keep_from_taking(&t, witness);
    t.kill("a");
    let taker = &t.flaky[t.index(other)];
    let all = taker.wal_left.swap(0, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let now = loop {
        let r = poll_get(t.node(other).addr, PATH).await;
        // While its lease lasts, a answers for the actor.
        let from = r.node.as_deref();
        assert!(r.status != 200 || from == Some("a"), "{from:?}: {}", r.body);
        let now = record(&t.shared).await.unwrap();
        if now.generation > found.generation && now.holder.is_none() {
            break now;
        }
        assert!(started.elapsed() < Duration::from_secs(60), "{now:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let tail = now.tail().map(|t| (t.node.as_str(), t.generation));
    assert_eq!(tail, Some((witness, found.generation)));
    let of = |r: &wasmkeep_cluster::node_lease::OwnerRecord| {
        let recorded = r.recorded.as_ref().unwrap();
        (recorded.head, recorded.set_at)
    };
    assert_eq!(of(&now), of(&found));
    taker.wal_left.store(all, Ordering::SeqCst);
    let r = served_by(&t, other, Duration::from_secs(30)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
    assert_eq!(record(&t.shared).await.unwrap().tail(), None);
}

/// A hold that was anchored names a witness after it, and acknowledges a write that only
/// that witness has. The node is lost before its upload: the next hold has the write.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_on_the_witness_after_an_anchor_is_found_by_the_next_hold_over_tls_only() {
    use object_store::ObjectStoreExt as _;
    if !over_tls() {
        return;
    }
    let mut t = trio_on(
        bucket_at(new_minor()).await,
        None,
        None,
        &|config: &mut ActorConfig| goes_by_record(config),
    )
    .await;
    owned_by_a(&t).await;
    released_by(&t.shared, t.nodes.remove(0)).await;
    // A hold in between that restored nothing: its release keeps what it found.
    let mut between = record(&t.shared).await.unwrap();
    between.generation += 1;
    let key = StorePath::from(test_key(Family::Owners, "t/x"));
    t.shared.put(&key, between.encode().into()).await.unwrap();

    let before = anchors().await;
    let r = send_reachable(t.nodes[0].addr, "GET", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    assert_eq!(anchors().await, (before.0 + 1, before.1));
    // Where the holder is: the first node is gone from `nodes`, not from `flaky`.
    let (holder, last) = match r.node.as_deref() {
        Some("b") => ((0, 1), (1, "c")),
        node => {
            assert_eq!(node, Some("c"));
            ((1, 2), (0, "b"))
        }
    };
    eventually("the hold names a witness", async || {
        record(&t.shared).await.unwrap().witness().is_some()
    })
    .await;
    level_started("default").await;
    let bucket = &t.flaky[holder.1];
    bucket.hold_wal_puts.send_replace(true);
    let r = send(t.nodes[holder.0].addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    assert!(bucket.held_wal_puts.load(Ordering::SeqCst) > 0);
    bucket.down.store(true, Ordering::SeqCst);
    let read = read_on(&t.nodes[last.0], last.1).await;
    assert_eq!(read, "2", "the acknowledged write survived");
}

/// Whether this build's own nodes go by the record in an app that they made.
pub(crate) fn is_open() -> bool {
    wasmkeep_cluster::upgrade::this_minor().unwrap() == new_minor()
}

pub(crate) fn head_and_stamp(record: &OwnerRecord) -> (Position, u64) {
    let recorded = record.recorded.as_ref().unwrap();
    (recorded.head, recorded.set_at)
}

/// Gives up what x's record points at, as `wasmkeep actor accept-loss` does with the gate
/// open or shut: the generation whose writes are gone.
pub(crate) async fn accept_loss(store: &Arc<dyn ObjectStore>, open: bool) -> u64 {
    use wasmkeep_cluster::takeover::{Loss, accept_loss, accept_loss_by_record};
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let key = test_key(Family::Owners, "t/x");
    let started = std::time::Instant::now();
    loop {
        // Released by now, or its holder is dead (by its lease, which the caller waited for).
        let free = async |_: &str, _: &str| Ok(false);
        let loss = if open {
            let listing = async || Ok(listed(store).await);
            accept_loss_by_record(&bucket, &key, |_| true, free, listing).await
        } else {
            accept_loss(&bucket, &key, |_| true, free).await
        };
        let loss = loss.unwrap();
        if let Loss::Accepted(given) = loss {
            return given.generation;
        }
        // The waiting taker's release may still be in flight.
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the loss was never accepted: {loss:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The holder's bucket takes nothing and then its witness is lost, so it gives the actor up:
/// its record says how far the writes reach that it acknowledged, how far the bucket has
/// them, and that only that witness has the rest. Then the holder is lost too, and the loss
/// is accepted. What the bucket has becomes the head, by the same stamp: the next node opens
/// the actor with that.
#[tokio::test(flavor = "multi_thread")]
async fn a_head_that_only_a_lost_witness_had_goes_with_the_accepted_loss_over_tls_only() {
    if !over_tls() {
        return;
    }
    let mut t = trio_on(
        bucket_at(new_minor()).await,
        None,
        None,
        &|config: &mut ActorConfig| {
            goes_by_record(config);
            patient(config);
        },
    )
    .await;
    let (witness, other) = owned_by_a(&t).await;
    let of_a = record(&t.shared).await.unwrap().generation;
    keep_from_taking(&t, other);
    backlog_on_a(&t, 4).await;
    let (gone, last) = (t.index(witness), t.index(other));
    t.kill(witness);
    stop_listening(t.nodes.remove(gone)).await;
    let r = send(t.node("a").addr, "POST", PATH, "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    eventually("a gives the actor up", async || {
        record(&t.shared).await.unwrap().holder.is_none()
    })
    .await;
    t.kill("a");
    let (head, stamp, _) = stamped(&t.shared).await;
    assert_eq!(stamp, of_a);
    let plan = plan_restore(&listed(&t.shared).await).unwrap();
    assert!(plan.head().txid < head.txid, "{head:?} is in the bucket");
    let there = record(&t.shared).await.unwrap().recorded.unwrap().in_bucket;
    assert_eq!(there.and_then(end_of), Some(plan.head()));

    assert_eq!(accept_loss(&t.shared, true).await, of_a);
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(Some(head_and_stamp(&rec)), there.map(|head| (head, of_a)));
    assert_eq!(rec.recorded.unwrap().in_bucket, None);
    assert_eq!(rec.recorded.unwrap().loss_accepted, Some(of_a));
    *t.flaky[last].fail_puts_of.lock().unwrap() = None;
    // The witness is gone from `nodes`, not from `flaky`.
    let node = &t.nodes[last - usize::from(last > gone)];
    assert_eq!(read_on(node, other).await, "1", "what the bucket has");
    let r = send(node.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    // It is still said by the record, whatever was written since.
    let now = record(&t.shared).await.unwrap();
    assert!(matches!(head_and_stamp(&now).0, Position::Known { .. }));
    let over = wasmkeep_cluster::takeover::over(&now, of_a);
    assert_eq!(over, Some(wasmkeep_cluster::takeover::Over::LossAccepted));
}

/// A hold dies with an upload on its way. The next one tells what it restored without that,
/// names a witness, and both are lost; the operator accepts the loss. Then the upload lands.
/// The record still says which history the second hold took, so it is left out.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_upload_is_left_out_after_an_accepted_loss_over_tls_only() {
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
    let r = served_by(&t, second, Duration::from_secs(20)).await;
    assert_eq!(r.body.trim(), "1");
    eventually("the second hold names its witness", async || {
        let now = record(&t.shared).await.unwrap();
        now.generation > first && now.witness().is_some()
    })
    .await;
    let named = record(&t.shared).await.unwrap();
    // Both, and nobody else is there: what follows is the operator's.
    t.kill(second);
    t.kill(last);
    let released = OwnerRecord {
        holder: None,
        generation: named.generation + 1,
        recorded: Some(wasmkeep_cluster::recorded_head::RecordedHead {
            witness: None,
            tail: named
                .witness()
                .map(|w| wasmkeep_cluster::recorded_head::Tail {
                    node: w.node,
                    store: w.store,
                    generation: named.generation,
                }),
            ..named.recorded.unwrap()
        }),
    };
    // A taker that found the witness silent.
    let key = StorePath::from(test_key(Family::Owners, "t/x"));
    t.shared.put(&key, released.encode().into()).await.unwrap();
    assert_eq!(accept_loss(&t.shared, true).await, named.generation);
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(head_and_stamp(&rec), head_and_stamp(&named));
    let (head, _, _) = stamped(&t.shared).await;
    let late = late_upload_on(&t.shared, first, head).await;
    let plan = plan_restore(&listed(&t.shared).await).unwrap();
    assert_eq!(plan.head(), late, "the listing alone ends at it");

    let dir = tempfile::tempdir().unwrap();
    let node = node_configured(
        "d",
        dir.path(),
        &t.shared,
        Duration::from_secs(300),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        goes_by_record,
    )
    .await;
    assert_eq!(read_on(&node, "d").await, "1", "what the reader was told");
}

/// A hold tells a history that a late upload is not of. Its next write is on its witness
/// only; both are lost, and the operator accepts the loss. The record says of the head that
/// only the witness had, and of the one that the bucket has: so what was left out stays out,
/// and what was told and was in the bucket is still there.
#[tokio::test(flavor = "multi_thread")]
async fn an_accepted_loss_does_not_bring_back_what_was_left_out_over_tls_only() {
    use object_store::ObjectStoreExt as _;
    if !over_tls() {
        return;
    }
    let mut t = trio_on(
        bucket_at(new_minor()).await,
        None,
        None,
        &|config: &mut ActorConfig| goes_by_record(config),
    )
    .await;
    let (last, second) = owned_by_a(&t).await;
    write_on_a(&t, 2).await;
    eventually("both writes are in the bucket", async || {
        plan_restore(&listed(&t.shared).await).unwrap().head().txid >= 3
    })
    .await;
    // A hold in between that restored nothing, and is lost with an upload on its way.
    released_by(&t.shared, t.nodes.remove(0)).await;
    let mut between = record(&t.shared).await.unwrap();
    between.generation += 1;
    let key = StorePath::from(test_key(Family::Owners, "t/x"));
    t.shared.put(&key, between.encode().into()).await.unwrap();

    let node = |t: &Trio, id: &str| t.index(id) - 1;
    let holder = node(&t, second);
    assert_eq!(read_on(&t.nodes[holder], second).await, "2");
    eventually("the hold names the witness that is left", async || {
        record(&t.shared).await.unwrap().witness().is_some()
    })
    .await;
    level_started("default").await;
    let (end, stamp, said) = stamped(&t.shared).await;
    assert_eq!(stamp, between.generation + 1);
    // The upload lands: built on what was there before the end.
    let segments = listed(&t.shared).await.segments;
    let parent = segments.iter().find(|s| s.id == end).unwrap().parent();
    let late = late_upload_on(&t.shared, between.generation, parent).await;
    let listing = listed(&t.shared).await;
    assert_eq!(plan_restore(&listing).unwrap().head(), late);
    let decided = decide(listing, Some(&said)).unwrap();
    assert_eq!((decided.plan.head(), decided.left_out), (end, 1));

    let bucket = Arc::clone(&t.flaky[t.index(second)]);
    bucket.hold_wal_puts.send_replace(true);
    let r = send(t.nodes[holder].addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
    t.flaky[t.index(last)].down.store(true, Ordering::SeqCst);
    let gone = node(&t, last);
    stop_listening(t.nodes.remove(gone)).await;
    let holder = holder - usize::from(gone < holder);
    let r = send(t.nodes[holder].addr, "POST", PATH, "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    eventually("the holder gives the actor up", async || {
        record(&t.shared).await.unwrap().holder.is_none()
    })
    .await;
    bucket.down.store(true, Ordering::SeqCst);
    let (head, of, _) = stamped(&t.shared).await;
    assert_eq!(
        (head.generation, head.txid, of),
        (stamp, end.txid + 1, stamp)
    );

    assert_eq!(accept_loss(&t.shared, true).await, stamp);
    let (head, of, said) = stamped(&t.shared).await;
    assert_eq!((head, of), (end, stamp));
    let decided = decide(listed(&t.shared).await, Some(&said)).unwrap();
    assert_eq!((decided.plan.head(), decided.left_out), (end, 1));
    let dir = tempfile::tempdir().unwrap();
    let node = node_configured(
        "d",
        dir.path(),
        &t.shared,
        Duration::from_secs(300),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        goes_by_record,
    )
    .await;
    assert_eq!(read_on(&node, "d").await, "2", "what was told");
    let r = send(node.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
}

/// A witness that answers, and says that it has nothing: its disk is another one. The record
/// says how far the writes reach that it acknowledged, so the actor is not opened without
/// them, though the record also says what the bucket has. Only the operator gives them up.
#[tokio::test(flavor = "multi_thread")]
async fn a_witness_that_came_back_empty_is_still_refused_over_tls_only() {
    use object_store::ObjectStoreExt as _;
    if !over_tls() {
        return;
    }
    let mut t = trio_on(
        bucket_at(new_minor()).await,
        None,
        None,
        &|config: &mut ActorConfig| {
            goes_by_record(config);
            patient(config);
        },
    )
    .await;
    let (witness, other) = owned_by_a(&t).await;
    let of_a = record(&t.shared).await.unwrap().generation;
    keep_from_taking(&t, other);
    backlog_on_a(&t, 4).await;
    let (gone, last) = (t.index(witness), t.index(other));
    t.kill(witness);
    stop_listening(t.nodes.remove(gone)).await;
    let r = send(t.node("a").addr, "POST", PATH, "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    eventually("a gives the actor up", async || {
        record(&t.shared).await.unwrap().holder.is_none()
    })
    .await;
    t.kill("a");
    // The other node's store, which never had anything of the actor, in the place of the one
    // that did.
    let lease = StorePath::from(format!("nodes/{other}"));
    let lease = t.shared.get(&lease).await.unwrap().bytes().await.unwrap();
    let lease = wasmkeep_cluster::membership::NodeInfo::decode(&lease).unwrap();
    let mut rec = record(&t.shared).await.unwrap();
    let said = rec.recorded.as_mut().unwrap();
    let there = said.in_bucket.unwrap();
    let tail = said.tail.as_mut().unwrap();
    tail.node = wasmkeep_cluster::recorded_head::NodeName::new(other).unwrap();
    tail.store = wasmkeep_cluster::recorded_head::StoreId(lease.witness_store.unwrap().0);
    let key = StorePath::from(test_key(Family::Owners, "t/x"));
    t.shared.put(&key, rec.encode().into()).await.unwrap();
    *t.flaky[last].fail_puts_of.lock().unwrap() = None;

    // It takes the actor over itself, and asks its own store.
    let node = &t.nodes[last - usize::from(last > gone)];
    let until = std::time::Instant::now() + Duration::from_secs(12);
    while std::time::Instant::now() < until {
        let r = poll_get(node.addr, PATH).await;
        assert_ne!(r.status, 200, "served {}", r.body.trim());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eventually("the last try is over", async || {
        record(&t.shared).await.unwrap().holder.is_none()
    })
    .await;
    let now = record(&t.shared).await.unwrap();
    assert!(now.generation > rec.generation, "nobody tried: {now:?}");
    let refused = logged(&["the recorded head is not visible", "t/x"]);
    assert!(!refused.is_empty(), "not for want of the head");
    assert_eq!(now.recorded, rec.recorded, "all of it stays");

    assert_eq!(accept_loss(&t.shared, true).await, of_a);
    let now = record(&t.shared).await.unwrap();
    assert_eq!(head_and_stamp(&now), (there, of_a));
    assert_eq!(read_on(node, other).await, "1", "what the bucket has");
}

/// One more upload of the hold `of`, on `head`, that was on its way for all this time. What
/// is in it does not matter: nobody reads it.
async fn late_upload_on(store: &Arc<dyn ObjectStore>, of: u64, head: SegmentId) -> SegmentId {
    use object_store::ObjectStoreExt as _;
    let late = Segment {
        id: SegmentId {
            generation: of,
            txid: head.txid + 1,
        },
        parent_generation: head.generation,
    };
    let keys = bucket_keys(store).await;
    let one = keys.iter().find(|k| k.contains("t/x/wal/")).unwrap();
    let folder = &one[..one.rfind("wal/").unwrap()];
    let key = StorePath::from(format!("{folder}{}", segment_key(&late)));
    let body = b"a late upload".to_vec();
    store.put(&key, body.into()).await.unwrap();
    late.id
}

/// A backup, and whoever reads the bucket, takes the history that the nodes take: by the
/// record that the third hold wrote, not by the listing, whose newest object is of a branch
/// that nobody built on.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_and_a_backup_take_the_history_that_the_nodes_take() {
    use wasmkeep_server::history::{self, standing::Standing};
    let mut order = Order::new(new_minor()).await;
    order.two_lost().await;
    let first = order.lands(0).await;
    let shared = Arc::clone(&order.shared);
    let third = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
    let c = order.node_on("c", third.clone()).await;
    assert_eq!(read_on(&c, "c").await, "2");
    third.down.store(true, Ordering::SeqCst);
    let second = order.lands(1).await;

    let dir = tempfile::tempdir().unwrap();
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "default");
    let x = wasmkeep_runtime::ActorAddress::new("default", "t", "x").unwrap();
    let out = dir.path().join("x.db");
    let read = history::export(
        &order.shared,
        &root,
        &x,
        history::Point::Head,
        &out,
        1 << 30,
    );
    let read = read.await.unwrap();
    assert_eq!(
        (read.position, &read.standing),
        (first.id, &Standing::Certified)
    );
    assert_eq!(read.left_out, 1);

    // The same in an archive that keeps every object of the bucket. These nodes run a
    // component of their own: a backup wants a deploy.
    for (key, body) in [
        ("current", "v1 1 3\n"),
        ("v1/manifest", "wasmkeep-manifest 1\n"),
    ] {
        use object_store::ObjectStoreExt as _;
        let key = StorePath::from(format!("apps/default/default/{key}"));
        order.shared.put(&key, body.into()).await.unwrap();
    }
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let args = ["create", "--bucket", "s3://live", "--to", "s3://archive"];
    let args = [&args[..], &["--app", "default/default", "--history", "all"]].concat();
    super::super::restore::archive_command(&args, &order.shared, &archive).await;
    let runs = bucket_keys(&archive).await;
    let entries = runs.iter().filter(|k| k.contains("/actors/"));
    let mut said = String::new();
    for key in entries {
        use object_store::ObjectStoreExt as _;
        let body = archive.get(&StorePath::from(key.as_str())).await.unwrap();
        said.push_str(&String::from_utf8_lossy(&body.bytes().await.unwrap()));
    }
    // Each entry is a string of the archive's own.
    let said = said.replace("\\\"", "\"");
    assert!(said.contains(&segment_key(&second)), "kept: {said}");
    let by = format!("\"set_at\":{}", stamped(&order.shared).await.1);
    assert!(said.contains("\"read_by\"") && said.contains(&by), "{said}");
    assert!(!said.contains("\"provisional\":\""), "{said}");
    drop(c);
}

/// `actor restore` of x at the head that `read` shows, as the live history of the app: what
/// is staged, and its request, which names that head.
async fn restore_read_of(read: &Arc<dyn ObjectStore>) -> (Vec<u8>, actor_restore::Request) {
    use wasmkeep_server::history::{self, Point};
    let (bytes, request) = super::super::restore::actor_restore_stage(read, "x").await;
    let dir = tempfile::tempdir().unwrap();
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "default");
    let x = wasmkeep_runtime::ActorAddress::new("default", "t", "x").unwrap();
    let out = dir.path().join("x.db");
    let export = history::export_raw(read, &root, &x, Point::Head, &out, 1 << 20);
    let export = export.await.unwrap();
    let end = export.position;
    let request = actor_restore::Request {
        source: format!("live {}:{}", end.generation, end.txid),
        app: Some(wasmkeep_server::blobs::epoch(None, None)),
        origin: Some(actor_restore::Origin {
            end,
            checksum: export.raw_checksum,
        }),
        ..request
    };
    (bytes, request)
}

/// The source of an actor's restore is of the history that its node has, or nothing is
/// replaced: one staged from the branch that the record leaves out has the same transaction
/// number, and a whole database. So is one that says nothing of where it is of, since the
/// command that staged it went by the listing. An archive's is not asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_of_the_branch_that_was_left_out_is_refused() {
    use super::super::restore::{actor_restore_submit, restore_ended};
    let mut order = Order::new(new_minor()).await;
    order.two_lost().await;
    let first = order.lands(0).await;
    let c = order.node("c").await;
    assert_eq!(read_on(&c, "c").await, "2");
    let second = order.lands(1).await;
    assert_eq!(second.id.txid, first.id.txid);

    // As the listing alone has it: the later hold's.
    let by_listing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for key in bucket_keys(&order.shared).await {
        use object_store::ObjectStoreExt as _;
        if key.contains("t/x/") && !key.contains("/owners/") {
            let key = StorePath::from(key);
            let body = order.shared.get(&key).await.unwrap().bytes().await.unwrap();
            by_listing.put(&key, body.into()).await.unwrap();
        }
    }
    let other_branch = restore_read_of(&by_listing).await;
    assert_eq!(other_branch.1.origin.unwrap().end, second.id);
    let own = restore_read_of(&order.shared).await;
    assert_eq!(own.1.origin.unwrap().end, first.id);

    let changed = |of: &(Vec<u8>, actor_restore::Request),
                   change: fn(&mut actor_restore::Request)| {
        let (bytes, mut request) = of.clone();
        change(&mut request);
        (bytes, request)
    };
    let another_database = changed(&own, |r| r.origin.as_mut().unwrap().checksum ^= 1);
    let not_said = changed(&own, |r| r.origin = None);
    let of_an_archive = changed(&other_branch, |r| {
        r.origin = None;
        r.source = "backup run-1 2:2".into();
    });
    let before = (stamped(&order.shared).await, read_on(&c, "c").await);
    for (id, stage, outcome, why) in [
        ("1", &other_branch, "refused", "not of the history"),
        ("2", &another_database, "refused", "not of the history"),
        ("3", &not_said, "refused", "ask for the restore again"),
        ("4", &own, "done", ""),
        // The actor went on from there: what it was is still of its history.
        ("5", &own, "done", ""),
        ("6", &of_an_archive, "done", ""),
    ] {
        let id = format!("{id:0>16}");
        let key = actor_restore_submit(&order.shared, "x", &id, stage).await;
        eventually("the restore ended", async || {
            restore_ended(&order.shared, &key).await.is_some()
        })
        .await;
        let (ended, said) = restore_ended(&order.shared, &key).await.unwrap();
        assert_eq!(ended, outcome, "{id}: {said}");
        assert!(said.contains(why), "{id}: {said}");
        if outcome == "refused" {
            let now = (stamped(&order.shared).await, read_on(&c, "c").await);
            assert_eq!(now, before, "{id}: nothing was replaced");
        }
    }
    drop(c);
}

/// A restore of the whole app writes each actor's record: the first node that opens one has
/// nothing to write before it answers, and a backup made before that is certified.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_app_opens_without_an_anchor() {
    use super::super::app_delete::{app_node_following_as, deploy};
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    deploy(&store).await.unwrap();
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&store), "");
    let floor_key = floor::relative_key("default", "shop");
    floor::raise(&bucket, &floor_key, new_minor())
        .await
        .unwrap();
    let format = StorePath::from(wasmkeep_cluster::app_format::key("", "default", "shop"));
    let body = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
    store.put(&format, body.into()).await.unwrap();
    markers_cleaned(&store, "default", "shop").await;

    let version = format!("{}.0", new_minor());
    let dir = tempfile::tempdir().unwrap();
    let node = app_node_following_as("a", dir.path(), &store, Some(&version));
    let (a, follow) = node.await.unwrap();
    for n in ["1", "2"] {
        let r = send_runnable(a.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!((r.status, r.body.trim()), (200, n), "{}", r.body);
    }
    follow.abort();
    stop_listening(a).await;
    let owner = StorePath::from("state/default/shop/owners/t/x");
    let owner_now = async || {
        let body = store.get(&owner).await.unwrap().bytes().await.unwrap();
        wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap()
    };
    eventually("the release of a clean stop", async || {
        owner_now().await.holder.is_none()
    })
    .await;
    let before = owner_now().await;

    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let create = ["create", "--bucket", "s3://live", "--to", "s3://archive"];
    let create = [&create[..], &["--app", "default/shop"]].concat();
    let run = super::super::restore::archive_command(&create, &store, &archive).await;
    let run = run.unwrap();
    restore_in_place(&run, &archive, &store).await;
    let restored = owner_now().await;
    assert_eq!(restored.holder, None);
    assert!(restored.generation > before.generation);
    let recorded = restored.recorded.unwrap();
    assert_eq!(recorded.set_at, restored.generation);
    assert_eq!(recorded.head, before.recorded.unwrap().head);
    // Not refused: nothing in it is provisional, though no node has seen the actor since.
    let again = super::super::restore::archive_command(&create, &store, &archive).await;
    restore_in_place(&again.unwrap(), &archive, &store).await;

    let dir = tempfile::tempdir().unwrap();
    let node = app_node_following_as("b", dir.path(), &store, Some(&version));
    let (b, follow) = node.await.unwrap();
    let r = send_runnable(b.addr, "GET", "/actor/t/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    let held = owner_now().await;
    assert!(held.holder.is_some());
    let page = metrics_page().await;
    let of_shop =
        |l: &&str| l.starts_with("wasmkeep_ownership_anchors_total{") && l.contains("\"shop\"");
    for line in page.lines().filter(of_shop) {
        assert!(line.ends_with(" 0"), "{line}");
    }
    follow.abort();
}

/// A node that read the gate as shut a moment ago takes an actor that a restore of the whole
/// app put back since. What landed late of the history from before goes on from that same
/// head: the record says that it is not of the history, and the node asks again.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_read_as_shut_is_read_again_for_a_stamp_that_only_an_open_one_leaves() {
    use object_store::ObjectStoreExt as _;
    let mut below = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    below.minor -= 1;
    let mut order = Order::new(below).await;
    let shared = Arc::clone(&order.shared);
    let first = order.node("a").await;
    settle().await;
    let r = send(first.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    released_by(&shared, first).await;

    let node = order.node("b").await;
    settle().await;
    let r = send(node.addr, "POST", "/actor/t/other/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    // It has just read "shut". The app is finalized, and restored.
    finalize_at(&shared, new_minor()).await;
    let (head, _, _) = stamped(&shared).await;
    let mut restored = record(&shared).await.unwrap();
    restored.generation = 7;
    restored.recorded.as_mut().unwrap().set_at = 7;
    let owner = StorePath::from("state/default/default/owners/t/x");
    shared.put(&owner, restored.encode().into()).await.unwrap();
    let late = late_upload_on(&shared, 4, head).await;
    assert_eq!(plan_restore(&listed(&shared).await).unwrap().head(), late);

    let r = poll_get(node.addr, PATH).await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

fn record_key(actor: &str) -> StorePath {
    StorePath::from(test_key(Family::Owners, &format!("t/{actor}")))
}

/// The ownership record of the actor `name` of class t.
async fn record_of(
    store: &Arc<dyn ObjectStore>,
    name: &str,
) -> wasmkeep_cluster::node_lease::OwnerRecord {
    use object_store::ObjectStoreExt as _;
    let body = store.get(&record_key(name)).await.unwrap().bytes().await;
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body.unwrap()).unwrap()
}

/// How a reader without a hold finds the history of `name`.
async fn standing_of(
    store: &Arc<dyn ObjectStore>,
    name: &str,
) -> wasmkeep_server::history::standing::Standing {
    use wasmkeep_server::history;
    let dir = tempfile::tempdir().unwrap();
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "default");
    let actor = wasmkeep_runtime::ActorAddress::new("default", "t", name).unwrap();
    let (point, out) = (history::Point::Head, dir.path().join("x.db"));
    let read = history::export(store, &root, &actor, point, &out, 1 << 30);
    read.await.unwrap().standing
}

/// The record of `name` as a hold released it that only read, on a node that keeps no head
/// in the records.
async fn without_head(store: &Arc<dyn ObjectStore>, name: &str) {
    use object_store::ObjectStoreExt as _;
    let mut was = record_of(store, name).await;
    assert_eq!(was.holder, None);
    was.recorded = None;
    was.generation += 1;
    let body = was.encode().into();
    store.put(&record_key(name), body).await.unwrap();
}

fn durable(name: &str) -> String {
    format!("/actor/t/{name}/durable")
}

/// When the records of now are old enough for the pass.
fn an_hour_on() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    u64::try_from(now.unwrap().as_millis()).unwrap() + 60 * 60 * 1_000
}

/// The actors that this process's passes had stamped.
async fn stamped_by_the_pass() -> u64 {
    let series =
        "wasmkeep_proved_actors_total{tenant=\"default\",app=\"default\",outcome=\"stamped\"} ";
    let page = metrics_page().await;
    let found = page.lines().find_map(|l| l.strip_prefix(series));
    found.map_or(0, |n| n.trim().parse().unwrap())
}

async fn unproven(state: &str) -> Option<u64> {
    let series = format!(
        "wasmkeep_unproven_actors{{tenant=\"default\",app=\"default\",state=\"{state}\"}} "
    );
    let page = metrics_page().await;
    let found = page.lines().find_map(|l| l.strip_prefix(series.as_str()));
    found.map(|n| n.trim().parse().unwrap())
}

/// Before the app is finalized a hold writes and dies, and the next one only reads and dies:
/// nothing says that the history ends where it does. Another actor was let go by a node that
/// keeps no head. The pass stamps both once, with no anchor, takes the first from the node
/// that is gone, and leaves alone what a node has and what points at a witness.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_stamps_the_actors_that_sleep() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::history::standing::Standing;
    let mut below = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    below.minor -= 1;
    let mut order = Order::new(below).await;
    let shared = Arc::clone(&order.shared);
    let first = order.node("n").await;
    settle().await;
    for name in ["other", "tailed"] {
        let r = send(first.addr, "POST", &durable(name), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    stop_listening(first).await;
    eventually("the releases of a clean stop", async || {
        record_of(&shared, "other").await.holder.is_none()
            && record_of(&shared, "tailed").await.holder.is_none()
    })
    .await;
    without_head(&shared, "other").await;
    let mut tailed = record_of(&shared, "tailed").await;
    let recorded = tailed.recorded.as_mut().unwrap();
    recorded.tail = Some(wasmkeep_cluster::recorded_head::Tail {
        node: wasmkeep_cluster::recorded_head::NodeName::new("gone").unwrap(),
        store: wasmkeep_cluster::recorded_head::StoreId([7; 16]),
        generation: tailed.generation,
    });
    let body = tailed.encode().into();
    shared.put(&record_key("tailed"), body).await.unwrap();

    for (id, which) in [("a", 0), ("b", 1)] {
        let node = order.node_on(id, order.cut[which].clone()).await;
        settle().await;
        if which == 0 {
            let r = send(node.addr, "POST", PATH, "").await;
            assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        } else {
            assert_eq!(read_on(&node, id).await, "1");
        }
        let cut = &order.cut[which];
        cut.fail_owner_releases.store(true, Ordering::SeqCst);
        cut.down.store(true, Ordering::SeqCst);
        stop_listening(node).await;
    }
    finalize_at(&shared, new_minor()).await;
    assert_eq!(held_at(&shared).await.0.as_deref(), Some("b"));
    for name in ["x", "other"] {
        let found = standing_of(&shared, name).await;
        assert!(
            matches!(found, Standing::Provisional(_)),
            "{name}: {found:?}"
        );
    }

    let c = order.node("c").await;
    settle().await;
    let r = send(c.addr, "POST", &durable("mine"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let (mine, tailed) = (
        record_of(&shared, "mine").await,
        record_of(&shared, "tailed").await,
    );
    let anchored = anchors().await;
    let had = [
        record_of(&shared, "x").await.generation,
        record_of(&shared, "other").await.generation,
    ];
    for (name, had) in ["x", "other"].into_iter().zip(had) {
        // A round leaves x alone for as long as the lease of the node that is gone may run.
        eventually("a round took it and let it go", async || {
            c.service.prove_histories_at(an_hour_on()).await;
            let now = record_of(&shared, name).await;
            now.generation > had && now.holder.is_none()
        })
        .await;
        let now = record_of(&shared, name).await;
        assert_eq!(now.generation, had + 1, "{name}: one hold");
        assert_eq!(now.recorded.unwrap().set_at, now.generation, "{name}");
        assert_eq!(standing_of(&shared, name).await, Standing::Certified);
    }
    assert_eq!(record_of(&shared, "mine").await, mine, "held here");
    assert_eq!(record_of(&shared, "tailed").await, tailed, "on a witness");
    assert_eq!(unproven("waiting").await, Some(0));
    assert_eq!(unproven("witness").await, Some(1));
    assert_eq!(unproven("stuck").await, Some(0));

    // Once: the next round takes nobody, and who wakes them finds a settled history.
    c.service.prove_histories_at(an_hour_on()).await;
    assert_eq!(record_of(&shared, "x").await.generation, had[0] + 1);
    for name in ["x", "other"] {
        let r = send(c.addr, "GET", &durable(name), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    assert_eq!(anchors().await, anchored);
}

/// A node that has served nothing since it started goes over the actors that sleep too.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_served_nothing_stamps_an_actor_that_sleeps() {
    use wasmkeep_server::history::standing::Standing;
    let mut order = Order::new(new_minor()).await;
    let shared = Arc::clone(&order.shared);
    let first = order.node("n").await;
    settle().await;
    let r = send(first.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    released_by(&shared, first).await;
    without_head(&shared, "x").await;
    let had = record_of(&shared, "x").await.generation;
    let quiet = order.node("c").await;
    settle().await;
    quiet.service.prove_histories_at(an_hour_on()).await;
    assert_eq!(record_of(&shared, "x").await.generation, had + 1, "taken");
    eventually("its release says it", async || {
        standing_of(&shared, "x").await == Standing::Certified
    })
    .await;
}

/// The bucket does not give an object of an actor's history: the pass takes the actor, its
/// restore fails, and it is left for a day and counted, not taken again by each round.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_whose_restore_fails_is_left_for_a_day() {
    let mut order = Order::new(new_minor()).await;
    let shared = Arc::clone(&order.shared);
    let first = order.node("n").await;
    settle().await;
    let r = send(first.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    released_by(&shared, first).await;
    without_head(&shared, "x").await;
    let had = record_of(&shared, "x").await.generation;
    let c = order.node_on("c", order.cut[0].clone()).await;
    settle().await;
    // It has read the app's settings.
    let r = send(c.addr, "POST", &durable("mine"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let keys = bucket_keys(&shared).await;
    let newest = keys.into_iter().rfind(|k| k.contains("t/x/"));
    *order.cut[0].fail_gets_of.lock().unwrap() = newest;
    c.service.prove_histories_at(an_hour_on()).await;
    assert_eq!(record_of(&shared, "x").await.generation, had + 1, "taken");
    assert_eq!(unproven("stuck").await, Some(1));
    assert_eq!(unproven("waiting").await, Some(0));
    for _ in 0..2 {
        c.service.prove_histories_at(an_hour_on()).await;
    }
    assert_eq!(record_of(&shared, "x").await.generation, had + 1, "once");
    assert_eq!(unproven("stuck").await, Some(1));

    *order.cut[0].fail_gets_of.lock().unwrap() = None;
    let two_days = an_hour_on() + 2 * 24 * 60 * 60 * 1_000;
    c.service.prove_histories_at(two_days).await;
    assert_eq!(record_of(&shared, "x").await.generation, had + 2);
    assert_eq!(unproven("stuck").await, Some(0));
}

/// Actors that sleep are woken, on the node of the pass and on another, while the pass goes
/// over them. Every write is there once, and is told to whoever asks next.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_that_stamps_beside_wakes_loses_nothing() {
    use wasmkeep_server::history::standing::Standing;
    let mut order = Order::new(new_minor()).await;
    let shared = Arc::clone(&order.shared);
    let names: Vec<String> = (0..12).map(|n| format!("s{n}")).collect();
    let first = order.node("n").await;
    settle().await;
    for name in &names {
        let r = send(first.addr, "POST", &durable(name), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    stop_listening(first).await;
    for name in &names {
        eventually("the release of a clean stop", async || {
            record_of(&shared, name).await.holder.is_none()
        })
        .await;
        without_head(&shared, name).await;
        let found = standing_of(&shared, name).await;
        assert!(
            matches!(found, Standing::Provisional(_)),
            "{name}: {found:?}"
        );
    }
    let (c, d) = (order.node("c").await, order.node("d").await);
    settle().await;
    let wakes = futures_util::future::join_all(names.iter().enumerate().map(|(n, name)| {
        let to = if n % 2 == 0 { c.addr } else { d.addr };
        async move {
            tokio::time::sleep(Duration::from_millis(15 * n as u64)).await;
            // Refused is not applied: whoever asks tries again.
            for _ in 0..100 {
                let r = send(to, "POST", &durable(name), "").await;
                if r.status == 200 {
                    return (name, r.body.trim().to_owned());
                }
                assert_eq!(r.status, 503, "{name}: {}{}", r.head, r.body);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("{name} never answered");
        }
    }));
    let before = stamped_by_the_pass().await;
    let (woken, ()) = tokio::join!(wakes, c.service.prove_histories_at(an_hour_on()));
    let took = stamped_by_the_pass().await - before;
    assert!(took > 0, "the pass took nobody: nothing was beside a wake");
    for (name, said) in woken {
        assert_eq!(said, "2", "{name}");
    }
    stop_listening(c).await;
    stop_listening(d).await;
    for name in &names {
        eventually("the release of a clean stop", async || {
            record_of(&shared, name).await.holder.is_none()
        })
        .await;
        assert_eq!(standing_of(&shared, name).await, Standing::Certified);
    }
    let last = order.node("e").await;
    settle().await;
    for name in &names {
        let r = send(last.addr, "GET", &durable(name), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "2"), "{name}: {}", r.body);
    }
}

/// The app records heads from now on, as `app format --enable` says it to nodes that run.
async fn switched_on(store: &Arc<dyn ObjectStore>) {
    let key = wasmkeep_cluster::app_format::key("", "default", "default");
    let enabled = wasmkeep_server::apps::enable_recorded_head(store, &key).await;
    assert!(enabled.unwrap());
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), "");
    let told = wasmkeep_cluster::control::announce(&keys, "the switch").await;
    told.unwrap();
}

async fn gate_opens(store: &Arc<dyn ObjectStore>) {
    use wasmkeep_server::history::standing::Gate;
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "default");
    eventually("every node goes by the records", async || {
        matches!(Gate::of(store, &root).await, Gate::Open { .. })
    })
    .await;
}

/// The switch of an app that runs (section 7): three nodes take writes without a pause, one
/// is lost in the middle of it. What a node took before is let go, an actor that sleeps and
/// one with an open socket too, and only then does the gate open. Every write that was
/// acknowledged is there after it.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_switches_to_recorded_heads_while_it_runs() {
    use futures_util::StreamExt as _;
    use std::sync::atomic::AtomicUsize;
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&shared, "default", "default").await;
    finalize_at(&shared, new_minor()).await;
    let mut order = Order::on(Arc::clone(&shared));
    let (a, b) = (order.node("a").await, order.node("b").await);
    let c = order.node_on("c", order.cut[0].clone()).await;
    settle().await;
    let r = send(a.addr, "POST", &durable("still"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/actor/t/s", a.addr))
        .await
        .unwrap();
    assert_eq!(record_of(&shared, "still").await.recorded, None);

    // The last one is lost once the switch is under way.
    let nodes = Arc::new([a.addr, b.addr, c.addr]);
    let (alive, over) = (
        Arc::new(AtomicUsize::new(3)),
        Arc::new(AtomicBool::new(false)),
    );
    let writers: Vec<_> = (0..9_usize)
        .map(|n| {
            let (nodes, alive, over) = (Arc::clone(&nodes), Arc::clone(&alive), Arc::clone(&over));
            tokio::spawn(async move {
                let name = format!("w{n}");
                let (mut told, mut tried) = (0_u64, 0_u64);
                for turn in 0.. {
                    if over.load(Ordering::SeqCst) {
                        break;
                    }
                    // Mostly to one node, so that each holds some.
                    let at = if turn % 5 == 4 { n + 1 } else { n };
                    let to = nodes[at % alive.load(Ordering::SeqCst)];
                    tried += 1;
                    let r = send(to, "POST", &durable(&name), "").await;
                    if r.status == 200 {
                        let now: u64 = r.body.trim().parse().unwrap();
                        assert!(now > told && now <= tried, "{name}: {now} after {told}");
                        told = now;
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                (name, told, tried)
            })
        })
        .collect();
    // One that has taken nothing yet does not know the setting: its next heartbeat says it.
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&shared), "");
    eventually("no node goes by the records", async || {
        let says = wasmkeep_cluster::membership::all_heartbeats(&keys).await;
        says.is_ok_and(|n| n.len() == 3 && n.iter().all(|n| !n.can_history_by_record))
    })
    .await;

    switched_on(&shared).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    alive.store(2, Ordering::SeqCst);
    order.cut[0].down.store(true, Ordering::SeqCst);
    let closed = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(message) = ws.next().await {
            if let Ok(tokio_tungstenite::tungstenite::Message::Close(Some(frame))) = message {
                return u16::from(frame.code);
            }
        }
        0
    });
    assert_eq!(closed.await.unwrap(), 1012);
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while ws.next().await.is_some() {}
    })
    .await;
    gate_opens(&shared).await;
    for name in ["still", "s"] {
        assert_eq!(record_of(&shared, name).await.holder, None, "{name}");
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    over.store(true, Ordering::SeqCst);
    for writer in writers {
        let (name, told, tried) = writer.await.unwrap();
        assert!(told > 0, "{name}");
        let r = poll_get(b.addr, &durable(&name)).await;
        let there: u64 = r.body.trim().parse().unwrap();
        assert!(
            there >= told && there <= tried,
            "{name}: {there}, told {told}"
        );
        let recorded = record_of(&shared, &name).await.recorded;
        assert!(recorded.is_some(), "{name}: taken with the head");
    }
    let r = send(b.addr, "GET", &durable("still"), "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    drop(c);
}

/// An actor that is written without a pause, on a slow bucket, does not hold the switch up:
/// it is let go between two of its events. Every write that was acknowledged is there after
/// it, and none is there twice.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_is_never_idle_is_switched() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&shared, "default", "default").await;
    finalize_at(&shared, new_minor()).await;
    let mut order = Order::on(Arc::clone(&shared));
    order.cut[0].delay_wal_ms.store(100, Ordering::SeqCst);
    let a = order.node_on("a", order.cut[0].clone()).await;
    let b = order.node("b").await;
    settle().await;
    let r = send(a.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let over = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..6)
        .map(|n| {
            let (over, to) = (Arc::clone(&over), if n == 0 { b.addr } else { a.addr });
            tokio::spawn(async move {
                let mut told = Vec::new();
                let mut unknown = 0;
                while !over.load(Ordering::SeqCst) {
                    let r = send(to, "POST", PATH, "").await;
                    if r.status == 200 {
                        told.push(r.body.trim().parse::<u64>().unwrap());
                    } else {
                        unknown += 1;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
                (told, unknown)
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(record(&shared).await.unwrap().recorded, None);
    switched_on(&shared).await;
    let began = std::time::Instant::now();
    gate_opens(&shared).await;
    let took = began.elapsed();
    over.store(true, Ordering::SeqCst);
    let (mut told, mut unknown) = (vec![1], 0);
    for writer in writers {
        let (more, failed) = writer.await.unwrap();
        told.extend(more);
        unknown += failed;
    }
    let count = told.len();
    told.sort_unstable();
    told.dedup();
    assert_eq!(told.len(), count, "a number was given twice");
    let last: u64 = read_on_any(b.addr).await;
    let most = u64::try_from(count + unknown).unwrap();
    assert!(
        told.last() <= Some(&last) && last <= most,
        "{last}, {told:?}"
    );
    assert!(last >= u64::try_from(count).unwrap(), "{last} of {count}");
    assert!(record(&shared).await.unwrap().recorded.is_some());
    assert!(took < Duration::from_secs(12), "{took:?}");
}

/// What x says, whichever node has it.
async fn read_on_any(addr: SocketAddr) -> u64 {
    poll_get(addr, PATH).await.body.trim().parse().unwrap()
}

/// The switch of a node whose read of the setting has no answer when it is told: it reads it
/// again at the next look, lets go of what it has, and the gate opens.
#[tokio::test(flavor = "multi_thread")]
async fn a_switch_whose_first_read_fails_is_made_at_the_next() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    markers_cleaned(&shared, "default", "default").await;
    finalize_at(&shared, new_minor()).await;
    let mut order = Order::on(Arc::clone(&shared));
    let a = order.node_on("a", order.cut[0].clone()).await;
    settle().await;
    let r = send(a.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    assert_eq!(record(&shared).await.unwrap().recorded, None);
    let setting = wasmkeep_cluster::app_format::key("", "default", "default");
    *order.cut[0].fail_gets_of.lock().unwrap() = Some(setting);
    switched_on(&shared).await;
    // Several looks at what changed, a second apart.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(record(&shared).await.unwrap().holder.is_some());
    *order.cut[0].fail_gets_of.lock().unwrap() = None;
    gate_opens(&shared).await;
    assert_eq!(record(&shared).await.unwrap().holder, None, "let go");
    let r = send(a.addr, "GET", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// An app that nobody deployed before is born with the head in its records: its first node
/// writes one from the first actor on, and goes by it.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_is_born_with_recorded_heads() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut order = Order::on(Arc::clone(&shared));
    let a = order.node("a").await;
    settle().await;
    let r = send(a.addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    assert!(record(&shared).await.unwrap().recorded.is_some());
    gate_opens(&shared).await;
}

/// `backup restore --in-place` of default/shop, by the version of these tests' nodes.
async fn restore_in_place(run: &str, archive: &Arc<dyn ObjectStore>, live: &Arc<dyn ObjectStore>) {
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let args = ["backup", "restore", "--from", "s3://archive", "--run", run];
    let rest = [
        "--app",
        "default/shop",
        "--bucket",
        "s3://live",
        "--in-place",
    ];
    let cli = Cli::parse_from([&args[..], &rest].concat());
    let command = cli.command.as_version(new_minor());
    let quiet = Duration::from_millis(10);
    wasmkeep_cli::backup::execute_with_stores(&command, archive, "", live, "", quiet)
        .await
        .unwrap();
}
