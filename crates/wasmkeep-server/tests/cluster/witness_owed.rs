//! ADR 0046, amendment of 2026-12-25, on three real nodes: writes that only a
//! witness holds, whose owner is gone, are brought into the bucket though
//! nobody calls their actor. A child of the takeover tests, whose rig it uses;
//! like them it runs in the copy of the suite over TLS only.

use super::*;
use object_store::ObjectStoreExt as _;

#[path = "witness_older.rs"]
mod older;

/// How long a tenure is quiet before its witness looks, on these nodes.
const OWED: Duration = Duration::from_secs(1);
/// By when its writes are in the bucket: the look, twice in that time, the
/// owner's lease run out (8 s and its grace), and tries in between that came
/// too early, each a wait twice as long as the one before.
const HOME: Duration = Duration::from_secs(35);

fn soon(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().witness_owed_after = OWED;
}

async fn soon_trio() -> Trio {
    trio_adjusted(None, None, soon).await
}

impl Trio {
    /// Stops the nodes `ids`, each as a node whose bucket stopped answering for
    /// good: what it had on its way never lands.
    async fn cut_and_stop(&mut self, ids: &[&str]) {
        for id in ids {
            let i = self.index(id);
            self.flaky[i].hold_wal_puts.send_replace(true);
            let at = self
                .nodes
                .iter()
                .position(|n| n._stop.data.as_path() == self._dirs[i].path());
            drop(self.nodes.remove(at.unwrap()));
        }
        for id in ids {
            after_stopped(self._dirs[self.index(id)].path()).await;
            let i = self.index(id);
            self.flaky[i].down.store(true, Ordering::SeqCst);
        }
    }

    /// Starts `id` again over its data directory, with a bucket that answers.
    async fn start_anew(&mut self, id: &str) {
        let i = self.index(id);
        self.flaky[i] = Arc::new(Flaky::new(
            Arc::clone(&self.shared),
            Arc::new(AtomicBool::new(false)),
        ));
        self.start_on(id).await;
    }

    /// [`Self::start_anew`], over the bucket as `flaky` of `id` has it.
    async fn start_on(&mut self, id: &str) {
        let i = self.index(id);
        let store: Arc<dyn ObjectStore> = Arc::clone(&self.flaky[i]) as Arc<dyn ObjectStore>;
        let data = self._dirs[i].path().to_owned();
        let node = node_configured(
            id,
            &data,
            &store,
            Duration::from_secs(30),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                no_placement(config);
                config.peer_held.insert("t".into());
                patient(config);
                soon(config);
            },
        )
        .await;
        self.nodes.push(node);
    }

    fn at(&self, id: &str) -> &Node {
        let data = self._dirs[self.index(id)].path();
        self.nodes.iter().find(|n| n._stop.data == data).unwrap()
    }
}

fn owed(page: &str, outcome: &str) -> u64 {
    value(
        page,
        &format!("wasmkeep_witness_owed_total{{outcome=\"{outcome}\"}}"),
    )
}

/// Waits until `x`'s record points at no store and names nobody: its writes
/// came home and the actor was let go. Reads the bucket alone, calls no actor.
async fn home(t: &Trio) -> OwnerRecord {
    let started = std::time::Instant::now();
    loop {
        let rec = record(&t.shared).await.unwrap();
        if !rec.carries() && rec.holder.is_none() {
            return rec;
        }
        assert!(
            started.elapsed() < HOME,
            "the writes stayed on the witness: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every node stopped while the bucket was slow, the owner before its
/// acknowledged writes had landed: started again, the cluster brings them into
/// the bucket by itself. While the owner lived, slow or not, its witness left
/// the actor alone.
#[tokio::test(flavor = "multi_thread")]
async fn writes_owed_after_a_stop_come_home_though_nobody_calls() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    tokio::time::sleep(OWED * 4).await;
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.holder.as_ref().map(|(n, _)| n.as_str()), Some("a"));
    assert_eq!(rec.generation, 1, "taken from an owner that is live");

    t.cut_and_stop(&["a", witness, other]).await;
    assert!(record(&t.shared).await.unwrap().carries());
    for id in ["a", "b", "c"] {
        t.start_anew(id).await;
    }
    home(&t).await;
    let page = metrics_page().await;
    assert_eq!(owed(&page, "home"), 1);
    assert_eq!(value(&page, "wasmkeep_witness_bytes"), 0);
    // The witness lost now, with its disk: every write is served.
    t.cut_and_stop(&[witness]).await;
    let r = served(&t, other).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}

/// Polls `GET` on `node` until some node serves `x`.
async fn served(t: &Trio, node: &str) -> Reply {
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(t.at(node).addr, PATH).await;
        if r.status == 200 {
            return r;
        }
        assert!(started.elapsed() < HOME, "never served: {}", r.body);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The owner back at the same time, called at once, and the third node taking
/// the actor over again and again while the witness does: one of them wins each
/// time, every acknowledged write is served, and the writes after them too.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_back_and_two_takers_at_once_lose_nothing() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    t.cut_and_stop(&["a", witness, other]).await;
    for id in [witness, other, "a"] {
        t.start_anew(id).await;
    }
    let until = std::time::Instant::now() + OWED * 6;
    let mut expected = 4;
    while std::time::Instant::now() < until {
        let (_, _, r) = tokio::join!(
            t.at(other).service.take_for_tests("t", "x"),
            t.at(witness).service.take_for_tests("t", "x"),
            send(t.at("a").addr, "POST", PATH, ""),
        );
        if r.status == 200 {
            expected += 1;
            assert_eq!(r.body.trim(), expected.to_string());
        }
    }
    assert!(expected > 4, "never served");
    let r = served(&t, "a").await;
    assert_eq!(r.body.trim(), expected.to_string());
}

/// The witness lost in the middle, between its acquisition of the actor and its
/// uploads: the record keeps the tail, and once it is back it brings the writes
/// home.
#[tokio::test(flavor = "multi_thread")]
async fn a_witness_lost_while_it_brings_writes_home_does_it_when_it_is_back() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    t.cut_and_stop(&["a", witness, other]).await;
    let i = t.index(witness);
    t.flaky[i] = Arc::new(Flaky::new(
        Arc::clone(&t.shared),
        Arc::new(AtomicBool::new(false)),
    ));
    t.flaky[i].hold_wal_puts.send_replace(true);
    t.start_on(witness).await;
    let started = std::time::Instant::now();
    while t.flaky[i].held_wal_puts.load(Ordering::SeqCst) == 0 {
        assert!(started.elapsed() < HOME, "never started its uploads");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    t.kill(witness);
    t.cut_and_stop(&[witness]).await;
    let rec = record(&t.shared).await.unwrap();
    assert!(rec.carries(), "the tail stays: {rec:?}");
    t.start_anew(witness).await;
    home(&t).await;
    t.start_anew(other).await;
    let r = served(&t, other).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}

/// Given up by an operator while the nodes were stopped: nothing asks the store
/// for those writes, though it still has them.
#[tokio::test(flavor = "multi_thread")]
async fn writes_whose_loss_was_accepted_are_never_brought_back() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    t.cut_and_stop(&["a", witness, other]).await;
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        Arc::clone(&t.shared),
        String::new(),
    );
    let key = test_key(Family::Owners, "t/x");
    let loss =
        wasmkeep_cluster::takeover::accept_loss(&bucket, &key, |_| true, async |_, _| Ok(true))
            .await
            .unwrap();
    assert!(
        matches!(loss, wasmkeep_cluster::takeover::Loss::Accepted(_)),
        "{loss:?}"
    );
    let given_up = record(&t.shared).await.unwrap();
    t.start_anew(witness).await;
    t.start_anew(other).await;
    tokio::time::sleep(OWED * 8).await;
    assert_eq!(record(&t.shared).await.unwrap(), given_up);
    let page = metrics_page().await;
    assert_eq!((owed(&page, "home"), owed(&page, "failed")), (0, 0));
    assert!(value(&page, "wasmkeep_witness_bytes") > 0);
    let r = served(&t, other).await;
    assert_eq!(r.body.trim(), "1", "what the bucket had");
}

/// Many actors at once, some with names that a witness knows by a digest only:
/// all come home, a few at a time, and none stays in memory for it.
#[tokio::test(flavor = "multi_thread")]
async fn many_actors_come_home_a_few_at_a_time() {
    if !over_tls() {
        return;
    }
    let actors: usize =
        std::env::var("WASMKEEP_TEST_OWED_ACTORS").map_or(60, |n| n.parse().unwrap());
    INSTANCES.store(u32::try_from(actors * 5 / 4).unwrap(), Ordering::SeqCst);
    // Resident until their node stops, however many.
    let mut t = trio_adjusted(None, None, |config| {
        soon(config);
        config.mailbox.idle_timeout = Duration::from_secs(600);
    })
    .await;
    let path = |n: usize| {
        let name = if n.is_multiple_of(3) { "Cart" } else { "cart" };
        format!("/actor/t/{name}-{n}/durable")
    };
    let key = |n: usize| {
        let name = if n.is_multiple_of(3) {
            "%43art"
        } else {
            "cart"
        };
        test_key(Family::Owners, &format!("t/{name}-{n}"))
    };
    for n in 0..actors {
        let r = send_reachable(t.node("a").addr, "POST", &path(n), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    }
    for n in 0..actors {
        let started = std::time::Instant::now();
        loop {
            let rec = record_at(&t.shared, &key(n)).await.unwrap();
            if rec.witness().is_some() {
                break;
            }
            assert!(started.elapsed() < HOME, "{n} never named one: {rec:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    t.flaky[0].hold_wal_puts.send_replace(true);
    for n in 0..actors {
        let r = send(t.node("a").addr, "POST", &path(n), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);
    }
    t.cut_and_stop(&["a"]).await;
    let started = std::time::Instant::now();
    let mut owing: Vec<usize> = (0..actors).collect();
    while !owing.is_empty() {
        let mut left = Vec::new();
        for n in owing {
            let rec = record_at(&t.shared, &key(n)).await.unwrap();
            if rec.carries() || rec.holder.is_some() {
                left.push(n);
            }
        }
        owing = left;
        assert!(
            started.elapsed()
                < Duration::from_secs(60)
                    + Duration::from_millis(500) * u32::try_from(actors).unwrap(),
            "still owed: {owing:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("{actors} actors home in {:?}", started.elapsed());
    for n in 0..actors {
        let r = send_reachable(t.at("b").addr, "GET", &path(n), "").await;
        assert_eq!((r.status, r.body.trim()), (200, "2"), "{n}: {}", r.body);
    }
}

/// A witness asked to drain, whose directory goes next: a peer takes the actor
/// and asks the draining store for its writes.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_witness_has_a_peer_bring_its_writes_home() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    drain(&t.shared, witness).await;
    t.cut_and_stop(&["a"]).await;
    let started = std::time::Instant::now();
    while value(&metrics_page().await, "wasmkeep_witness_bytes") > 0 {
        assert!(started.elapsed() < HOME, "the writes stayed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.holder.as_ref().map(|(n, _)| n.as_str()), Some(other));
    t.cut_and_stop(&[witness]).await;
    let r = served(&t, other).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}

/// A new actor on a bucket that takes nothing: its record can name a witness,
/// but no write is acknowledged, nor sent to the witness, before the actor's
/// first snapshot is in the bucket. So the bucket never shows nothing of an actor
/// whose writes a witness holds, and a takeover always finds it.
#[tokio::test(flavor = "multi_thread")]
async fn no_write_is_on_a_witness_before_the_bucket_has_the_actor() {
    if !over_tls() {
        return;
    }
    let t = soon_trio().await;
    t.flaky[0].hold_snapshot_puts.store(true, Ordering::SeqCst);
    let addr = t.node("a").addr;
    let write = tokio::spawn(async move { send(addr, "POST", PATH, "").await });
    let started = std::time::Instant::now();
    while t.flaky[0].snapshot_puts_held.load(Ordering::SeqCst) == 0 {
        assert!(started.elapsed() < HOME, "no first snapshot");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Longer than a tenure takes to name its witness.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!write.is_finished(), "acknowledged before the snapshot");
    assert_eq!(value(&metrics_page().await, "wasmkeep_witness_bytes"), 0);
    let keys = bucket_keys(&t.shared).await;
    assert!(!keys.iter().any(|k| k.contains("/wal/")), "{keys:?}");
    t.flaky[0].hold_snapshot_puts.store(false, Ordering::SeqCst);
    let r = write.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// The round of the kill test in small: `a` has acknowledged writes on its
/// witness, its uploads hang, the witness dies, and `a` gives the actor up. How
/// many writes were acknowledged.
async fn given_up_by_a_its_witness_dead(t: &mut Trio, witness: &str) -> u32 {
    let acknowledged = 4;
    backlog_on_a(t, acknowledged).await;
    t.cut_and_stop(&[witness]).await;
    // Not acknowledged: its witness is silent, and the bucket.
    let r = send(t.at("a").addr, "POST", PATH, "").await;
    assert_ne!(r.status, 200, "{}", r.body);
    given_up_by_a(t, witness).await;
    acknowledged
}

/// `a`, whose uploads hang, gives the actor up, with `witness` as its tail.
async fn given_up_by_a(t: &Trio, witness: &str) {
    let started = std::time::Instant::now();
    loop {
        let rec = record(&t.shared).await.unwrap();
        if rec.holder.is_none() {
            let tail = rec.tail().map(|t| t.node.as_str().to_owned());
            assert_eq!(tail.as_deref(), Some(witness));
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "never given up"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn owner_tails(page: &str, outcome: &str) -> u64 {
    value(
        page,
        &format!("wasmkeep_owner_tails_total{{outcome=\"{outcome}\"}}"),
    )
}

/// The owner lives and its witness is dead: once the bucket answers again the
/// owner brings its acknowledged writes home itself, though nobody calls the
/// actor, and the actor is served while the witness is still dead. The write
/// that was answered with an error does not come back.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_that_lives_needs_no_witness_for_its_own_writes() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    let acknowledged = given_up_by_a_its_witness_dead(&mut t, witness).await;
    // A request to another node waits for the witness: it has nothing.
    let r = poll_get(t.at(other).addr, PATH).await;
    assert!(
        r.status == 503 || r.node.as_deref() == Some("a"),
        "{} {}",
        r.status,
        r.body
    );
    t.flaky[0].hold_wal_puts.send_replace(false);
    home(&t).await;
    let r = served(&t, other).await;
    assert_eq!(r.body.trim(), acknowledged.to_string());
    let page = metrics_page().await;
    assert_eq!(owner_tails(&page, "kept"), 1, "{page}");
    assert!(value(&page, "wasmkeep_witness_tails_total{outcome=\"kept\"}") >= 1);
    nothing_kept().await;
}

/// What this process kept goes once no record asks for it: at the next look.
async fn nothing_kept() {
    let started = std::time::Instant::now();
    while value(&metrics_page().await, "wasmkeep_owner_tails_bytes") > 0 {
        assert!(started.elapsed() < OWED * 10, "still kept");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The uploads fall behind, so a write that the witness holds waits for the bucket
/// all the same. Every write before it lands, then the bucket hangs and the witness
/// dies: what is left when the owner gives the actor up is that one, answered with
/// an error. The nodes, the witness and the third one.
async fn one_refused_write_left_on_the_witness(
    adjust: fn(&mut ActorConfig),
) -> (Trio, &'static str, &'static str) {
    // A write waits once uploads are 1 s behind (2 s on a node): two such waits must
    // end before the upload under way is sent again, after 6 s.
    const BACKLOG: Duration = Duration::from_secs(1);
    let mut t = trio_adjusted(None, None, adjust).await;
    let (witness, other) = owned_by_a(&t).await;
    // One more upload is answered, once it is let go; the next ones never are.
    t.flaky[0].strand_wal_after.store(1, Ordering::SeqCst);
    t.flaky[0].strand_wal_puts.store(1_000, Ordering::SeqCst);
    backlog_on_a(&t, 2).await;
    // Longer than writes may run ahead of the bucket; so again for the next one, or
    // it is acknowledged once the one before it lands.
    let behind = BACKLOG + Duration::from_millis(100);
    tokio::time::sleep(behind).await;
    let addr = t.at("a").addr;
    let late = tokio::spawn(async move { send(addr, "POST", PATH, "").await });
    let started = std::time::Instant::now();
    while value(
        &metrics_page().await,
        "wasmkeep_witness_backlog_waits_total",
    ) == 0
    {
        assert!(started.elapsed() < HOME, "it never waited for the bucket");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(behind).await;
    t.flaky[0].hold_wal_puts.send_replace(false);
    t.cut_and_stop(&[witness]).await;
    given_up_by_a(&t, witness).await;
    let r = late.await.unwrap();
    assert_ne!(r.status, 200, "{}", r.body);
    // Every acknowledged write had landed: a copy of one would hide the fault.
    let page = metrics_page().await;
    assert_eq!(value(&page, "wasmkeep_owner_tails_bytes"), 0, "{page}");
    assert_eq!(owner_tails(&page, "kept"), 1, "{page}");
    t.flaky[0].strand_wal_puts.store(0, Ordering::SeqCst);
    (t, witness, other)
}

/// Writes wait for the bucket once it is a second behind.
fn behind_after_a_second(config: &mut ActorConfig) {
    config.cluster.as_mut().unwrap().witness_patience = wasmkeep_cluster::witness::Patience {
        backlog: Duration::from_secs(1),
        ..Default::default()
    };
}

/// The witness has nothing that anybody was promised, so the actor does not wait
/// for it. (The kill test of 0.32.0, `hung`, one actor of its round 0.)
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_with_nothing_owed_needs_no_witness_either() {
    if !over_tls() {
        return;
    }
    let (t, _, other) = one_refused_write_left_on_the_witness(|config| {
        soon(config);
        behind_after_a_second(config);
    })
    .await;
    home(&t).await;
    let r = served(&t, other).await;
    assert_eq!(r.body.trim(), "2", "what was acknowledged, and no more");
}

/// The same, and the owner is called at once: it takes its actor again without the
/// witness and answers a read, which does not have the write that was answered with
/// an error. Then the owner dies before a write of its own is in the bucket, and the
/// witness comes back with that write. It stays out: the owner's record let go of
/// the witness before its actor ran, so the next node does not ask for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_write_on_the_witness_stays_out_once_the_owner_ran_without_it() {
    if !over_tls() {
        return;
    }
    // Nobody takes the actor unasked in the time of this test.
    let (mut t, witness, other) =
        one_refused_write_left_on_the_witness(behind_after_a_second).await;
    let given_up = record(&t.shared).await.unwrap();
    assert!(
        given_up.holder.is_none() && given_up.carries(),
        "{given_up:?}"
    );
    let r = served_by(&t, "a", HOME).await;
    assert_eq!(r.body.trim(), "2", "what was acknowledged, and no more");
    // The hold that answered is the one that took the owner's copy for the witness.
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.holder.as_ref().map(|(n, _)| n.as_str()), Some("a"));
    assert_eq!(rec.generation, given_up.generation + 1, "{rec:?}");
    let page = metrics_page().await;
    assert_eq!(
        value(&page, "wasmkeep_witness_tails_total{outcome=\"kept\"}"),
        1
    );
    let pointed = rec.carries();
    // Within the ten seconds after which a tenure used to write its record anew.
    t.kill("a");
    t.start_anew(witness).await;
    // Whoever has the actor next, the third node or the witness: not the owner,
    // which still answers for as long as its lease lasts.
    let started = std::time::Instant::now();
    let r = loop {
        let r = poll_get(t.at(other).addr, PATH).await;
        if r.status == 200 && r.node.as_deref() != Some("a") {
            break r;
        }
        assert!(started.elapsed() < HOME, "never served: {}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        r.body.trim(),
        "2",
        "a read said 2, and the write that was answered with an error came back later"
    );
    assert!(
        !pointed,
        "the actor ran while its record pointed at the witness: {rec:?}"
    );
}

/// The same, and the bucket refuses the write of the record that comes before the
/// actor runs, and the one that gives the actor up again. So the record still points at
/// the dead witness. What the owner kept stands in for that witness at the next try too.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_whose_record_was_refused_still_needs_no_witness() {
    if !over_tls() {
        return;
    }
    let (t, _, _) = one_refused_write_left_on_the_witness(behind_after_a_second).await;
    *t.flaky[0].anchors.lock().unwrap() = Some(Anchors::Refused);
    t.flaky[0].fail_owner_releases.store(true, Ordering::SeqCst);
    let addr = t.at("a").addr;
    let tails = "wasmkeep_witness_tails_total{outcome=\"kept\"}";
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(addr, PATH).await;
        assert_ne!(r.status, 200, "it ran before its record was written");
        if value(&metrics_page().await, tails) > 0 {
            break;
        }
        assert!(started.elapsed() < HOME, "never taken again: {}", r.body);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rec = record(&t.shared).await.unwrap();
    assert!(rec.carries(), "{rec:?}");
    *t.flaky[0].anchors.lock().unwrap() = None;
    t.flaky[0]
        .fail_owner_releases
        .store(false, Ordering::SeqCst);
    let r = served_by(&t, "a", HOME).await;
    assert_eq!(r.body.trim(), "2", "what was acknowledged, and no more");
    assert!(!record(&t.shared).await.unwrap().carries());
}

/// The operator accepts the loss while the owner still has the writes: they are
/// given up, and it does not bring them back.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_brings_nothing_back_whose_loss_was_accepted() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    given_up_by_a_its_witness_dead(&mut t, witness).await;
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&t.shared), "");
    let key = test_key(Family::Owners, "t/x");
    // A taker, or the owner itself, may hold it for a moment while it tries.
    let started = std::time::Instant::now();
    loop {
        let loss = wasmkeep_cluster::takeover::accept_loss(
            &bucket,
            &key,
            |_| true,
            async |_, _| Ok(false),
        )
        .await
        .unwrap();
        if matches!(loss, wasmkeep_cluster::takeover::Loss::Accepted(_)) {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(60), "{loss:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    t.flaky[0].hold_wal_puts.send_replace(false);
    // The upload under way when the actor was given up may land after all.
    let r = served(&t, other).await;
    assert!(["1", "2"].contains(&r.body.trim()), "{}", r.body);
    tokio::time::sleep(OWED * 4).await;
    let again = served(&t, other).await;
    assert_eq!(again.body, r.body);
    let page = metrics_page().await;
    assert_eq!(value(&page, "wasmkeep_owner_tails_bytes"), 0, "still kept");
}

async fn undrain(store: &Arc<dyn ObjectStore>, id: &str) {
    use object_store::ObjectStoreExt as _;
    store
        .delete(&object_store::path::Path::from(format!(
            "control/drain/{id}"
        )))
        .await
        .unwrap();
    announce_intent(store).await;
}

/// The owner drains while its witness is dead: it asks no peer, which has no
/// copy, says that copies are left once it is drained, and brings the writes home
/// when it serves again.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_keeps_its_copies_and_says_so() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, _) = owned_by_a(&t).await;
    let acknowledged = given_up_by_a_its_witness_dead(&mut t, witness).await;
    // Before the bucket answers, so that the owner cannot be quicker.
    drain(&t.shared, "a").await;
    let started = std::time::Instant::now();
    while logged(&["this node is drained", "actors=1", "first=t/x"]).is_empty() {
        assert!(started.elapsed() < HOME * 2, "drained without a word");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    t.flaky[0].hold_wal_puts.send_replace(false);
    tokio::time::sleep(OWED * 4).await;
    assert!(record(&t.shared).await.unwrap().carries());
    assert!(value(&metrics_page().await, "wasmkeep_owner_tails_bytes") > 0);
    undrain(&t.shared, "a").await;
    home(&t).await;
    let r = served(&t, "a").await;
    assert_eq!(r.body.trim(), acknowledged.to_string());
}

/// After an outage a node may have given up hundreds of actors, their witness
/// dead, and other nodes have most of them by now. The few that it can bring home
/// are not held up by those: what a try waits before the next, it waits for all of
/// them at once.
#[tokio::test(flavor = "multi_thread")]
async fn actors_that_others_have_hold_up_none_that_can_come_home() {
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    const ELSEWHERE: usize = 400;
    const FREE: usize = 8;
    if !over_tls() {
        return;
    }
    let t = soon_trio().await;
    // One write of a real actor: the history of all of them.
    let r = send_reachable(t.at("a").addr, "POST", PATH, "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let of = |name: &str| test_key(Family::History, &format!("t/{name}"));
    let mut history = Vec::new();
    {
        use futures_util::TryStreamExt as _;
        let listed: Vec<_> = t
            .shared
            .list(Some(&StorePath::from(of("x"))))
            .try_collect()
            .await
            .unwrap();
        for meta in listed {
            let key = meta.location.as_ref().strip_prefix(&of("x")).unwrap();
            let body = t.shared.get(&meta.location).await.unwrap();
            history.push((key.to_owned(), body.bytes().await.unwrap()));
        }
    }
    assert!(!history.is_empty());
    // As node b has them now.
    let lease = t.shared.get(&StorePath::from("nodes/b")).await.unwrap();
    let lease =
        wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&lease.bytes().await.unwrap());
    let b = ("b".to_owned(), lease.unwrap().instance.unwrap());
    let store = [9; 16];
    let tail = Tail {
        node: NodeName::new("gone").unwrap(),
        store: StoreId(store),
        generation: 1,
    };
    let recorded = RecordedHead {
        tail: Some(tail),
        ..RecordedHead::UNKNOWN
    };
    let free = |n: usize| format!("free-{n}");
    let names = (0..FREE).map(|n| (free(n), None));
    let names = names.chain((0..ELSEWHERE).map(|n| (format!("had-{n}"), Some(b.clone()))));
    for (name, holder) in names {
        if holder.is_none() {
            for (key, body) in &history {
                let key = StorePath::from(format!("{}{key}", of(&name)));
                t.shared.put(&key, body.clone().into()).await.unwrap();
            }
        }
        let record = OwnerRecord {
            generation: 1 + u64::from(holder.is_some()),
            holder,
            recorded: Some(recorded),
        };
        let key = StorePath::from(test_key(Family::Owners, &format!("t/{name}")));
        t.shared.put(&key, record.encode().into()).await.unwrap();
        let service = &t.at("a").service;
        service.give_up_for_tests("t", &name, "gone", store, 1);
    }

    let started = std::time::Instant::now();
    for n in 0..FREE {
        let key = test_key(Family::Owners, &format!("t/{}", free(n)));
        while record_at(&t.shared, &key).await.unwrap().carries() {
            // One after the other, each pause its own: over 100 s.
            assert!(started.elapsed() < HOME, "{} waits still", free(n));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    println!("the last of {FREE} came home after {:?}", started.elapsed());
}
