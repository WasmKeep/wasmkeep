//! ADR 0046, the holder's second write, on three real nodes: a tenure
//! gets the level back without being released. A child of the takeover
//! tests, whose rig it uses; like them it runs in the copy of the suite
//! over TLS only (the witness answers on the cluster port).
//!
//! A hold tends its tenure only once the app's upgrade floor is at the
//! release that adds it, which a node of an earlier release cannot read:
//! these return at once in a build below it.
//!
//! - The witness restarted under writes: the level ends, the writes go on
//!   at the bucket, and once the witness answers again under the same
//!   store id the tenure is back at the level, its record untouched.
//! - The witness's data directory replaced: its node comes back as
//!   another store, the holder writes its record again naming a store
//!   that is there, and once that is counted the owner is killed with
//!   writes on the new witness only: the takeover serves every one, with
//!   no `accept-loss`.
//! - A tenure lost before its restore finished, the stores it could have
//!   named replaced since (#579): its record names no witness until the
//!   restore is verified, so the takeover serves, with no `accept-loss`.
//! - The only peer drained (#681): the record a tenure acquired with does
//!   not count as its "no witness", so it drops the draining witness.

use super::*;

/// Whether this build tends its tenures once its floor is its own
/// version.
fn tends() -> bool {
    wasmkeep_cluster::upgrade::this_minor()
        .is_ok_and(|this| this >= wasmkeep_cluster::takeover::REWRITE_SINCE)
}

impl Trio {
    /// Stops node `id`: its listeners closed.
    async fn stop(&mut self, id: &str) {
        let i = self.index(id);
        stop_listening(self.nodes.remove(i)).await;
    }

    /// Starts node `id` again over `data` (its own directory: the same
    /// witness store; another: an empty one), where [`Self::stop`] took it
    /// from.
    async fn start(&mut self, id: &str, data: &std::path::Path) {
        let i = self.index(id);
        let store: Arc<dyn ObjectStore> = Arc::clone(&self.flaky[i]) as Arc<dyn ObjectStore>;
        let node = node_configured(
            id,
            data,
            &store,
            Duration::from_secs(30),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                no_placement(config);
                config.peer_held.insert("t".into());
            },
        )
        .await;
        self.nodes.insert(i, node);
    }
}

/// The rewrites that named a witness and are known to have landed, on
/// `page`.
fn rewrites_written(page: &str) -> u64 {
    ["tail", "unnamed", "gone", "leaving", "silent"]
        .iter()
        .map(|why| {
            value(
                page,
                &format!(
                    "wasmkeep_witness_rewrites_total{{why=\"{why}\",to=\"witness\",outcome=\"written\"}}"
                ),
            )
        })
        .sum()
}

/// One more write on `a`, which must answer `expected`.
async fn write_on_a(t: &Trio, expected: u32) {
    let r = send(t.node("a").addr, "POST", PATH, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, expected.to_string().as_str(), Some("a")),
        "{}",
        r.body
    );
}

/// Writes on `a` until `done` says so of the metrics page, at most
/// `within`: the count of the last write.
async fn writes_until(
    t: &Trio,
    mut next: u32,
    within: Duration,
    what: &str,
    done: impl Fn(&str) -> bool,
) -> u32 {
    let started = std::time::Instant::now();
    loop {
        write_on_a(t, next).await;
        let page = metrics_page().await;
        if done(&page) {
            return next;
        }
        next += 1;
        assert!(started.elapsed() < within, "{what}:\n{page}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_witness_is_resumed_without_a_release() {
    if !over_tls() || !tends() {
        return;
    }
    let mut t = trio().await;
    let (witness, _other) = owned_by_a(&t).await;
    let before = record(&t.shared).await.unwrap();
    assert_eq!(tenures(&metrics_page().await), (1, 0));
    let page = metrics_page().await;
    let resumes = value(&page, "wasmkeep_witness_resumes_total");
    let rewrites = rewrites_written(&page);
    // A tenure older than the wait before a first rewrite: a restart must
    // not be taken for a witness that left.
    tokio::time::sleep(Duration::from_secs(12)).await;
    write_on_a(&t, 2).await;
    // The witness's process stops: writes go on, at the bucket.
    t.stop(witness).await;
    let n = writes_until(
        &t,
        3,
        Duration::from_secs(30),
        "the tenure never turned strict",
        |page| tenures(page) == (0, 1),
    )
    .await;
    // It starts again over its own data directory: the same store.
    let data = t._dirs[t.index(witness)].path().to_owned();
    t.start(witness, &data).await;
    let n = writes_until(
        &t,
        n + 1,
        Duration::from_secs(60),
        "the level never came back",
        |page| tenures(page) == (1, 0),
    )
    .await;
    // Back at the level with no release and no record write: the record
    // is the one the tenure acquired with.
    assert_eq!(record(&t.shared).await.unwrap(), before);
    let page = metrics_page().await;
    assert!(
        value(&page, "wasmkeep_witness_resumes_total") > resumes,
        "{page}"
    );
    assert_eq!(rewrites_written(&page), rewrites, "resumed, not rewritten");
    // And it is the level: with the owner's uploads held, a write is
    // acknowledged on the witness.
    t.flaky[0].hold_wal_puts.send_replace(true);
    let asked = std::time::Instant::now();
    write_on_a(&t, n + 1).await;
    assert!(
        asked.elapsed() < Duration::from_secs(2),
        "acknowledged on the witness, not the held bucket ({:?})",
        asked.elapsed()
    );
    t.flaky[0].hold_wal_puts.send_replace(false);
}

/// A witness whose process stops says `draining` in its heartbeats
/// through the stop's grace, its listener still up: a restart under way,
/// not a node asked to drain. The tenure's look at its standing while the
/// level is on (every 30 s) finds it away, not leaving: the level is not
/// ended for it, and the record is not written again.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_witness_is_not_taken_for_one_that_left() {
    if !over_tls() || !tends() {
        return;
    }
    let t = trio().await;
    let (witness, _other) = owned_by_a(&t).await;
    let before = record(&t.shared).await.unwrap();
    let rewrites = rewrites_written(&metrics_page().await);
    // Past the wait before a first rewrite.
    tokio::time::sleep(Duration::from_secs(12)).await;
    write_on_a(&t, 2).await;
    // Its stop signal: its listener stays up, as during the grace.
    t.node(witness).service.begin_shutdown();
    wait_drain_line(&t.shared, witness, "draining").await;
    // Writes past the tenure's next look at its witness's standing.
    let started = std::time::Instant::now();
    let mut n = 2;
    while started.elapsed() < Duration::from_secs(35) {
        n += 1;
        write_on_a(&t, n).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let page = metrics_page().await;
    assert_eq!(
        rewrites_written(&page),
        rewrites,
        "a stopping witness is waited for, not left:\n{page}"
    );
    assert_eq!(record(&t.shared).await.unwrap(), before);
}

/// Three nodes, `x` on `a`, whose tenure has written its record again: the head
/// it recorded is in the tenure's own generation, and its later snapshots let
/// its collections delete the object there. With the witness, the other node, and
/// how many writes `a` acknowledged.
async fn owned_by_a_past_its_recorded_head() -> (Trio, &'static str, &'static str, u32) {
    use wasmkeep_cluster::recorded_head::Position;
    // What a snapshot replaces goes at once, not an hour later.
    let t = trio_adjusted(None, None, |config| {
        config.cluster.as_mut().unwrap().history_retention = Duration::ZERO;
    })
    .await;
    let (witness, other) = owned_by_a(&t).await;
    // Written again to name its witness, a moment after it began.
    let rec = record(&t.shared).await.unwrap();
    let recorded = rec.recorded.as_ref().map(|r| (r.head, r.set_at));
    let Some((Position::Known { txid, .. }, set_at)) = recorded else {
        panic!("no recorded head: {rec:?}");
    };
    assert_eq!(set_at, rec.generation, "set in the tenure that goes on");
    let mut n = 1;
    let started = std::time::Instant::now();
    while history_of(&t.shared, "x").await.1.contains(&txid) {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the recorded head {txid} was never collected"
        );
        for _ in 0..16 {
            n += 1;
            write_on_a(&t, n).await;
        }
    }
    (t, witness, other, n)
}

/// Three nodes in the middle of an upgrade, `x` on `a`, `c` of `version`; what a
/// snapshot replaces goes at once.
async fn mixed(version: &'static str) -> Trio {
    mixed_with(version, |cluster| {
        cluster.history_retention = Duration::ZERO;
    })
    .await
}

/// [`mixed`], `adjust` applied to each node's cluster settings.
async fn mixed_with(
    version: &'static str,
    adjust: fn(&mut wasmkeep_server::ClusterConfig),
) -> Trio {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::app_format::floor;
    // As in the middle of an upgrade: finalized at 0.18, so that `c` may serve.
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let minor = floor::Minor {
        major: 0,
        minor: 18,
    };
    let key = StorePath::from(floor::key("", "default", "default"));
    shared.put(&key, floor::encode(minor).into()).await.unwrap();
    let t = trio_on(shared, None, None, &|config| {
        let cluster = config.cluster.as_mut().unwrap();
        adjust(cluster);
        let of = if cluster.node_id == "c" {
            version
        } else {
            "0.19.0"
        };
        cluster.version = Some(of.into());
    })
    .await;
    let (_witness, _other) = owned_by_a(&t).await;
    t
}

/// Writes one after the other, the bucket slower than the witness: at the end of
/// each event its own segment is still on its way. The history is snapshotted and
/// collected all the same, and a takeover replays its end only.
#[tokio::test(flavor = "multi_thread")]
async fn steady_writes_are_snapshotted_and_a_takeover_replays_little() {
    if !over_tls() || !tends() {
        return;
    }
    let t = mixed("0.18.5").await;
    t.flaky[0].delay_wal_ms.store(8, Ordering::SeqCst);
    let mut last = 1;
    for _ in 0..400 {
        last += 1;
        write_on_a(&t, last).await;
        // About as fast as the bucket takes them.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (snapshots, segments) = history_of(&t.shared, "x").await;
    assert!(
        snapshots.iter().any(|at| *at > 200),
        "snapshots at {snapshots:?} of {last} writes"
    );
    assert!(segments.len() < 200, "{} segments kept", segments.len());
    t.kill("a");
    let started = std::time::Instant::now();
    let served = loop {
        let mut served = None;
        for node in ["b", "c"] {
            let r = poll_get(t.node(node).addr, PATH).await;
            if r.status == 200 && r.node.as_deref() == Some(node) {
                served = Some(r);
            }
        }
        if let Some(r) = served {
            break r;
        }
        assert!(started.elapsed() < Duration::from_secs(40), "not served");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(served.body.trim(), last.to_string());
    let lines = logged(&["restored from the bucket", "actors/t/x"]);
    let replayed: Vec<u64> = lines
        .iter()
        .filter_map(|l| {
            let count = l.split_once("segments=")?.1.split_whitespace().next()?;
            count.parse().ok()
        })
        .collect();
    assert!(
        replayed.last().is_some_and(|n| *n <= 2 * 64 + 16),
        "segments replayed: {replayed:?} in {lines:?}"
    );
}

/// The 64th segment since the last snapshot, and a few after it, are acknowledged
/// with the bucket's answers held back. Then they land, and no event follows.
/// Whether a snapshot does.
async fn snapshotted_once_its_segment_landed(version: &'static str) -> bool {
    let t = mixed(version).await;
    for n in 2..=60 {
        write_on_a(&t, n).await;
    }
    t.flaky[0].hold_wal_puts.send_replace(true);
    for n in 61..=70 {
        write_on_a(&t, n).await;
    }
    assert_eq!(history_of(&t.shared, "x").await.0, [1], "not before");
    // The last event ends after its answer: with the backlog gone by then, it would
    // take the snapshot itself.
    tokio::time::sleep(Duration::from_millis(500)).await;
    t.flaky[0].hold_wal_puts.send_replace(false);
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        let (snapshots, segments) = history_of(&t.shared, "x").await;
        if let Some(at) = snapshots.iter().find(|at| **at > 1) {
            assert!(segments.contains(at), "{at} without its segment");
            // And what it replaces goes.
            let gone = async || !history_of(&t.shared, "x").await.1.contains(&2);
            eventually("collected", gone).await;
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_due_behind_a_backlog_is_sent_once_its_segment_landed() {
    if over_tls() && tends() {
        assert!(snapshotted_once_its_segment_landed("0.18.5").await);
    }
}

/// Beside a node that refuses for good an actor whose recorded head was collected
/// (0.18.4 and before), as that release does: at an event that finds the backlog
/// empty only.
#[tokio::test(flavor = "multi_thread")]
async fn beside_an_older_node_a_snapshot_waits_for_an_empty_backlog() {
    if over_tls() && tends() {
        assert!(!snapshotted_once_its_segment_landed("0.18.4").await);
    }
}

/// An older node joins while the snapshot waits for its segment: it is sent, and
/// nothing below it is collected, for that node would refuse the actor then.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_node_that_joins_during_the_wait_stops_the_collection() {
    if !over_tls() || !tends() {
        return;
    }
    let t = mixed("0.18.5").await;
    for n in 2..=60 {
        write_on_a(&t, n).await;
    }
    t.flaky[0].hold_wal_puts.send_replace(true);
    for n in 61..=70 {
        write_on_a(&t, n).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let _older = node_configured(
        "d",
        dir.path(),
        &t.shared,
        Duration::from_secs(30),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| {
            no_placement(config);
            config.peer_held.insert("t".into());
            config.cluster.as_mut().unwrap().version = Some("0.18.4".into());
        },
    )
    .await;
    settle().await;
    assert_eq!(history_of(&t.shared, "x").await.0, [1], "not before");
    t.flaky[0].hold_wal_puts.send_replace(false);
    let taken = async || history_of(&t.shared, "x").await.0.iter().any(|at| *at > 1);
    eventually("snapshotted", taken).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (snapshots, segments) = history_of(&t.shared, "x").await;
    assert!(segments.contains(&2), "{snapshots:?} {segments:?}");
}

/// No room for a copy that would wait, or never enough for this database: an
/// event that finds the backlog empty takes the snapshot itself.
#[tokio::test(flavor = "multi_thread")]
async fn without_room_for_a_copy_an_empty_backlog_is_enough() {
    if !over_tls() || !tends() {
        return;
    }
    let t = mixed("0.18.5").await;
    let _none_free = wasmkeep_server::hold_node_snapshot_copies();
    for n in 2..=70 {
        write_on_a(&t, n).await;
    }
    settle().await;
    // Writes nothing, with everything in the bucket.
    assert_eq!(poll_get(t.node("a").addr, PATH).await.body.trim(), "70");
    let taken = async || history_of(&t.shared, "x").await.0.iter().any(|at| *at > 1);
    eventually("snapshotted", taken).await;
}

/// A snapshot's request is on its way when the actor is deleted, and lands once
/// the delete has erased the history: the second erase takes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_that_lands_after_a_delete_is_erased_again() {
    if !over_tls() || !tends() {
        return;
    }
    let t = mixed_with("0.18.5", |cluster| {
        cluster.late_landing = Duration::from_secs(3);
    })
    .await;
    t.flaky[0].strand_snapshot_puts.store(1, Ordering::SeqCst);
    for n in 2..=70 {
        write_on_a(&t, n).await;
    }
    eventually("a snapshot on its way", async || {
        t.flaky[0].strand_snapshot_puts.load(Ordering::SeqCst) == 0
    })
    .await;
    let r = send(t.node("a").addr, "POST", "/actor/t/x/delete-durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "deleted"));
    let erased = async || actor_keys(&t.shared, "x").await.len() == 2;
    eventually("erased", erased).await;
    t.flaky[0].land_stranded.send_replace(true);
    let landed = async || actor_keys(&t.shared, "x").await.len() == 3;
    eventually("the snapshot landed, with the deleted data", landed).await;
    eventually("erased again", erased).await;
}

/// The owner of such an actor is killed: the history names neither the recorded
/// head nor a later generation, and starts from the snapshot that the owner left
/// past it. Another node serves the actor.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_whose_recorded_head_was_collected_is_taken_over() {
    if !over_tls() || !tends() {
        return;
    }
    let (t, _witness, _other, n) = owned_by_a_past_its_recorded_head().await;
    t.kill("a");
    let started = std::time::Instant::now();
    let served = loop {
        let mut served = None;
        for node in ["b", "c"] {
            let r = poll_get(t.node(node).addr, PATH).await;
            if r.status == 200 && r.node.as_deref() == Some(node) {
                served = Some(r);
            }
        }
        if let Some(r) = served {
            break r;
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "nobody serves x: {:?}",
            logged(&["the recorded head is not visible"])
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        served.body.trim(),
        n.to_string(),
        "every acknowledged write"
    );
}

/// The same actor, and its last writes acknowledged on the witness only: that
/// snapshot proves the recorded head, and nothing of what the witness holds. With
/// both lost, nobody serves the actor.
#[tokio::test(flavor = "multi_thread")]
async fn a_collected_head_does_not_stand_for_the_witnesss_tail() {
    if !over_tls() || !tends() {
        return;
    }
    let (t, witness, other, n) = owned_by_a_past_its_recorded_head().await;
    t.flaky[0].hold_wal_puts.send_replace(true);
    for more in 1..=3 {
        write_on_a(&t, n + more).await;
    }
    t.kill("a");
    t.kill(witness);
    // It is acquired, and waits for the store that its record names.
    let started = std::time::Instant::now();
    let mut waited = 0;
    while waited < 3 {
        let r = poll_get(t.node(other).addr, PATH).await;
        // `a` may still serve until its lease runs out; never the taker.
        assert!(
            !(r.status == 200 && r.node.as_deref() == Some(other)),
            "served without its witness: {}",
            r.body
        );
        let rec = record(&t.shared).await.unwrap();
        if r.status == 503 && rec.holder.is_none() && rec.generation >= 2 + waited {
            let tail = rec.tail().map(|t| t.node.as_str().to_owned());
            assert_eq!(tail.as_deref(), Some(witness), "{rec:?}");
            waited += 1;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "never waited for the witness: {} {} {rec:?}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_witness_store_is_renamed_and_the_owner_killed() {
    if !over_tls() || !tends() {
        return;
    }
    let mut t = trio().await;
    let (witness, _other) = owned_by_a(&t).await;
    let before = record(&t.shared).await.unwrap();
    let old = *before.witness().unwrap();
    let written = rewrites_written;
    let rewrites = written(&metrics_page().await);
    // The witness's node comes back over an empty data directory: another
    // store under the same node id.
    t.stop(witness).await;
    let fresh = tempfile::tempdir().unwrap();
    t.start(witness, fresh.path()).await;
    // Writes go on at the bucket until the holder has written its record
    // again, and the level started on the store it names now.
    let n = writes_until(
        &t,
        2,
        Duration::from_secs(90),
        "the record was never written again",
        |page| written(page) > rewrites && tenures(page) == (1, 0),
    )
    .await;
    let after = record(&t.shared).await.unwrap();
    assert_eq!(
        (after.holder.clone(), after.generation),
        (before.holder.clone(), before.generation),
        "the same tenure, not released"
    );
    let named = *after
        .witness()
        .unwrap_or_else(|| panic!("the record names no witness: {after:?}"));
    assert_ne!(
        named.store, old.store,
        "the store that is gone is not named"
    );
    assert_eq!(after.tail(), None);
    // The record says how far the tenure got when it was written again.
    assert!(
        matches!(
            after.recorded.as_ref().map(|r| (r.head, r.set_at)),
            Some((wasmkeep_cluster::recorded_head::Position::Known { generation, .. }, set_at))
                if generation == before.generation && set_at == before.generation
        ),
        "{after:?}"
    );
    // Writes held by the new witness only, then the owner is lost.
    t.flaky[0].hold_wal_puts.send_replace(true);
    let mut last = n;
    for _ in 0..3 {
        last += 1;
        let asked = std::time::Instant::now();
        write_on_a(&t, last).await;
        assert!(
            asked.elapsed() < Duration::from_secs(2),
            "acknowledged on the new witness, not the held bucket ({:?})",
            asked.elapsed()
        );
    }
    assert!(t.flaky[0].held_wal_puts.load(Ordering::SeqCst) > 0);
    t.kill("a");
    // A takeover seals the store the record names, uploads what it held
    // and serves every acknowledged write: nobody accepted a loss.
    let started = std::time::Instant::now();
    let served = loop {
        let mut served = None;
        for node in ["b", "c"] {
            let r = poll_get(t.node(node).addr, PATH).await;
            if r.status == 200 && r.node.as_deref() == Some(node) {
                served = Some(r);
            }
        }
        if let Some(r) = served {
            break r;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "nobody served x after its owner was lost"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        served.body.trim(),
        last.to_string(),
        "every acknowledged write survived"
    );
    assert!(logged(&["accept-loss", "gave up"]).is_empty());
    drop(fresh);
}

/// #579: a tenure lost before its restore finished, the stores it could
/// have named replaced since. `a` acquires `x` while every peer's store is
/// the one it had; its restore never gets the history, and `a` is lost
/// then. Both other nodes come back over empty data directories. Named at
/// acquisition, the record would leave the takeover a tail on a store
/// that no longer exists and that never held anything of the tenure: it
/// would wait for `accept-loss`, with nothing acknowledged at stake. The
/// record names no witness until the restore is verified, so the takeover
/// serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenure_lost_before_its_restore_leaves_no_tail() {
    if !over_tls() || !tends() {
        return;
    }
    let mut t = trio().await;
    // `x` has a history: one write on `b`, which then restarts (a clean
    // stop releases it) over its own directory.
    let r = send_reachable(t.node("b").addr, "POST", PATH, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("b")),
        "{}",
        r.body
    );
    let dir_b = t._dirs[t.index("b")].path().to_owned();
    t.stop("b").await;
    t.start("b", &dir_b).await;
    let released = std::time::Instant::now();
    while record(&t.shared).await.unwrap().holder.is_some() {
        assert!(released.elapsed() < Duration::from_secs(15), "not released");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // `a` acquires; its restore never gets the history.
    t.flaky[0].hang_history_gets.store(true, Ordering::SeqCst);
    let a = t.node("a").addr;
    let call = tokio::spawn(async move { send(a, "POST", PATH, "").await });
    let started = std::time::Instant::now();
    let acquired = loop {
        let rec = record(&t.shared).await.unwrap();
        if rec.holder.as_ref().is_some_and(|(n, _)| n == "a") {
            break rec;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "a never acquired x: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    // Lost before its restore finished.
    t.kill("a");
    // Both stores it could have named are replaced.
    let fresh_b = tempfile::tempdir().unwrap();
    let fresh_c = tempfile::tempdir().unwrap();
    t.stop("b").await;
    t.start("b", fresh_b.path()).await;
    t.stop("c").await;
    t.start("c", fresh_c.path()).await;
    // A takeover serves what the bucket holds: nobody accepted a loss.
    let started = std::time::Instant::now();
    let served = loop {
        let mut served = None;
        for node in ["b", "c"] {
            let r = poll_get(t.node(node).addr, PATH).await;
            if r.status == 200 && r.node.as_deref() == Some(node) {
                served = Some(r);
            }
        }
        if let Some(r) = served {
            break r;
        }
        assert!(
            started.elapsed() < Duration::from_secs(45),
            "nobody served x after a tenure lost before its restore \
             (its record as acquired: {acquired:?}; now: {:?})",
            record(&t.shared).await
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(served.body.trim(), "1", "the write in the bucket");
    assert!(logged(&["accept-loss", "gave up"]).is_empty());
    assert_eq!(
        (acquired.witness(), acquired.carries()),
        (None, false),
        "the acquisition named no store: {acquired:?}"
    );
    call.abort();
    drop((fresh_b, fresh_c));
}

/// #681: with one eligible peer, a tenure whose record was named after its
/// restore drops that witness for "no witness" when it drains. `c` is
/// stopped, so `a`'s only peer is `b`; `b` is asked to drain, and the
/// holder writes its record again naming no witness, in the same tenure.
/// (Before, the acquired record counted as the tenure's "no witness" and
/// it stayed naming `b`, which `cluster forget` then refused to forget.)
#[tokio::test(flavor = "multi_thread")]
async fn the_only_peer_draining_leaves_a_record_with_no_witness() {
    if !over_tls() || !tends() {
        return;
    }
    let mut t = trio().await;
    t.stop("c").await;
    // `a`'s view drops `c` within a heartbeat horizon.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (witness, _) = owned_by_a(&t).await;
    assert_eq!(witness, "b", "c is stopped");
    let before = record(&t.shared).await.unwrap();
    drain(&t.shared, "b").await;
    let started = std::time::Instant::now();
    let after = loop {
        let rec = record(&t.shared).await.unwrap();
        if rec.witness().is_none() {
            break rec;
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "the record still names the draining node: {rec:?}"
        );
        // Writes go on, at the bucket once the level ended: the actor
        // stays resident, its tenure the same.
        let r = send(t.node("a").addr, "POST", PATH, "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some("a")),
            "{}",
            r.body
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        (after.holder.clone(), after.generation, after.tail()),
        (before.holder.clone(), before.generation, None),
        "the same tenure, its record naming nobody"
    );
    let page = metrics_page().await;
    assert!(
        value(
            &page,
            "wasmkeep_witness_rewrites_total{why=\"leaving\",to=\"none\",outcome=\"written\"}"
        ) >= 1,
        "{page}"
    );
}
