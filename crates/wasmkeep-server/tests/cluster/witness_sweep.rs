//! ADR 0046, the witness store's sweep (amendment of 2026-12-12), on three
//! real nodes: bytes a store holds of a tenure whose last landing was never
//! told go once no owner has called about it for the sweep's age and the
//! actor's record shows the tenure over (amendment of 2026-12-23), or the
//! bucket returns its last segment held; bytes a takeover may still need
//! stay, whatever their age. A child of the takeover tests, whose rig it
//! uses; like them it runs in the copy of the suite over TLS only (the
//! witness answers on the cluster port).
//!
//! - The issue's sequence: a write held on the witness, the witness stopped
//!   before its landing could be told (the notice, a second's try, is
//!   lost), the owner stopped cleanly (its last landing told once more, to
//!   a witness still down), the actor's segments collected (#622), the
//!   witness started again on its data directory: nothing calls about the
//!   tenure, and the sweep drops it.
//! - The owner cut off from the bucket with writes held only on the
//!   witness: the sweep judges the tenure and keeps it, and the takeover
//!   that comes after serves every acknowledged write from it.

use super::*;

/// The sweep's age on these nodes: past the 3 s a stop or a drain waits
/// for a live tenure, and past the start of a node, which waits as long as a lease
/// lasts (8 s, [`patient`]) with its store open.
const AGE: Duration = Duration::from_secs(12);

impl Trio {
    /// Starts node `id` again over `data`, its witness store swept at
    /// [`AGE`], as the last of [`Trio::nodes`].
    async fn start_sweeping(&mut self, id: &str, data: &std::path::Path) {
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
                patient(config);
                config.cluster.as_mut().unwrap().witness_sweep_age = AGE;
            },
        )
        .await;
        self.nodes.push(node);
    }
}

/// The history's segments in the bucket.
async fn segments(t: &Trio) -> usize {
    bucket_keys(&t.shared)
        .await
        .iter()
        .filter(|k| k.contains("/wal/"))
        .count()
}

/// The sweeps with `outcome` counted on `page`.
fn sweeps(page: &str, outcome: &str) -> u64 {
    value(
        page,
        &format!("wasmkeep_witness_sweeps_total{{outcome=\"{outcome}\"}}"),
    )
}

/// Polls this process's metrics page until `done` says so of it, at most
/// `within`.
async fn page_until(within: Duration, what: &str, done: impl Fn(&str) -> bool) -> String {
    let started = std::time::Instant::now();
    loop {
        let page = metrics_page().await;
        if done(&page) {
            return page;
        }
        assert!(started.elapsed() < within, "{what}:\n{page}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenure_whose_landing_was_lost_is_swept_though_its_segments_were_collected() {
    if !over_tls() {
        return;
    }
    let mut t = trio_configured(None, Some(AGE)).await;
    let (witness, _other) = owned_by_a(&t).await;
    let landed = segments(&t).await;
    // A write acknowledged on the witness while the owner's uploads wait.
    backlog_on_a(&t, 2).await;
    assert!(value(&metrics_page().await, "wasmkeep_witness_bytes") > 0);
    // The witness stops before the segment lands: the owner's landing
    // notice finds nobody, and is not sent again to this store until the
    // hold ends.
    let data = t._dirs[t.index(witness)].path().to_owned();
    stop_listening(t.nodes.remove(t.index(witness))).await;
    t.flaky[0].hold_wal_puts.send_replace(false);
    let started = std::time::Instant::now();
    while segments(&t).await <= landed {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the held upload never landed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The owner stops cleanly while the witness is still down: its last
    // landing, told once more as the hold ends, is lost too.
    stop_listening(t.nodes.remove(t.index("a"))).await;
    let started = std::time::Instant::now();
    while record(&t.shared)
        .await
        .and_then(|r| r.holder)
        .is_some_and(|(n, _)| n.as_str() == "a")
    {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the owner never released"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    // What a compaction above them leaves of the tenure's segments: none.
    use object_store::ObjectStoreExt as _;
    for key in bucket_keys(&t.shared).await {
        if key.contains("/wal/") {
            t.shared.delete(&StorePath::from(key)).await.unwrap();
        }
    }
    assert_eq!(segments(&t).await, 0);
    // The witness again, on its data directory: it holds the bytes, and no
    // owner will ever land them here.
    t.start_sweeping(witness, &data).await;
    let held = value(&metrics_page().await, "wasmkeep_witness_bytes");
    assert!(held > 0, "the store came back holding the tenure");
    assert_eq!(
        sweeps(&metrics_page().await, "over"),
        0,
        "not before the age"
    );
    // Once quiet for the age, the record shows the tenure over: dropped.
    let page = page_until(AGE * 4, "the tenure was never swept", |page| {
        sweeps(page, "over") == 1
    })
    .await;
    assert_eq!(value(&page, "wasmkeep_witness_bytes"), 0);
    assert_eq!(value(&page, "wasmkeep_witness_swept_bytes_total"), held);
    assert_eq!(sweeps(&page, "not_in_bucket"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenure_the_bucket_does_not_hold_is_kept_for_its_takeover() {
    if !over_tls() {
        return;
    }
    let t = trio_configured(None, Some(AGE)).await;
    let (_witness, other) = owned_by_a(&t).await;
    // Writes held only by the witness, and their owner cut off from the
    // bucket: they never land, and nothing calls about the tenure.
    backlog_on_a(&t, 4).await;
    t.kill("a");
    let held = value(&metrics_page().await, "wasmkeep_witness_bytes");
    assert!(held > 0);
    // Judged once quiet for the age, and kept: the bucket does not hold
    // the tenure's last segment.
    let page = page_until(AGE * 4, "the tenure was never judged", |page| {
        sweeps(page, "not_in_bucket") >= 1
    })
    .await;
    assert_eq!((sweeps(&page, "dropped"), sweeps(&page, "over")), (0, 0));
    assert_eq!(value(&page, "wasmkeep_witness_bytes"), held);
    // The takeover seals them on the witness and serves every one.
    let r = served_by(&t, other, Duration::from_secs(30)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}
