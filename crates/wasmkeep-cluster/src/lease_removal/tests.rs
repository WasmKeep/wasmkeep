use super::*;
use crate::app_format::floor::{self, Minor};
use crate::node_lease::{OwnerRecord, encode_forgotten, forget_delete_bound_ms};
use crate::object_store::ObjectStoreBucket;

const DAY: u64 = 24 * 60 * 60 * 1000;

fn bucket() -> ObjectStoreBucket {
    ObjectStoreBucket::new(
        std::sync::Arc::new(object_store::memory::InMemory::new()),
        "wk",
    )
}

/// Later than the in-memory store's clock by a minute: what was just
/// written lists as old enough to be read.
fn now() -> u64 {
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    u64::try_from(wall).unwrap() + 60_000
}

fn settings() -> Settings {
    Settings {
        after_ms: DAY,
        horizon_ms: 10_000,
        config: LeaseConfig::default_safe(),
        hold_back_ms: HOLD_BACK_MS,
        scan: Scan::default(),
    }
}

fn body(app: &str, id: &str, version: &str, state: &str, at: u64) -> Vec<u8> {
    format!(
        "wasmkeep-node 3\n{state} i-{id}\n{at}\n{id}\nhttp://{id}\n{version}\n{app}\n\n\nserving\n\n\n"
    )
    .into_bytes()
}

async fn put(b: &ObjectStoreBucket, key: &str, body: Vec<u8>) {
    b.put_body(key, body).await.unwrap();
}

async fn finalized(b: &ObjectStoreBucket) {
    floor::raise(b, "formats/acme/shop/floor", Minor { major: 0, minor: 9 })
        .await
        .unwrap();
}

async fn round(r: &mut Remover, b: &ObjectStoreBucket, now: u64) -> Round {
    round_with(r, b, now, &settings()).await
}

async fn round_with(r: &mut Remover, b: &ObjectStoreBucket, now: u64, s: &Settings) -> Round {
    let t = std::cell::Cell::new(now);
    r.round(
        b,
        &crate::lease::tests::At(&t),
        "acme/shop",
        s,
        std::future::pending,
        || true,
    )
    .await
    .unwrap()
}

async fn present(b: &ObjectStoreBucket, key: &str) -> bool {
    b.get(key).await.unwrap().is_some()
}

/// A released lease of the app older than the period is removed once the
/// app is finalized at 0.9, and a fenced one the same way (#483); a
/// younger one, another app's and a live one stay.
#[tokio::test]
async fn an_old_released_lease_is_removed_after_the_finalize() {
    let b = bucket();
    let now = now();
    put(&b, "nodes/a", body("acme/shop", "a", "0.10.0", "live", now)).await;
    put(
        &b,
        "nodes/old",
        body("acme/shop", "old", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    put(
        &b,
        "nodes/young",
        body("acme/shop", "young", "0.9.0", "released", now - DAY / 2),
    )
    .await;
    put(
        &b,
        "nodes/other",
        body("acme/blog", "other", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    put(
        &b,
        "nodes/fenced",
        body("acme/shop", "fenced", "0.9.0", "fenced", now - 2 * DAY),
    )
    .await;
    let mut r = Remover::new();
    // Before the finalize: nothing written, and what blocks is said.
    let blocked = round(&mut r, &b, now).await;
    assert!(blocked.is_idle(), "{blocked:?}");
    assert!(
        blocked.blocked.as_deref().unwrap().contains("finalize"),
        "{blocked:?}"
    );
    assert!(present(&b, "nodes/old").await);
    finalized(&b).await;
    // Held back after a blocked round: not tried again at once.
    let held = round(&mut r, &b, now + 1).await;
    assert!(held.is_idle() && held.blocked.is_none(), "{held:?}");
    let now = now + HOLD_BACK_MS;
    put(&b, "nodes/a", body("acme/shop", "a", "0.10.0", "live", now)).await;
    let done = round(&mut r, &b, now).await;
    assert_eq!(done.removed, ["fenced", "old"], "{done:?}");
    assert_eq!(done.blocked, None);
    for kept in ["nodes/a", "nodes/young", "nodes/other"] {
        assert!(present(&b, kept).await, "{kept}");
    }
    assert!(!present(&b, "nodes/old").await);
    assert!(!present(&b, "nodes/fenced").await);
    // Nothing more to do; the young one goes once it is old enough.
    assert!(round(&mut r, &b, now).await.is_idle());
    let later = round(&mut r, &b, now + DAY).await;
    assert_eq!(later.removed, ["young"], "{later:?}");
}

/// A live node of the app older than 0.9 blocks the mark, as for the
/// command: nothing is removed while it is live.
#[tokio::test]
async fn a_live_older_node_blocks_the_removal() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    put(&b, "nodes/z", body("acme/shop", "z", "0.8.1", "live", now)).await;
    put(
        &b,
        "nodes/old",
        body("acme/shop", "old", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    let done = round(&mut Remover::new(), &b, now).await;
    assert!(
        done.blocked.as_deref().unwrap().contains("z (0.8.1)"),
        "{done:?}"
    );
    assert!(present(&b, "nodes/old").await);
}

/// A migration tombstone (`wasmkeep-owner moved`, written by 0.8.x at the
/// bare keys) no longer decodes since 0.15. No reader lists those keys, but
/// one met under an app's `owners/` is not a record, so it may name any
/// node and the lease stays (#641): the remover fails closed.
#[tokio::test]
async fn a_migration_tombstone_keeps_every_lease() {
    let tombstone = b"wasmkeep-owner moved\nstate/acme/shop/\n";
    assert_eq!(names_of(tombstone), None);
    let b = bucket();
    let now = now();
    finalized(&b).await;
    put(
        &b,
        "nodes/free",
        body("acme/shop", "free", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    put(&b, "state/acme/shop/owners/c/moved", tombstone.to_vec()).await;
    let done = round(&mut Remover::new(), &b, now).await;
    assert!(done.removed.is_empty(), "{done:?}");
    assert_eq!(done.named, ["free"]);
    assert!(present(&b, "nodes/free").await);
}

/// A record that names the node, any instance, keeps its lease: the lease
/// is what frees it. One that cannot be read keeps every lease, a
/// migration tombstone too ([`a_migration_tombstone_keeps_every_lease`]).
#[tokio::test]
async fn a_record_naming_the_node_keeps_its_lease() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    for id in ["held", "free"] {
        put(
            &b,
            &format!("nodes/{id}"),
            body("acme/shop", id, "0.9.0", "released", now - 2 * DAY),
        )
        .await;
    }
    let record = OwnerRecord {
        holder: Some(("held".into(), "i-old".into())),
        generation: 3,
        recorded: None,
    };
    put(&b, "state/acme/blog/owners/c/x", record.encode()).await;
    let mut r = Remover::new();
    let done = round(&mut r, &b, now).await;
    assert_eq!(done.removed, ["free"], "{done:?}");
    assert_eq!(done.named, ["held"]);
    assert!(present(&b, "nodes/held").await);
    // Held back: the next rounds read no record for it.
    assert_eq!(round(&mut r, &b, now + 1).await, Round::default());
    // An unreadable record: kept, whatever it may name.
    let now = now + HOLD_BACK_MS;
    put(
        &b,
        "nodes/free",
        body("acme/shop", "free", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    put(&b, "state/acme/shop/owners/c/junk", b"junk".to_vec()).await;
    let done = round(&mut r, &b, now).await;
    assert!(done.removed.is_empty(), "{done:?}");
    assert_eq!(done.named, ["free", "held"]);
}

/// A record that names the node as the witness or the tail of acknowledged
/// writes (ADR 0046) keeps its lease too: that actor's takeover waits for
/// the node's store.
#[tokio::test]
async fn a_record_naming_the_node_as_its_witness_keeps_its_lease() {
    use crate::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let b = bucket();
    let now = now();
    finalized(&b).await;
    for id in ["w", "free"] {
        put(
            &b,
            &format!("nodes/{id}"),
            body("acme/shop", id, "0.12.0", "released", now - 2 * DAY),
        )
        .await;
    }
    let record = OwnerRecord {
        holder: None,
        generation: 3,
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("w").unwrap(),
                store: StoreId([7; 16]),
                generation: 3,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    put(&b, "state/acme/shop/owners/c/x", record.encode()).await;
    let mut r = Remover::new();
    let done = round(&mut r, &b, now).await;
    assert_eq!(done.removed, ["free"], "{done:?}");
    assert_eq!(done.named, ["w"]);
    assert!(present(&b, "nodes/w").await);
}

/// A mark older than the bound is a removal that did not finish: ended. A
/// younger one may still have its delete in flight: left.
#[tokio::test]
async fn a_mark_that_stayed_is_ended_and_a_young_one_is_left() {
    let cfg = LeaseConfig::default_safe();
    assert!(stale_mark_ms(&cfg) > forget_delete_bound_ms(&cfg));
    let b = bucket();
    let now = now();
    put(
        &b,
        "nodes/stale",
        encode_forgotten(now - stale_mark_ms(&cfg) - 1),
    )
    .await;
    put(&b, "nodes/young", encode_forgotten(now - 1_000)).await;
    let mut r = Remover::new();
    let done = round(&mut r, &b, now).await;
    assert_eq!(done.ended, ["stale"], "{done:?}");
    assert!(!present(&b, "nodes/stale").await);
    assert!(present(&b, "nodes/young").await);
    // Its time comes.
    let later = round(&mut r, &b, now + stale_mark_ms(&cfg)).await;
    assert_eq!(later.ended, ["young"], "{later:?}");
    // Broken on purpose: kept for ever.
    put(&b, "nodes/kept", encode_forgotten(now - DAY)).await;
    let kept = round(&mut Remover::with_fault(Fault::MarksKept), &b, now).await;
    assert!(kept.ended.is_empty() && present(&b, "nodes/kept").await);
}

/// At most [`MAX_PER_ROUND`] per round, oldest first; the rest next round.
#[tokio::test]
async fn a_round_is_bounded() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    let n = MAX_PER_ROUND + 3;
    for i in 0..n {
        let id = format!("n{i:02}");
        let at = now - 2 * DAY - u64::try_from(i).unwrap();
        put(
            &b,
            &format!("nodes/{id}"),
            body("acme/shop", &id, "0.9.0", "released", at),
        )
        .await;
    }
    let mut r = Remover::new();
    let first = round(&mut r, &b, now).await;
    assert_eq!(first.removed.len(), MAX_PER_ROUND);
    assert_eq!(first.left, 3);
    // Oldest first: the highest numbers are the oldest.
    assert_eq!(first.removed[0], format!("n{:02}", n - 1));
    let second = round(&mut r, &b, now).await;
    assert_eq!(second.removed, ["n02", "n01", "n00"], "{second:?}");
}

/// A key read once is not read again until it is written again: a round
/// over many released leases reads [`READS_PER_ROUND`] at most, then only
/// what changed.
#[tokio::test]
async fn keys_are_read_once_and_a_bounded_number_per_round() {
    let b = bucket();
    let now = now();
    let n = READS_PER_ROUND + 5;
    for i in 0..n {
        let id = format!("n{i:03}");
        put(
            &b,
            &format!("nodes/{id}"),
            body("acme/shop", &id, "0.9.0", "released", now),
        )
        .await;
    }
    let mut r = Remover::new();
    let _ = round(&mut r, &b, now).await;
    assert_eq!(r.seen.len(), READS_PER_ROUND);
    let _ = round(&mut r, &b, now).await;
    assert_eq!(r.seen.len(), n);
    // A key gone from the listing is forgotten.
    crate::control::Keys::delete(&b, "nodes/n000")
        .await
        .unwrap();
    let _ = round(&mut r, &b, now).await;
    assert_eq!(r.seen.len(), n - 1);
}

/// Never younger than the command's own window, whatever the period.
#[tokio::test]
async fn never_younger_than_the_window_of_cluster_forget() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    let cfg = LeaseConfig::default_safe();
    let window = least_age_ms(&cfg, 10_000);
    assert_eq!(window, 25_000);
    put(
        &b,
        "nodes/r",
        body("acme/shop", "r", "0.9.0", "released", now - window),
    )
    .await;
    let s = Settings {
        after_ms: 0,
        ..settings()
    };
    let mut r = Remover::new();
    let kept = round_with(&mut r, &b, now, &s).await;
    assert!(kept.removed.is_empty(), "{kept:?}");
    let gone = round_with(&mut r, &b, now + 1, &s).await;
    assert_eq!(gone.removed, ["r"]);
}

/// The records are read once for every due lease, not once per round: a
/// lease the scan cleared is removed by a later round at the same version
/// without reading them again; one whose version changed is scanned again.
#[tokio::test]
async fn one_scan_of_the_records_covers_every_due_lease() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    for i in 0..MAX_PER_ROUND + 2 {
        let id = format!("n{i:02}");
        let at = now - 2 * DAY - u64::try_from(i).unwrap();
        put(
            &b,
            &format!("nodes/{id}"),
            body("acme/shop", &id, "0.9.0", "released", at),
        )
        .await;
    }
    let mut r = Remover::new();
    let first = round(&mut r, &b, now).await;
    assert_eq!(first.removed.len(), MAX_PER_ROUND);
    assert_eq!(r.cleared.len(), 2, "the rest cleared by the same scan");
    // An unreadable record now would keep them, if they were scanned
    // again: they are not, at the same version.
    put(&b, "state/acme/shop/owners/c/junk", b"junk".to_vec()).await;
    let second = round(&mut r, &b, now).await;
    assert_eq!(second.removed, ["n01", "n00"], "{second:?}");
    // Rewritten: scanned again, and kept.
    put(
        &b,
        "nodes/z",
        body("acme/shop", "z", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    let third = round(&mut r, &b, now).await;
    assert_eq!(third.named, ["z"], "{third:?}");
}

/// A failed request stops the round and holds the due leases of the next
/// ones back, longer after each failure in a row, while marks are still
/// ended; a round that does its work ends the run.
#[tokio::test]
async fn a_failed_round_pauses_the_next_ones() {
    let b = bucket();
    let now = now();
    let mut r = Remover::new();
    let s = settings();
    let every = round_every_ms(&s.config);
    let mut round = Round::default();
    r.failed(&mut round, "x".into(), now, &s);
    assert_eq!(r.paused_until, now + every);
    r.failed(&mut round, "x".into(), now, &s);
    assert_eq!(r.paused_until, now + 2 * every);
    // Paused: a mark that stayed is still ended, a due lease waits.
    finalized(&b).await;
    put(&b, "nodes/m", encode_forgotten(now - DAY)).await;
    put(
        &b,
        "nodes/r",
        body("acme/shop", "r", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    let paused = round_with(&mut r, &b, now + 1, &s).await;
    assert_eq!(paused.ended, ["m"], "{paused:?}");
    assert!(paused.removed.is_empty(), "{paused:?}");
    let later = round_with(&mut r, &b, now + 2 * every, &s).await;
    assert_eq!(later.removed, ["r"], "{later:?}");
    assert_eq!(r.failures, 0);
    // Never longer than four rounds: a starting node waits on a mark for
    // four times ttl plus grace.
    for _ in 0..40 {
        r.failed(&mut round, "x".into(), now, &s);
    }
    assert_eq!(r.paused_until, now + 4 * every);
}

/// A round stops where `go_on` says this node is no longer the remover,
/// and marks and removals share the round's bound.
#[tokio::test]
async fn a_round_stops_when_told_and_marks_share_the_bound() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    for i in 0..MAX_PER_ROUND {
        put(&b, &format!("nodes/m{i:02}"), encode_forgotten(now - DAY)).await;
    }
    put(
        &b,
        "nodes/r",
        body("acme/shop", "r", "0.9.0", "released", now - 2 * DAY),
    )
    .await;
    let mut r = Remover::new();
    let first = round(&mut r, &b, now).await;
    assert_eq!(first.ended.len(), MAX_PER_ROUND, "{first:?}");
    assert!(first.removed.is_empty(), "the bound is shared: {first:?}");
    let second = round(&mut r, &b, now).await;
    assert_eq!(second.removed, ["r"], "{second:?}");
    // Told to stop: nothing written.
    put(&b, "nodes/m", encode_forgotten(now - DAY)).await;
    let t = std::cell::Cell::new(now);
    let stopped = r
        .round(
            &b,
            &crate::lease::tests::At(&t),
            "acme/shop",
            &settings(),
            std::future::pending,
            || false,
        )
        .await
        .unwrap();
    assert!(stopped.is_idle(), "{stopped:?}");
    assert!(present(&b, "nodes/m").await);
}

/// A first round over many released leases reads the most recently
/// written keys first: a mark is not left behind them for rounds.
#[tokio::test]
async fn a_mark_is_read_before_old_released_leases() {
    let b = bucket();
    let now = now();
    for i in 0..READS_PER_ROUND + 10 {
        let id = format!("a{i:03}");
        put(
            &b,
            &format!("nodes/{id}"),
            body("acme/shop", &id, "0.9.0", "released", now),
        )
        .await;
    }
    // Written last: listed with the latest time.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    put(&b, "nodes/zz", encode_forgotten(now - DAY)).await;
    let first = round(&mut Remover::new(), &b, now).await;
    assert_eq!(first.ended, ["zz"], "{first:?}");
}

fn free_record() -> Vec<u8> {
    OwnerRecord {
        holder: None,
        generation: 1,
        recorded: None,
    }
    .encode()
}

fn record_naming(node: &str) -> Vec<u8> {
    OwnerRecord {
        holder: Some((node.into(), "i-old".into())),
        generation: 2,
        recorded: None,
    }
    .encode()
}

async fn released(b: &ObjectStoreBucket, id: &str, at: u64) {
    put(
        b,
        &format!("nodes/{id}"),
        body("acme/shop", id, "0.9.0", "released", at),
    )
    .await;
}

/// A live lease of the app not written for the removal period, by its own
/// date and by the bucket's, is fenced (#483, ADR 0054 section 8), and the
/// next round that reads it fenced removes it; the paused process's next
/// conditional heartbeat is refused. A live peer the bucket shows written
/// lately is never fenced, even by a remover whose clock went two days
/// ahead: the bucket's age is taken against the listing's latest write,
/// not against this node's clock.
#[tokio::test]
async fn a_live_lease_not_written_for_the_period_is_fenced_then_removed() {
    let inner = bucket();
    let start = now();
    finalized(&inner).await;
    put(
        &inner,
        "nodes/stale",
        body("acme/shop", "stale", "0.9.0", "live", start - 2 * DAY),
    )
    .await;
    put(
        &inner,
        "nodes/peer",
        body("acme/shop", "peer", "0.15.0", "live", start),
    )
    .await;
    put(
        &inner,
        "nodes/a",
        body("acme/shop", "a", "0.15.0", "live", start),
    )
    .await;
    let clock = std::cell::Cell::new(start);
    let b = Timed::new(inner, &clock);
    let ahead = start + 2 * DAY;
    // Both written just now by the bucket's clock: neither is fenced, the
    // remover's clock two days ahead notwithstanding.
    let mut r = Remover::new();
    clock.set(ahead);
    let early = timed_round(&mut r, &b).await;
    assert!(early.is_idle(), "{early:?}");
    // The bucket shows `stale` unwritten for two days.
    b.aged.borrow_mut().insert("nodes/stale".into(), 2 * DAY);
    let (_, paused) = b.get("nodes/stale").await.unwrap().unwrap();
    clock.set(ahead + 1);
    let fenced = timed_round(&mut r, &b).await;
    assert_eq!(fenced.fenced, ["stale"], "{fenced:?}");
    assert!(fenced.removed.is_empty(), "{fenced:?}");
    let (lease, _) = b.get("nodes/stale").await.unwrap().unwrap();
    let lease = crate::node_lease::NodeLeaseObject::decode(&lease).unwrap();
    assert_eq!(lease.state, NodeState::Fenced);
    assert_eq!(
        lease.written_at_ms,
        start - 2 * DAY,
        "the fence keeps the date"
    );
    // Read again, fenced: removed by the same steps as a released lease.
    clock.set(ahead + 2);
    let removed = timed_round(&mut r, &b).await;
    assert_eq!(removed.removed, ["stale"], "{removed:?}");
    assert!(!present(&b.inner, "nodes/stale").await);
    assert!(present(&b.inner, "nodes/peer").await);
    // The paused process comes back: its conditional heartbeat is refused,
    // and it stops, as after any fence.
    let heartbeat = body("acme/shop", "stale", "0.9.0", "live", ahead);
    assert_eq!(
        b.replace("nodes/stale", heartbeat, &paused).await,
        Err(BucketError::Conflict)
    );
    assert!(!present(&b.inner, "nodes/stale").await);
}

async fn timed_round(r: &mut Remover, b: &Timed<'_>) -> Round {
    r.round(
        b,
        &crate::lease::tests::At(b.clock),
        "acme/shop",
        &settings(),
        std::future::pending,
        || true,
    )
    .await
    .unwrap()
}

/// Small bounds, so a sweep crosses pages and apps over several rounds.
fn small(page: usize, pages: usize, parallel: usize) -> Settings {
    Settings {
        scan: Scan {
            page,
            pages,
            parallel,
            judged_max: JUDGED_MAX,
        },
        ..settings()
    }
}

/// The sweep lists at most its pages a round and keeps its cursor between
/// rounds, across apps: a record naming the node in the last app, met
/// three rounds in, keeps the lease, and every record is judged once.
#[tokio::test]
async fn the_sweep_is_paged_and_its_cursor_survives_rounds() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    released(&b, "n", now - 2 * DAY).await;
    for app in ["blog", "shop"] {
        for i in 0..7 {
            put(
                &b,
                &format!("state/acme/{app}/owners/c/r{i}"),
                free_record(),
            )
            .await;
        }
    }
    put(&b, "state/acme/shop/owners/c/r9", record_naming("n")).await;
    let s = small(3, 2, 2);
    let mut r = Remover::new();
    let mut scanned = 0;
    let mut cursors = Vec::new();
    let mut rounds = 0;
    loop {
        rounds += 1;
        let done = round_with(&mut r, &b, now + rounds, &s).await;
        assert!(done.pages <= 2, "{done:?}");
        assert!(done.removed.is_empty(), "{done:?}");
        scanned += done.scanned;
        if done.swept {
            assert_eq!(done.named, ["n"], "{done:?}");
            break;
        }
        cursors.push(r.sweep_cursor().unwrap());
        assert!(rounds < 10, "the sweep never ended");
    }
    assert_eq!(scanned, 15, "each record judged once");
    let at = |app: &str, key: &str| {
        (
            "acme".to_owned(),
            app.to_owned(),
            Some(format!("state/acme/{app}/owners/c/{key}")),
        )
    };
    assert_eq!(cursors, [at("blog", "r5"), at("shop", "r2")]);
    assert_eq!(rounds, 3);
    assert!(present(&b, "nodes/n").await);
}

/// A failed round keeps the sweep: the round after its pause goes on from
/// the cursor, and the sweep ends with every record judged once.
#[tokio::test]
async fn a_failure_ends_the_round_but_not_the_cursor() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    released(&b, "n", now - 2 * DAY).await;
    for i in 0..6 {
        put(&b, &format!("state/acme/shop/owners/c/r{i}"), free_record()).await;
    }
    let s = small(2, 1, 2);
    let mut r = Remover::new();
    let first = round_with(&mut r, &b, now, &s).await;
    assert_eq!(first.scanned, 2, "{first:?}");
    let cursor = r.sweep_cursor();
    assert!(cursor.is_some());
    let mut failed = Round::default();
    r.failed(&mut failed, "x".into(), now, &s);
    // Paused: the sweep waits, its cursor kept.
    let paused = round_with(&mut r, &b, now + 1, &s).await;
    assert_eq!(paused.scanned, 0, "{paused:?}");
    assert_eq!(r.sweep_cursor(), cursor);
    let every = round_every_ms(&s.config);
    let (mut scanned, mut removed) = (first.scanned, Vec::new());
    for t in 0..4 {
        let next = round_with(&mut r, &b, now + 2 * every + t, &s).await;
        scanned += next.scanned;
        removed.extend(next.removed);
    }
    assert_eq!(scanned, 6);
    assert_eq!(removed, ["n"]);
}

/// A record rewritten since a sweep judged it is listed with another
/// `ETag` and read again: what it names now counts, and the records left
/// as they were are not read again. Kept whatever its `ETag` (the broken
/// variant), the lease of a node it now names is removed.
#[tokio::test]
async fn a_record_listed_with_another_etag_is_read_again() {
    async fn run(fault: Fault) -> Round {
        let b = bucket();
        let now = now();
        finalized(&b).await;
        released(&b, "x", now - 2 * DAY).await;
        for i in 0..4 {
            put(&b, &format!("state/acme/shop/owners/c/r{i}"), free_record()).await;
        }
        let mut r = Remover::with_fault(fault);
        let first = round(&mut r, &b, now).await;
        assert_eq!(first.removed, ["x"], "{first:?}");
        assert_eq!(first.record_reads, 4, "{first:?}");
        assert_eq!(r.judgments(), 4);
        put(&b, "state/acme/shop/owners/c/r2", record_naming("y")).await;
        released(&b, "y", now - 2 * DAY).await;
        round(&mut r, &b, now + 1).await
    }
    let second = run(Fault::None).await;
    assert_eq!(second.named, ["y"], "{second:?}");
    assert_eq!(second.record_reads, 1, "the rewritten record: {second:?}");
    assert!(second.removed.is_empty());
    let broken = run(Fault::JudgmentsKept).await;
    assert_eq!(broken.removed, ["y"], "the broken variant: {broken:?}");
}

/// A sweep answers only for the leases due when it began. One that became
/// due while it ran waits for the next sweep, which starts from the first
/// record again: a record the first sweep passed may name it. Joined to
/// the sweep under way (the broken variant), it is removed.
#[tokio::test]
async fn a_lease_due_during_a_sweep_waits_for_the_next() {
    async fn run(fault: Fault) -> Vec<String> {
        let b = bucket();
        let now = now();
        finalized(&b).await;
        released(&b, "x", now - 2 * DAY).await;
        for i in 0..3 {
            put(&b, &format!("state/acme/shop/owners/c/r{i}"), free_record()).await;
        }
        let s = small(1, 1, 1);
        let mut r = Remover::with_fault(fault);
        let first = round_with(&mut r, &b, now, &s).await;
        assert_eq!(first.scanned, 1, "{first:?}");
        // Behind the cursor: r0 now names y, whose lease is then due.
        put(&b, "state/acme/shop/owners/c/r0", record_naming("y")).await;
        released(&b, "y", now - 2 * DAY).await;
        let mut removed = Vec::new();
        for t in 1..12 {
            removed.extend(round_with(&mut r, &b, now + t, &s).await.removed);
        }
        removed
    }
    assert_eq!(run(Fault::None).await, ["x"]);
    let broken = run(Fault::JoinsSweep).await;
    assert!(
        broken.contains(&"y".to_owned()),
        "the broken variant: {broken:?}"
    );
}

/// A bucket whose requests take time on a test clock: a listing request
/// [`LIST_MS`], a read [`GET_MS`] for each wave of reads at once (reads in
/// flight together cost one), the rest nothing. Counts the reads and the
/// most in flight at once.
struct Timed<'a> {
    inner: ObjectStoreBucket,
    clock: &'a std::cell::Cell<u64>,
    in_flight: std::cell::Cell<usize>,
    most: std::cell::Cell<usize>,
    gets: std::cell::Cell<usize>,
    /// Keys of `nodes/` listed as written this long before they were.
    aged: std::cell::RefCell<HashMap<String, u64>>,
}

impl<'a> Timed<'a> {
    fn new(inner: ObjectStoreBucket, clock: &'a std::cell::Cell<u64>) -> Self {
        Self {
            inner,
            clock,
            in_flight: std::cell::Cell::new(0),
            most: std::cell::Cell::new(0),
            gets: std::cell::Cell::new(0),
            aged: std::cell::RefCell::default(),
        }
    }
}

const LIST_MS: u64 = 50;
const GET_MS: u64 = 10;

impl Timed<'_> {
    fn tick(&self, ms: u64) {
        self.clock.set(self.clock.get() + ms);
    }
}

impl Bucket for Timed<'_> {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        if key.contains("/owners/") {
            if self.in_flight.get() == 0 {
                self.tick(GET_MS);
            }
            self.in_flight.set(self.in_flight.get() + 1);
            self.most.set(self.most.get().max(self.in_flight.get()));
            self.gets.set(self.gets.get() + 1);
            // Lets the other reads of the wave start before this one ends.
            tokio::task::yield_now().await;
            let got = self.inner.get(key).await;
            self.in_flight.set(self.in_flight.get() - 1);
            return got;
        }
        self.inner.get(key).await
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.inner.create(key, body).await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.inner.replace(key, body, expected).await
    }
}

impl Keys for Timed<'_> {
    async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
        let mut listed = self.inner.list_keys(prefix).await?;
        let aged = self.aged.borrow();
        for (key, modified) in &mut listed {
            if let Some(by) = aged.get(key.as_str()) {
                *modified = modified.saturating_sub(*by);
            }
        }
        Ok(listed)
    }
    async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
        self.inner.put_empty(key).await
    }
    async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.inner.put_body(key, body).await
    }
    async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
        self.inner.get_body(key).await
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        Keys::delete(&self.inner, key).await
    }
}

impl Directory for Timed<'_> {
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        Directory::put(&self.inner, key, body).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Directory::list(&self.inner, prefix).await
    }
    async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        self.inner.read(keys).await
    }
}

impl Store for Timed<'_> {
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError> {
        Store::list(&self.inner, prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<crate::store::Page, BucketError> {
        self.tick(LIST_MS);
        self.inner.list_page(prefix, after, max).await
    }
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
        self.inner.list_dirs(prefix).await
    }
    async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
        self.inner.copy(from, to).await
    }
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        Store::put(&self.inner, key, body).await
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        Store::delete(&self.inner, key).await
    }
}

/// Rounds a round period apart until one ends a sweep; each checked
/// against the bounds.
async fn sweep(
    r: &mut Remover,
    b: &Timed<'_>,
    clock: &std::cell::Cell<u64>,
    s: &Settings,
) -> Vec<Round> {
    let budget = round_every_ms(&s.config);
    let mut rounds = Vec::new();
    loop {
        let before = clock.get();
        let done = r
            .round(
                b,
                &crate::lease::tests::At(clock),
                "acme/shop",
                s,
                std::future::pending,
                || true,
            )
            .await
            .unwrap();
        let took = clock.get() - before;
        assert!(took <= budget + LIST_MS.max(GET_MS), "{took} ms: {done:?}");
        assert!(done.pages <= SCAN_PAGES, "{done:?}");
        assert!(done.failed.is_none(), "{done:?}");
        let swept = done.swept;
        rounds.push(done);
        if swept {
            return rounds;
        }
        assert!(rounds.len() < 100, "the sweep never ended");
        // The next round, a round period after this one began.
        clock.set(clock.get().max(before + budget));
    }
}

/// With 100,000 records (ADR 0054, section 8; #478), every round of the
/// sweep stays inside the round's budget (one round period, at most one
/// request past it), lists at most its pages and reads at most
/// [`SCAN_PARALLEL`] records at once. The sweep ends over several rounds
/// and finds the one record naming the node, at the very end. The next
/// sweep reads only the records rewritten since: the others are judged by
/// their `ETag`.
#[tokio::test]
async fn with_100000_records_each_round_stays_inside_its_budget() {
    const RECORDS: usize = 100_000;
    let inner = bucket();
    let start = now();
    finalized(&inner).await;
    released(&inner, "n", start - 2 * DAY).await;
    let free = free_record();
    for i in 0..RECORDS - 1 {
        put(
            &inner,
            &format!("state/acme/shop/owners/c/r{i:06}"),
            free.clone(),
        )
        .await;
    }
    put(&inner, "state/acme/shop/owners/c/z", record_naming("n")).await;
    let clock = std::cell::Cell::new(start);
    let b = Timed::new(inner, &clock);
    let s = settings();
    let mut r = Remover::new();
    let first = sweep(&mut r, &b, &clock, &s).await;
    let scanned: usize = first.iter().map(|d| d.scanned).sum();
    assert_eq!(scanned, RECORDS);
    assert_eq!(b.gets.get(), RECORDS);
    assert!(
        first.len() >= RECORDS / (SCAN_PAGE * SCAN_PAGES),
        "{}",
        first.len()
    );
    assert_eq!(first.last().unwrap().named, ["n"]);
    assert_eq!(b.most.get(), SCAN_PARALLEL, "reads at once");
    assert_eq!(r.judgments(), RECORDS);
    // Held back, then a second sweep: only the rewritten record is read.
    put(&b.inner, "state/acme/shop/owners/c/z", free.clone()).await;
    clock.set(clock.get() + HOLD_BACK_MS + 1);
    let gets = b.gets.get();
    let second = sweep(&mut r, &b, &clock, &s).await;
    assert_eq!(b.gets.get() - gets, 1);
    let last = second.last().unwrap();
    assert!(last.named.is_empty(), "{last:?}");
    assert_eq!(last.removed, ["n"], "{last:?}");
}

/// #600, item 1: a judgment is kept by 128-bit hashes of the record's key
/// and of its `ETag`, the same for one text within a process, and not
/// only 64 bits wide.
#[test]
fn judgments_are_kept_by_128_bit_hashes() {
    let keys: Vec<u128> = (0..1_000)
        .map(|i| hashed(&format!("state/acme/shop/owners/c/{i}")))
        .collect();
    assert_eq!(keys[7], hashed("state/acme/shop/owners/c/7"));
    assert!(keys.iter().any(|h| h >> 64 != 0));
    assert!(keys.iter().any(|h| h & u128::from(u64::MAX) != 0));
    let mut distinct = keys.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), keys.len());
}
