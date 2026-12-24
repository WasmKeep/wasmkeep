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
    // "held" was kept by the record that named it, read alone (#600);
    // "free" went through a sweep. Next time both are kept by a read of
    // what blocked them alone, the unreadable object for "free".
    assert_eq!(done.blocker_reads, 1, "{done:?}");
    let next = round(&mut r, &b, now + HOLD_BACK_MS).await;
    assert_eq!(next.named, ["free", "held"], "{next:?}");
    assert_eq!((next.pages, next.blocker_reads), (0, 2), "{next:?}");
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
            blocker_reads: BLOCKER_READS,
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
    async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
        crate::store::Store::delete(self, key).await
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
    // The record that named the node, read alone first (#600), then the
    // sweep its change starts, which reads only that record again.
    assert_eq!(second[0].blocker_reads, 1, "{:?}", second[0]);
    assert_eq!(b.gets.get() - gets, 2);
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

/// #600, item 2: a node that crashed and that a record still names is not
/// swept for again at each hold-back. The record that named it is read
/// alone: while it still names the node, the lease is held back again with
/// no listing of `owners/` and one read; once it no longer does, a full
/// sweep judges the lease again, which removes it when nothing else names
/// it.
#[tokio::test]
async fn an_unchanged_blocker_is_read_alone_not_swept_again() {
    let inner = bucket();
    let start = now();
    finalized(&inner).await;
    released(&inner, "n", start - 2 * DAY).await;
    for i in 0..30 {
        put(
            &inner,
            &format!("state/acme/shop/owners/c/r{i:02}"),
            free_record(),
        )
        .await;
    }
    put(&inner, "state/acme/shop/owners/c/z", record_naming("n")).await;
    let clock = std::cell::Cell::new(start);
    let b = Timed::new(inner, &clock);
    let s = small(10, 10, 4);
    let mut r = Remover::new();
    let first = sweep(&mut r, &b, &clock, &s).await;
    assert_eq!(first.last().unwrap().named, ["n"]);
    for _ in 0..3 {
        clock.set(clock.get() + HOLD_BACK_MS + 1);
        let gets = b.gets.get();
        let again = timed_round_with(&mut r, &b, &s).await;
        assert_eq!(again.named, ["n"], "{again:?}");
        assert_eq!(again.kept, ["n"], "{again:?}");
        assert_eq!(again.pages, 0, "no listing of owners/: {again:?}");
        assert_eq!(again.record_reads, 0, "{again:?}");
        assert_eq!(again.blocker_reads, 1, "{again:?}");
        assert_eq!(b.gets.get() - gets, 1);
        assert!(!again.swept);
        // Held back between: nothing read.
        let gets = b.gets.get();
        let quiet = timed_round_with(&mut r, &b, &s).await;
        assert_eq!(quiet, Round::default());
        assert_eq!(b.gets.get(), gets);
    }
    // Freed: the next hold-back sweeps, and removes the lease.
    put(&b.inner, "state/acme/shop/owners/c/z", free_record()).await;
    clock.set(clock.get() + HOLD_BACK_MS + 1);
    let last = sweep(&mut r, &b, &clock, &s).await;
    assert_eq!(last[0].blocker_reads, 1, "{:?}", last[0]);
    assert!(last[0].pages > 0, "{:?}", last[0]);
    assert_eq!(last.last().unwrap().removed, ["n"], "{last:?}");
}

async fn timed_round_with(r: &mut Remover, b: &Timed<'_>, s: &Settings) -> Round {
    r.round(
        b,
        &crate::lease::tests::At(b.clock),
        "acme/shop",
        s,
        std::future::pending,
        || true,
    )
    .await
    .unwrap()
}

/// Two records name the node; the one that blocked it is freed. That frees
/// nothing by itself: a full sweep follows, finds the other, and keeps the
/// lease, which the other then blocks. Cleared on the freed blocker alone
/// (the broken variant), the lease is removed while a record names its
/// node.
#[tokio::test]
async fn a_freed_blocker_starts_a_sweep_and_never_clears_by_itself() {
    async fn run(fault: Fault) -> (Round, Round) {
        let b = bucket();
        let now = now();
        finalized(&b).await;
        released(&b, "n", now - 2 * DAY).await;
        put(&b, "state/acme/blog/owners/c/x", record_naming("n")).await;
        put(&b, "state/acme/shop/owners/c/y", record_naming("n")).await;
        let mut r = Remover::with_fault(fault);
        let first = round(&mut r, &b, now).await;
        assert_eq!(first.named, ["n"], "{first:?}");
        put(&b, "state/acme/blog/owners/c/x", free_record()).await;
        let second = round(&mut r, &b, now + HOLD_BACK_MS).await;
        put(&b, "state/acme/shop/owners/c/y", free_record()).await;
        let third = round(&mut r, &b, now + 2 * HOLD_BACK_MS).await;
        (second, third)
    }
    let (second, third) = run(Fault::None).await;
    assert_eq!(second.named, ["n"], "{second:?}");
    assert_eq!(second.blocker_reads, 1, "{second:?}");
    assert!(second.swept, "the freed blocker starts a sweep: {second:?}");
    assert!(second.removed.is_empty(), "{second:?}");
    // Now blocked by `y`: read alone, found freed, swept, removed.
    assert_eq!(third.blocker_reads, 1, "{third:?}");
    assert!(third.swept, "{third:?}");
    assert_eq!(third.removed, ["n"], "{third:?}");
    let (broken, _) = run(Fault::BlockerFreedClears).await;
    assert_eq!(broken.removed, ["n"], "the broken variant: {broken:?}");
}

/// A blocker taken as unchanged whatever it holds (the broken variant)
/// keeps the lease for good once the record is gone: the read must judge
/// what it finds.
#[tokio::test]
async fn a_blocker_kept_whatever_it_holds_never_frees_the_lease() {
    async fn removed(fault: Fault) -> Vec<String> {
        let b = bucket();
        let now = now();
        finalized(&b).await;
        released(&b, "n", now - 2 * DAY).await;
        put(&b, "state/acme/shop/owners/c/x", record_naming("n")).await;
        let mut r = Remover::with_fault(fault);
        let first = round(&mut r, &b, now).await;
        assert_eq!(first.named, ["n"], "{first:?}");
        Keys::delete(&b, "state/acme/shop/owners/c/x")
            .await
            .unwrap();
        let mut removed = Vec::new();
        for i in 1..4 {
            removed.extend(round(&mut r, &b, now + i * HOLD_BACK_MS).await.removed);
        }
        removed
    }
    assert_eq!(removed(Fault::None).await, ["n"], "a blocker gone frees");
    assert!(removed(Fault::BlockerKept).await.is_empty());
}

/// The blocker is remembered for the lease's version: a lease written
/// again (a node that started under the id and was released again) is
/// judged by a full sweep, as any lease at a new version.
#[tokio::test]
async fn a_lease_written_again_is_swept_again() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    released(&b, "n", now - 2 * DAY).await;
    put(&b, "state/acme/shop/owners/c/x", record_naming("n")).await;
    let mut r = Remover::new();
    assert_eq!(round(&mut r, &b, now).await.named, ["n"]);
    // Listed as written later: a remover reads again a key whose time
    // changed (in milliseconds).
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    released(&b, "n", now - 2 * DAY + 1).await;
    let again = round(&mut r, &b, now + HOLD_BACK_MS).await;
    assert_eq!(again.blocker_reads, 0, "{again:?}");
    assert!(again.swept && again.pages > 0, "{again:?}");
    assert_eq!(again.named, ["n"], "{again:?}");
}

/// More blockers than the bound, each still naming its node at every
/// hold-back: the keys are read longest-unread first, so the highest key
/// is read too. Freed, its lease reaches a sweep and is removed within a
/// bounded number of rounds. Read lowest key first, the lowest blockers'
/// leases come due again before the highest is ever read, and it waits
/// for good.
#[tokio::test]
async fn blockers_past_the_bound_are_read_in_turn() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    let ids = ["n1", "n2", "n3"];
    for id in ids {
        released(&b, id, now - 2 * DAY).await;
        put(
            &b,
            &format!("state/acme/shop/owners/c/{id}"),
            record_naming(id),
        )
        .await;
    }
    let s = Settings {
        scan: Scan {
            blocker_reads: 2,
            parallel: 1,
            ..Scan::default()
        },
        ..settings()
    };
    let mut r = Remover::new();
    let first = round_with(&mut r, &b, now, &s).await;
    assert_eq!(first.named, ids, "{first:?}");
    // The highest key's record freed: only a read of it starts the sweep
    // that removes its lease.
    put(&b, "state/acme/shop/owners/c/n3", free_record()).await;
    let mut removed = Vec::new();
    for k in 1..=4 {
        let done = round_with(&mut r, &b, now + k * HOLD_BACK_MS, &s).await;
        assert!(done.blocker_reads <= 2, "{done:?}");
        removed.extend(done.removed);
        if !removed.is_empty() {
            break;
        }
    }
    assert_eq!(removed, ["n3"], "the highest blocker was never read");
}

/// A bound of 0 reads one key a round, as a page of 0 lists one key: the
/// remembered leases never wait for good.
#[tokio::test]
async fn a_bound_of_zero_still_reads_one_blocker() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    released(&b, "n", now - 2 * DAY).await;
    put(&b, "state/acme/shop/owners/c/x", record_naming("n")).await;
    let s = Settings {
        scan: Scan {
            blocker_reads: 0,
            ..Scan::default()
        },
        ..settings()
    };
    let mut r = Remover::new();
    assert_eq!(round_with(&mut r, &b, now, &s).await.named, ["n"]);
    put(&b, "state/acme/shop/owners/c/x", free_record()).await;
    let next = round_with(&mut r, &b, now + HOLD_BACK_MS, &s).await;
    assert_eq!(next.blocker_reads, 1, "{next:?}");
    assert_eq!(next.removed, ["n"], "{next:?}");
}

/// A blocker rewritten to name another node no longer keeps the lease: a
/// sweep judges it again (and finds nothing else naming it).
#[tokio::test]
async fn a_blocker_naming_another_node_sends_the_lease_to_a_sweep() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    released(&b, "n", now - 2 * DAY).await;
    put(&b, "state/acme/shop/owners/c/x", record_naming("n")).await;
    let mut r = Remover::new();
    assert_eq!(round(&mut r, &b, now).await.named, ["n"]);
    put(&b, "state/acme/shop/owners/c/x", record_naming("other")).await;
    let next = round(&mut r, &b, now + HOLD_BACK_MS).await;
    assert_eq!(next.blocker_reads, 1, "{next:?}");
    assert!(next.kept.is_empty() && next.swept, "{next:?}");
    assert_eq!(next.removed, ["n"], "{next:?}");
}

/// An object that was not a record and is now one naming nobody frees
/// what it blocked: those leases go to a sweep.
#[tokio::test]
async fn an_unreadable_blocker_that_becomes_a_record_frees_its_leases() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    released(&b, "n", now - 2 * DAY).await;
    put(&b, "state/acme/shop/owners/c/junk", b"junk".to_vec()).await;
    let mut r = Remover::new();
    assert_eq!(round(&mut r, &b, now).await.named, ["n"]);
    put(&b, "state/acme/shop/owners/c/junk", free_record()).await;
    let next = round(&mut r, &b, now + HOLD_BACK_MS).await;
    assert_eq!(next.blocker_reads, 1, "{next:?}");
    assert_eq!(next.removed, ["n"], "{next:?}");
}

/// Two leases one key blocks cost one read between them.
#[tokio::test]
async fn leases_sharing_a_blocker_share_its_read() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    for id in ["n1", "n2"] {
        released(&b, id, now - 2 * DAY).await;
    }
    put(&b, "state/acme/shop/owners/c/junk", b"junk".to_vec()).await;
    let mut r = Remover::new();
    assert_eq!(round(&mut r, &b, now).await.named, ["n1", "n2"]);
    let next = round(&mut r, &b, now + HOLD_BACK_MS).await;
    assert_eq!(next.blocker_reads, 1, "{next:?}");
    assert_eq!(next.kept, ["n1", "n2"], "{next:?}");
    assert_eq!(next.pages, 0, "{next:?}");
}

/// At most [`Scan::blocker_reads`] blockers are read a round. A lease
/// whose blocker is not read this round waits for a later one: it starts
/// no sweep.
#[tokio::test]
async fn blocker_reads_are_bounded_and_the_rest_wait() {
    let b = bucket();
    let now = now();
    finalized(&b).await;
    for id in ["n1", "n2"] {
        released(&b, id, now - 2 * DAY).await;
        put(
            &b,
            &format!("state/acme/shop/owners/c/{id}"),
            record_naming(id),
        )
        .await;
    }
    let s = Settings {
        scan: Scan {
            blocker_reads: 1,
            ..Scan::default()
        },
        ..settings()
    };
    let mut r = Remover::new();
    let first = round_with(&mut r, &b, now, &s).await;
    assert_eq!(first.named, ["n1", "n2"], "{first:?}");
    let t = now + HOLD_BACK_MS;
    let second = round_with(&mut r, &b, t, &s).await;
    assert_eq!(second.blocker_reads, 1, "{second:?}");
    assert_eq!(second.named, ["n1"], "{second:?}");
    assert_eq!(second.pages, 0, "the other waits, unswept: {second:?}");
    let third = round_with(&mut r, &b, t + 1, &s).await;
    assert_eq!(third.blocker_reads, 1, "{third:?}");
    assert_eq!(third.named, ["n2"], "{third:?}");
    assert_eq!(third.pages, 0, "{third:?}");
    assert_eq!(round_with(&mut r, &b, t + 2, &s).await, Round::default());
}

/// A failed read of a blocker stops the round: never taken for a record
/// that names the node, nor for one that does not.
#[tokio::test]
async fn a_failed_blocker_read_stops_the_round() {
    let inner = bucket();
    let start = now();
    finalized(&inner).await;
    released(&inner, "n", start - 2 * DAY).await;
    put(&inner, "state/acme/shop/owners/c/x", record_naming("n")).await;
    let clock = std::cell::Cell::new(start);
    let b = Failing {
        timed: Timed::new(inner, &clock),
        fail: std::cell::Cell::new(false),
    };
    let s = settings();
    let mut r = Remover::new();
    let first = failing_round(&mut r, &b, &clock, &s).await;
    assert_eq!(first.named, ["n"], "{first:?}");
    clock.set(clock.get() + HOLD_BACK_MS + 1);
    b.fail.set(true);
    let failed = failing_round(&mut r, &b, &clock, &s).await;
    assert!(failed.failed.is_some(), "{failed:?}");
    assert!(failed.named.is_empty(), "{failed:?}");
    assert!(failed.removed.is_empty(), "{failed:?}");
    assert_eq!(failed.pages, 0, "{failed:?}");
    assert!(present(&b.timed.inner, "nodes/n").await);
    // Answering again after the pause: read alone again, still named.
    b.fail.set(false);
    clock.set(clock.get() + HOLD_BACK_MS + 1);
    let next = failing_round(&mut r, &b, &clock, &s).await;
    assert_eq!(next.named, ["n"], "{next:?}");
    assert_eq!((next.pages, next.blocker_reads), (0, 1), "{next:?}");
}

async fn failing_round(
    r: &mut Remover,
    b: &Failing<'_>,
    clock: &std::cell::Cell<u64>,
    s: &Settings,
) -> Round {
    r.round(
        b,
        &crate::lease::tests::At(clock),
        "acme/shop",
        s,
        std::future::pending,
        || true,
    )
    .await
    .unwrap()
}

/// [`Timed`], whose reads under `owners/` fail while `fail` is set.
struct Failing<'a> {
    timed: Timed<'a>,
    fail: std::cell::Cell<bool>,
}

impl Bucket for Failing<'_> {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        if self.fail.get() && key.contains("/owners/") {
            return Err(BucketError::Unavailable("down".into()));
        }
        self.timed.get(key).await
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.timed.create(key, body).await
    }
    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.timed.replace(key, body, expected).await
    }
}

impl Keys for Failing<'_> {
    async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
        self.timed.list_keys(prefix).await
    }
    async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
        self.timed.put_empty(key).await
    }
    async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.timed.put_body(key, body).await
    }
    async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
        self.timed.get_body(key).await
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        Keys::delete(&self.timed, key).await
    }
}

impl Directory for Failing<'_> {
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        Directory::put(&self.timed, key, body).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Directory::list(&self.timed, prefix).await
    }
    async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        self.timed.read(keys).await
    }
}

impl Store for Failing<'_> {
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, BucketError> {
        Store::list(&self.timed, prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        max: usize,
    ) -> Result<crate::store::Page, BucketError> {
        self.timed.list_page(prefix, after, max).await
    }
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
        self.timed.list_dirs(prefix).await
    }
    async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
        self.timed.copy(from, to).await
    }
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        Store::put(&self.timed, key, body).await
    }
    async fn delete(&self, key: &str) -> Result<(), BucketError> {
        Store::delete(&self.timed, key).await
    }
    async fn delete_once(&self, key: &str) -> Result<(), BucketError> {
        crate::store::Store::delete(self, key).await
    }
}
