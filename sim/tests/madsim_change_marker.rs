//! One change marker per app (`apps/<tenant>/<app>/changed`,
//! `wasmkeep_cluster::app_changed`): a node reads the marker every period
//! and the six keys that say whether and what it serves (`current`, the
//! tombstone `deleted`, the restore fence `restoring`, `recreated`,
//! `restored`, `secrets/current`) only when the marker changed, at its
//! start, and every minute. The decisions are
//! the server's own (`ChangeWatch`); the bucket, the writers and the node's
//! period are modelled here, in ms of one true clock.
//!
//! Each seed runs one node over four minutes: it restarts now and then,
//! and its marker reads and its full reads fail now and then (rarely
//! enough that the minute's fallback is what most often reads the six at
//! rest). Writers write a tombstone, a
//! restore's fence, its removal, a deploy or a secrets change (to the model
//! they are one object, the newest write landed), each then its marker,
//! which lands at once, late (up to 20 s after), or never (the write failed,
//! so did the command).
//!
//! Checked, for every write: the node's view holds it (or a later one) by
//! - the first period after a later marker landed, when one did: today's
//!   bound counted from the marker's write, which is what the cluster
//!   tests' "stops serving within" bounds see, since the command writes it
//!   at once after the object;
//! - the first period a minute after it landed, whatever the marker did
//!   (lost or late).
//!
//! Broken variants must be caught, each by the bound it breaks: the six
//! read before the marker, a failed marker read taken as unchanged, a
//! failed full read not retried and the marker removed with the app's
//! other keys (the marker's bound); no fallback minute (the minute's).
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use wasmkeep_cluster::app_changed::{ChangeWatch, FALLBACK_MS};
use wasmkeep_sim::rng::Rng;

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
}

/// The node's period (`DEPLOY_CHECK_EVERY`).
const PERIOD: u64 = 3_000;
/// How much later than a period a check may start (the work of the one
/// before, a slow bucket).
const JITTER: u64 = 500;
/// How long the six reads of one check take at most, after the marker's.
const READS: u64 = 400;
/// How long a run lasts.
const END: u64 = 240_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Broken {
    None,
    /// The six read before the marker, and the marker read after them kept.
    SixFirst,
    /// No read of the six a minute after the last, whatever the marker.
    NoFallback,
    /// A failed marker read taken as the marker read before it.
    FailedReadUnchanged,
    /// A failed full read taken as done: the marker read before it kept.
    FailedFullReadKept,
    /// The marker removed a moment after it landed, as `app delete` would
    /// remove it with the app's other keys.
    MarkerRemoved,
}

/// Which bound a write broke.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bound {
    /// A period after a later marker landed.
    Marker,
    /// A period after the minute.
    Minute,
}

#[derive(Clone, Copy, Debug)]
enum Marker {
    /// Written right after the object.
    Prompt,
    /// Landed up to 20 s after the object (a slow request).
    Late,
    /// Never landed: the command failed.
    Lost,
}

#[derive(Clone, Debug)]
struct Write {
    /// When the object landed.
    at: u64,
    /// When its marker landed, if it did.
    marker: Option<u64>,
}

/// The bucket: the writes and the markers' landings.
struct Bucket {
    writes: Vec<Write>,
    /// Every marker write's landing, in order.
    markers: Vec<u64>,
    /// When the marker was removed (only in [`Broken::MarkerRemoved`]).
    removals: Vec<u64>,
}

impl Bucket {
    /// The newest write landed at `t` (0: none), as a full read finds it.
    fn object(&self, t: u64) -> usize {
        self.writes.iter().filter(|w| w.at <= t).count()
    }

    /// The marker at `t`: a body per write (`None`: never written).
    fn marker(&self, t: u64) -> Option<Vec<u8>> {
        let n = self.markers.iter().filter(|&&m| m <= t).count();
        let last = self.markers.iter().filter(|&&m| m <= t).max();
        let removed = self
            .removals
            .iter()
            .any(|&r| r <= t && last.is_none_or(|&l| r > l));
        (n > 0 && !removed).then(|| format!("{n}\n").into_bytes())
    }
}

fn scenario(rng: &mut Rng) -> Bucket {
    let mut writes = Vec::new();
    let mut at = 5_000;
    loop {
        at += 1 + rng.below(40_000);
        if at > END - 80_000 {
            break;
        }
        let marker = match [Marker::Prompt, Marker::Late, Marker::Lost][rng.below(3) as usize] {
            Marker::Prompt => Some(at + 1 + rng.below(200)),
            Marker::Late => Some(at + 1 + rng.below(20_000)),
            Marker::Lost => None,
        };
        writes.push(Write { at, marker });
    }
    writes.sort_by_key(|w| w.at);
    let mut markers: Vec<u64> = writes.iter().filter_map(|w| w.marker).collect();
    markers.sort_unstable();
    Bucket {
        writes,
        markers,
        removals: Vec::new(),
    }
}

/// True with probability `n`/1000.
fn permille(rng: &mut Rng, n: u64) -> bool {
    rng.below(1_000) < n
}

/// What the node's view held after each check: (when the check's full
/// read was made, the newest write it found; `None`: the read failed).
type Views = Vec<(u64, Option<usize>)>;

/// One node's run: its views, and how many full reads the minute's
/// fallback alone made.
fn run(rng: &mut Rng, bucket: &Bucket, broken: Broken) -> (Views, usize) {
    let mut views = Vec::new();
    let mut by_minute = 0;
    let mut watch = ChangeWatch::new();
    // The marker as read before the last full read, as the watch holds it.
    let mut read_with: Option<Option<Vec<u8>>> = None;
    let mut t = rng.below(5_000);
    while t < END {
        // A restart: everything is read again, as at a start.
        if permille(rng, 5) {
            watch = ChangeWatch::new();
            read_with = None;
        }
        let took = 1 + rng.below(READS);
        let (marker_at, six_at) = if broken == Broken::SixFirst {
            (t + took, t)
        } else {
            (t, t + took)
        };
        let marker = if permille(rng, 10) {
            Err(())
        } else {
            Ok(bucket.marker(marker_at))
        };
        let due = match (&marker, broken, &read_with) {
            (Err(()), Broken::FailedReadUnchanged, Some(with)) => {
                watch.full_read_due(t, Ok(with.as_deref()))
            }
            _ => watch.full_read_due(t, marker.as_ref().map(Option::as_deref).map_err(|&()| ())),
        };
        // Due only because a minute passed since the last full read.
        let by_minute_alone = read_with.is_some()
            && marker
                .as_ref()
                .is_ok_and(|m| !watch.full_read_due(0, Ok(m.as_deref())));
        let fallback_ignored = broken == Broken::NoFallback && by_minute_alone;
        if due && !fallback_ignored {
            by_minute += usize::from(by_minute_alone);
            let with = marker.ok();
            if permille(rng, 10) {
                if broken == Broken::FailedFullReadKept {
                    watch.full_read(t, with.clone());
                    read_with = with;
                } else {
                    watch.full_read_failed();
                    read_with = None;
                }
                views.push((six_at, None));
            } else {
                views.push((six_at, Some(bucket.object(six_at))));
                watch.full_read(t, with.clone());
                read_with = with;
            }
        }
        t += PERIOD + rng.below(JITTER);
    }
    (views, by_minute)
}

/// The first violated bound, if any: (write, its deadline, when seen,
/// which bound).
fn check(bucket: &Bucket, views: &Views) -> Option<(usize, u64, Option<u64>, Bound)> {
    // The last check before a deadline may start up to a period and its
    // jitter after it, and its full read the reads' time after that.
    let slack = PERIOD + JITTER + READS + 2;
    for (i, w) in bucket.writes.iter().enumerate() {
        let index = i + 1;
        let fallback = w.at + FALLBACK_MS + slack;
        let (deadline, bound) = match bucket.markers.iter().find(|&&m| m >= w.at) {
            Some(m) if m + slack < fallback => (m + slack, Bound::Marker),
            _ => (fallback, Bound::Minute),
        };
        // A full read that failed in time is made again the next period:
        // a period more each (a bucket that does not answer).
        let mut deadline = deadline;
        for (at, _) in views.iter().filter(|(_, newest)| newest.is_none()) {
            if *at >= w.at && *at <= deadline {
                deadline += PERIOD + JITTER + READS;
            }
        }
        if deadline > END - slack {
            continue;
        }
        let seen = views
            .iter()
            .find(|(at, newest)| *at >= w.at && newest.is_some_and(|n| n >= index))
            .map(|(at, _)| *at);
        if seen.is_none_or(|s| s > deadline) {
            return Some((index, deadline, seen, bound));
        }
    }
    None
}

#[test]
fn every_write_is_seen_within_its_bound_with_the_marker_lost_or_late() {
    let mut writes = 0;
    let mut lost = 0;
    let mut by_minute = 0;
    for seed in 0..seeds() {
        let mut rng = Rng::new(seed);
        let bucket = scenario(&mut rng);
        let (views, minute) = run(&mut rng, &bucket, Broken::None);
        by_minute += minute;
        if let Some((w, deadline, seen, bound)) = check(&bucket, &views) {
            panic!(
                "seed {seed}: write {w} ({:?}) not seen by {deadline} ({bound:?} bound; seen \
                 {seen:?})",
                bucket.writes[w - 1],
            );
        }
        writes += bucket.writes.len();
        lost += bucket.writes.iter().filter(|w| w.marker.is_none()).count();
    }
    assert!(
        writes > 100 && lost > 10 && by_minute > 100,
        "vacuous: {writes} writes, {lost} lost markers, {by_minute} full \
         reads by the minute alone"
    );
}

/// At rest, once on the marker, a node reads the six only every minute:
/// what the change saves.
#[test]
fn at_rest_on_the_marker_the_six_are_read_once_a_minute() {
    let bucket = Bucket {
        writes: Vec::new(),
        markers: Vec::new(),
        removals: Vec::new(),
    };
    let mut watch = ChangeWatch::new();
    let mut reads = 0;
    let mut t = 0;
    while t < 600_000 {
        let marker = bucket.marker(t);
        if watch.full_read_due(t, Ok(marker.as_deref())) {
            reads += 1;
            watch.full_read(t, Some(marker));
        }
        t += PERIOD;
    }
    // Ten minutes: the start, then once a minute.
    assert_eq!(reads, 10);
}

#[test]
fn the_unsafe_marker_rules_are_caught() {
    let seeds = seeds().max(2_000);
    for (broken, breaks) in [
        (Broken::SixFirst, Bound::Marker),
        (Broken::FailedReadUnchanged, Bound::Marker),
        (Broken::FailedFullReadKept, Bound::Marker),
        (Broken::MarkerRemoved, Bound::Marker),
        (Broken::NoFallback, Bound::Minute),
    ] {
        let caught = (0..seeds).find_map(|seed| {
            let mut rng = Rng::new(seed);
            let mut bucket = scenario(&mut rng);
            if broken == Broken::MarkerRemoved {
                bucket.removals = bucket
                    .markers
                    .iter()
                    .map(|m| m + 1 + rng.below(2_000))
                    .collect();
            }
            let (views, _) = run(&mut rng, &bucket, broken);
            check(&bucket, &views).map(|(.., bound)| (seed, bound))
        });
        let Some((seed, bound)) = caught else {
            panic!("{broken:?} was not caught in {seeds} seeds");
        };
        assert_eq!(bound, breaks, "{broken:?}, first caught at seed {seed}");
    }
}

/// ADR 0060. A writer can die with just an intent. A resent switch can
/// also get a 412. Its read back delays the marker or fails altogether.
/// A follower must still see the switch. The other writer's marker can
/// arrive on either side of it.
#[test]
fn an_unanswered_intent_neither_announces_nor_hides_a_switch() {
    for seed in 0..seeds() {
        let mut rng = Rng::new(seed);
        let read_back = 1 + rng.below(90_000);
        for (switched, delay) in [
            (false, None),
            (true, None),
            (true, Some(1)),
            (true, Some(read_back)),
        ] {
            let at = 10_000 + rng.below(20_000);
            let mut writes = vec![Write {
                at: 5_000,
                marker: Some(5_001 + rng.below(30_000)),
            }];
            if switched {
                writes.push(Write {
                    at,
                    marker: delay.map(|ms| at + ms),
                });
            }
            let markers = writes.iter().filter_map(|w| w.marker).collect();
            let bucket = Bucket {
                writes,
                markers,
                removals: Vec::new(),
            };
            let (views, _) = run(&mut rng, &bucket, Broken::None);
            assert_eq!(check(&bucket, &views), None, "seed {seed}");
            assert_eq!(
                views.iter().rev().find_map(|(_, v)| *v),
                Some(1 + usize::from(switched))
            );
        }
    }
}
