//! One change marker per app (`apps/<tenant>/<app>/changed`,
//! `wasmkeep_cluster::app_changed`): a node reads the marker every period
//! and the six keys that say whether and what it serves (`current`, the
//! tombstone `deleted`, the restore fence `restoring`, `recreated`,
//! `restored`, `secrets/current`) only when the marker changed, at its
//! start, after the floor reached 0.17, and every minute. The decisions are
//! the server's own (`ChangeWatch`); the bucket, the writers and the node's
//! period are modelled here, in ms of one true clock.
//!
//! Each seed runs one node over four minutes: it restarts now and then,
//! and its marker reads fail now and then. Writers write a tombstone, a
//! restore's fence, its removal, a deploy or a secrets change (to the model
//! they are one object, the newest write landed), each then its marker,
//! which lands at once, late (up to 20 s after), or never (the write failed,
//! so did the command). Writers of 0.16 write no marker; they write only
//! until the app's upgrade is finalized at 0.17, except a request of one
//! that was sent before and lands after (up to `LATE_WRITES`, 40 s).
//!
//! Checked, for every write: the node's view holds it (or a later one) by
//! - the first period after a later marker landed, when one did: today's
//!   bound counted from the marker's write, which is what the cluster
//!   tests' "stops serving within" bounds see, since the command writes it
//!   at once after the object;
//! - the first period a minute after it landed, whatever the marker did
//!   (lost, late or never written);
//! - the first period after it landed, for a 0.16 writer's write that
//!   landed before the finalize: a 0.16 CLI's delete seen within today's
//!   bound by 0.17 nodes before the finalize.
//!
//! Broken variants must be caught: the six read before the marker, no
//! fallback minute, the marker relied on below the floor, and the first
//! period at the floor not reading the six.
//!
//! `RUSTFLAGS="--cfg madsim" cargo test -p wasmkeep-sim --target-dir target/madsim`

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use wasmkeep_cluster::app_changed::{ChangeWatch, FALLBACK_MS};
use wasmkeep_cluster::app_format::floor::Minor;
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
/// `LATE_WRITES`: how long after it was sent a request may land.
const LATE: u64 = 40_000;
/// How long a run lasts.
const END: u64 = 240_000;

const V16: Minor = Minor {
    major: 0,
    minor: 16,
};
const V17: Minor = Minor {
    major: 0,
    minor: 17,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Broken {
    None,
    /// The six read before the marker, and the marker read after them kept.
    SixFirst,
    /// No read of the six a minute after the last, whatever the marker.
    NoFallback,
    /// The marker relied on whatever the floor says.
    IgnoreFloor,
    /// The first period at the floor relies on the marker read before it.
    NoReadAtTheFloor,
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
    /// Written by a 0.16 writer (no marker at all).
    old: bool,
}

/// The bucket: the writes, the markers' landings and the finalize.
struct Bucket {
    writes: Vec<Write>,
    /// Every marker write's landing, in order.
    markers: Vec<u64>,
    /// When the upgrade was finalized at 0.17 (`None`: not in this run).
    finalized: Option<u64>,
}

impl Bucket {
    /// The newest write landed at `t` (0: none), as a full read finds it.
    fn object(&self, t: u64) -> usize {
        self.writes.iter().filter(|w| w.at <= t).count()
    }

    /// The marker at `t`: a body per write (`None`: never written).
    fn marker(&self, t: u64) -> Option<Vec<u8>> {
        let n = self.markers.iter().filter(|&&m| m <= t).count();
        (n > 0).then(|| format!("{n}\n").into_bytes())
    }

    fn floor(&self, t: u64) -> Minor {
        if self.finalized.is_some_and(|f| f <= t) {
            V17
        } else {
            V16
        }
    }
}

fn scenario(rng: &mut Rng) -> Bucket {
    let finalized = (!rng.chance(20)).then(|| 10_000 + rng.below(150_000));
    let mut writes = Vec::new();
    let mut at = 5_000;
    loop {
        at += 1 + rng.below(40_000);
        if at > END - 80_000 {
            break;
        }
        // A 0.16 writer is shut out by the finalize; one may still land a
        // request sent before it.
        let old_allowed = finalized.is_none_or(|f| at < f);
        let old = old_allowed && rng.chance(40);
        let marker = if old {
            None
        } else {
            match [Marker::Prompt, Marker::Late, Marker::Lost][rng.below(3) as usize] {
                Marker::Prompt => Some(at + 1 + rng.below(200)),
                Marker::Late => Some(at + 1 + rng.below(20_000)),
                Marker::Lost => None,
            }
        };
        writes.push(Write { at, marker, old });
    }
    // A 0.16 write sent just before the finalize, and a finalize just
    // after a 0.16 write: the edges of the floor's switch.
    if let Some(f) = finalized {
        if rng.chance(50) {
            let at = f.saturating_sub(1 + rng.below(2_000));
            writes.push(Write {
                at,
                marker: None,
                old: true,
            });
        }
        if rng.chance(30) {
            // Sent before the finalize, landed after it.
            writes.push(Write {
                at: f + 1 + rng.below(LATE),
                marker: None,
                old: true,
            });
        }
    }
    writes.sort_by_key(|w| w.at);
    let mut markers: Vec<u64> = writes.iter().filter_map(|w| w.marker).collect();
    markers.sort_unstable();
    Bucket {
        writes,
        markers,
        finalized,
    }
}

/// What the node's view held after each check: (when the check's full
/// read was made, the newest write it found).
type Views = Vec<(u64, usize)>;

fn run(rng: &mut Rng, bucket: &Bucket, broken: Broken) -> Views {
    let mut views = Vec::new();
    let mut watch = ChangeWatch::new();
    let mut t = rng.below(5_000);
    while t < END {
        // A restart: everything is read again, as at a start.
        if rng.chance(2) {
            watch = ChangeWatch::new();
        }
        if watch.floor_due(t) || broken == Broken::IgnoreFloor {
            let floor = if broken == Broken::IgnoreFloor {
                V17
            } else {
                bucket.floor(t)
            };
            let before = watch.clone();
            watch.floor_read(t, Some(Some(floor)));
            if broken == Broken::NoReadAtTheFloor && !before.in_force() && watch.in_force() {
                // Keeps the last full read's marker as if read at the floor.
                watch = ChangeWatch::new();
                watch.floor_read(t, Some(Some(floor)));
                if let Some((at, _)) = views.last() {
                    watch.full_read(*at, Some(bucket.marker(*at)));
                }
            }
        }
        let took = 1 + rng.below(READS);
        let (marker_at, six_at) = if broken == Broken::SixFirst {
            (t + took, t)
        } else {
            (t, t + took)
        };
        let marker = if watch.reads_marker() {
            if rng.chance(5) {
                Err(())
            } else {
                Ok(bucket.marker(marker_at))
            }
        } else {
            Ok(None)
        };
        let due = watch.full_read_due(t, marker.as_ref().map(Option::as_deref).map_err(|&()| ()));
        let fallback_ignored = broken == Broken::NoFallback
            && watch.in_force()
            && marker
                .as_ref()
                .is_ok_and(|m| !watch.full_read_due(0, Ok(m.as_deref())));
        if due && !fallback_ignored {
            views.push((six_at, bucket.object(six_at)));
            watch.full_read(t, marker.ok().filter(|_| watch.reads_marker()));
        }
        t += PERIOD + rng.below(JITTER);
    }
    views
}

/// The first violated bound, if any: (write, its deadline, when seen).
fn check(bucket: &Bucket, views: &Views) -> Option<(usize, u64, Option<u64>)> {
    // The last check before a deadline may start up to a period and its
    // jitter after it, and its full read the reads' time after that.
    let slack = PERIOD + JITTER + READS + 2;
    for (i, w) in bucket.writes.iter().enumerate() {
        let index = i + 1;
        let fallback = w.at + FALLBACK_MS + slack;
        let deadline = if w.old && bucket.finalized.is_none_or(|f| w.at < f) {
            w.at + slack
        } else {
            let marked = bucket.markers.iter().find(|&&m| m >= w.at);
            marked.map_or(fallback, |m| (m + slack).min(fallback))
        };
        if deadline > END - slack {
            continue;
        }
        let seen = views
            .iter()
            .find(|(at, newest)| *at >= w.at && *newest >= index)
            .map(|(at, _)| *at);
        if seen.is_none_or(|s| s > deadline) {
            return Some((index, deadline, seen));
        }
    }
    None
}

#[test]
fn every_write_is_seen_within_its_bound_with_the_marker_lost_or_late() {
    let mut writes = 0;
    let mut old = 0;
    let mut lost = 0;
    for seed in 0..seeds() {
        let mut rng = Rng::new(seed);
        let bucket = scenario(&mut rng);
        let views = run(&mut rng, &bucket, Broken::None);
        if let Some((w, deadline, seen)) = check(&bucket, &views) {
            panic!(
                "seed {seed}: write {w} ({:?}) not seen by {deadline} (seen {seen:?}); \
                 finalized {:?}",
                bucket.writes[w - 1],
                bucket.finalized
            );
        }
        writes += bucket.writes.len();
        old += bucket.writes.iter().filter(|w| w.old).count();
        lost += bucket
            .writes
            .iter()
            .filter(|w| !w.old && w.marker.is_none())
            .count();
    }
    assert!(
        writes > 100 && old > 10 && lost > 10,
        "vacuous: {writes} writes, {old} of 0.16, {lost} lost markers"
    );
}

/// At rest, once on the marker, a node reads the six only every minute:
/// what the change saves.
#[test]
fn at_rest_on_the_marker_the_six_are_read_once_a_minute() {
    let bucket = Bucket {
        writes: Vec::new(),
        markers: Vec::new(),
        finalized: Some(0),
    };
    let mut watch = ChangeWatch::new();
    let mut reads = 0;
    let mut t = 0;
    while t < 600_000 {
        if watch.floor_due(t) {
            watch.floor_read(t, Some(Some(bucket.floor(t))));
        }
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
    for broken in [
        Broken::SixFirst,
        Broken::NoFallback,
        Broken::IgnoreFloor,
        Broken::NoReadAtTheFloor,
    ] {
        let caught = (0..seeds).any(|seed| {
            let mut rng = Rng::new(seed);
            let bucket = scenario(&mut rng);
            let views = run(&mut rng, &bucket, broken);
            check(&bucket, &views).is_some()
        });
        assert!(caught, "{broken:?} was not caught in {seeds} seeds");
    }
}
