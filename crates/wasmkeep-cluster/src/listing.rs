//! How the listing of an actor's long history is made side by side (ADR 0007,
//! amendment of 2026-12-28).
//!
//! A bucket lists 1,000 keys a page, one page after another. An actor that writes much
//! has ten pages for an hour of history, and a restore waited for each. The keys come in
//! order, the snapshots first, then the segments by transaction, one at least for each
//! transaction that is kept. So the first page shows the newest snapshot, which is near
//! the end, and where the segments begin: what lies between can be cut into ranges that
//! fit a page each, and asked for at once.
//!
//! **Every key is still asked for.** The ranges meet: each begins where the one before
//! ends, the first right after the first page, and the last has no end. What a restore
//! starts from is not decided here. Listing only from the newest snapshot on would ask
//! for less, and miss the history: a snapshot of an owner that lost its lease can lie
//! above the transactions of the owners after it.
//!
//! Pure functions of names, driven by the server and by the simulation.

/// The keys a bucket lists in one page.
pub const PAGE: usize = 1_000;

/// Transactions in one range: under [`PAGE`], so that the page also shows a key past the
/// range and no second one is asked for, with room for a transaction that two owners
/// wrote.
pub const STEP: u64 = 900;

/// Most ranges of one listing. A longer history has longer ranges, of several pages.
pub const MOST: u64 = 64;

/// A part of a listing: the keys after `after`, which is none of them, up to and with
/// `until`, if it ends, where the next one begins. Relative to the actor's prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Range {
    pub after: String,
    pub until: Option<String>,
}

impl Range {
    /// Whether `key`, listed for this range, is past its end: the range is whole.
    pub fn is_past(&self, key: &str) -> bool {
        self.until.as_deref().is_some_and(|until| key > until)
    }
}

/// Where the segments of transaction `txid` begin, in the order of the keys: after every
/// key of the one before, and no key itself.
fn from(txid: u64) -> String {
    format!("wal/{txid:016x}")
}

/// The transaction of a segment's or a snapshot's key.
fn txid(key: &str) -> Option<u64> {
    let (_, name) = key.split_once('/')?;
    let digits = name.get(..16)?;
    let lower = digits
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    lower
        .then(|| u64::from_str_radix(digits, 16).ok())
        .flatten()
}

/// How the keys after the first page are asked for, given that page (`first`, in the
/// order listed): the ranges, or `None` to go on page after page, for what is left is
/// short, or the page does not tell how long it is, or the bucket does not list in order.
///
/// `step` and `most` are [`STEP`] and [`MOST`].
pub fn rest(first: &[&str], step: u64, most: u64) -> Option<Vec<Range>> {
    if !first.is_sorted_by(|a, b| a < b) {
        return None;
    }
    let last = first.last()?;
    // Only then every snapshot is on the page.
    let begins = txid(last.strip_prefix("wal/").map(|_| last)?)?;
    let snapshots = first.iter().filter(|key| key.starts_with("snapshot/"));
    let newest = snapshots.filter_map(|key| txid(key)).max()?;
    let left = newest.checked_sub(begins)?;
    if left <= step {
        return None;
    }
    let ranges = left.div_ceil(step.max(1)).min(most.max(1));
    let width = left.div_ceil(ranges);
    let bound = |i: u64| {
        from(
            begins
                .saturating_add(1)
                .saturating_add(width.saturating_mul(i)),
        )
    };
    let range = |i: u64| Range {
        after: if i == 0 { (*last).to_owned() } else { bound(i) },
        until: (i + 1 < ranges).then(|| bound(i + 1)),
    };
    Some((0..ranges).map(range).collect())
}

/// From where on the history is worth reading before it is known who takes the actor:
/// after the snapshot that a restore most likely starts from, given every snapshot's key.
/// A guess, which nothing may be decided by. `None`: from the beginning.
pub fn likely_start(snapshots: &[&str]) -> Option<String> {
    let listing = crate::replication::Listing::from_keys(snapshots.iter().copied());
    let newest = listing
        .snapshots
        .iter()
        .max_by_key(|id| (id.generation, id.txid))?;
    // The segment at the snapshot itself too: the plan names its head by segments.
    Some(from(newest.txid))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn wal(txid: u64, generation: u64) -> String {
        format!("wal/{txid:016x}-{generation:016x}-{generation:016x}.ltx")
    }
    fn snapshot(txid: u64, generation: u64) -> String {
        format!("snapshot/{txid:016x}-{generation:016x}.ltx")
    }
    fn refs(keys: &[String]) -> Vec<&str> {
        keys.iter().map(String::as_str).collect()
    }

    /// Every key of `all` is in the first page or in exactly one range, whatever it is.
    fn whole(all: &[String], page: usize, step: u64, most: u64) -> usize {
        let (first, left) = all.split_at(page.min(all.len()));
        let Some(ranges) = rest(&refs(first), step, most) else {
            return 0;
        };
        for key in left {
            let has = |r: &&Range| *key > r.after && !r.is_past(key);
            assert_eq!(ranges.iter().filter(has).count(), 1, "{key} in {ranges:?}");
        }
        for key in first {
            assert!(ranges.iter().all(|r| *key <= r.after), "{key} twice");
        }
        assert_eq!(ranges.last().unwrap().until, None, "no end");
        ranges.len()
    }

    #[test]
    fn the_ranges_meet_and_have_every_key() {
        let mut all: Vec<String> = (1..=152).map(|n| snapshot(n * 64, 1)).collect();
        all.extend((60..=9_760).map(|txid| wal(txid, 1)));
        // Two owners at one transaction, a segment above the newest snapshot, and keys
        // that are neither.
        all.extend([
            wal(700, 2),
            wal(9_800, 3),
            "wal/odd".into(),
            "wal/~".into(),
            "zz".into(),
        ]);
        all.sort();
        // And one just where a range ends and the next begins: past the first page, so the
        // bounds stay.
        let ranges = rest(&refs(&all[..PAGE]), STEP, MOST).unwrap();
        all.push(ranges[3].after.clone());
        all.sort();
        let ranges = whole(&all, PAGE, STEP, MOST);
        assert_eq!(ranges, 10);
        // Each fits a page, with a key past its end.
        let first = &all[..PAGE];
        for r in rest(&refs(first), STEP, MOST).unwrap() {
            let keys = all.iter().filter(|k| **k > r.after && !r.is_past(k));
            assert!(keys.count() < PAGE);
        }
        // More than the most: wider ranges, and still every key.
        assert_eq!(whole(&all, PAGE, STEP, 3), 3);
        assert!(whole(&all, 200, 7, u64::MAX) > 1_000);
    }

    #[test]
    fn a_short_rest_an_unknown_one_and_a_bucket_without_order_go_on_page_by_page() {
        let short: Vec<String> = [snapshot(1_900, 1)]
            .into_iter()
            .chain((1..=999).map(|txid| wal(txid, 1)))
            .collect();
        assert_eq!(rest(&refs(&short), STEP + 1, MOST), None);
        assert!(rest(&refs(&short), STEP, MOST).is_some());
        let none: Vec<String> = (1..=1_000).map(|txid| wal(txid, 1)).collect();
        assert_eq!(rest(&refs(&none), STEP, MOST), None, "no snapshot");
        let snapshots: Vec<String> = (1..=1_000).map(|txid| snapshot(txid, 1)).collect();
        assert_eq!(rest(&refs(&snapshots), STEP, MOST), None, "not all of them");
        let mut mixed = short.clone();
        mixed.swap(3, 4);
        assert_eq!(rest(&refs(&mixed), STEP, MOST), None);
        assert_eq!(rest(&[], STEP, MOST), None);
        let odd = [snapshot(9_000, 1), "wal/odd".to_owned()];
        assert_eq!(rest(&refs(&odd), STEP, MOST), None);
    }

    #[test]
    fn the_guess_is_the_newest_owners_newest_snapshot() {
        let keys = [snapshot(130, 1), snapshot(64, 2), snapshot(100, 2)];
        let from = likely_start(&refs(&keys)).unwrap();
        assert!(wal(100, 2) > from && wal(99, 2) < from);
        assert_eq!(likely_start(&[]), None);
    }
}
