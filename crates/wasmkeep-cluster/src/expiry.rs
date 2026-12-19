//! Idle expiry ([ADR 0028](../../../docs/adr/0028-actors-that-end.md),
//! section 4): how long a class's actors may stay idle, and which actors
//! one pass of the collecting node expires.
//!
//! An actor's ownership record is written when it is acquired and when it
//! hibernates (the release). A record that names nobody and was last
//! modified more than the class's limit ago is an actor idle at least that
//! long, so a listing of `owners/<class>/` (keys, last-modified times and
//! versions, no bodies) gives the candidates, and a part of `alarms/`
//! ([`ALARM_PAGES_PER_PASS`]) actors with an alarm, which are left alone;
//! the expiry job checks the others' databases. A pass lists a window of
//! the class from a cursor that survives passes ([`next_cursor`]), so its
//! cost does not grow with the records the class holds (ADR 0054, section
//! 6). The listing cannot tell
//! a released record from a held one: the expiry's own acquisition
//! ([`crate::node_lease::Owners::acquire_unchanged`]) reads the record and
//! takes it only if it names nobody and is still the version listed.
//!
//! Pure functions of strings and numbers, so the simulation in `sim/` makes
//! the same decisions as the server.

use std::collections::BTreeSet;

/// The shortest limit a class may have: one hour.
pub const MIN_IDLE_SECS: u64 = 60 * 60;

/// The longest limit: about 100 years, so that milliseconds never overflow.
pub const MAX_IDLE_SECS: u64 = 100 * 365 * 24 * 60 * 60;

/// How often the collecting node runs a pass (ms).
pub const PASS_EVERY_MS: u64 = 10 * 60 * 1000;

/// Expiries started per pass, at most (ADR 0054, section 6).
pub const MAX_PER_PASS: usize = 1_000;

/// Pages of `owners/<class>/` a pass lists per class, at most, from the
/// class's cursor ([`next_cursor`]): ten pages of
/// [`PAGE`](crate::store::PAGE) keys, so a whole class takes its records
/// over 10,000 passes (#479).
pub const PAGES_PER_PASS: usize = 10;

/// Pages of the alarm index a pass lists, at most, from where the
/// previous pass stopped, wrapping at the index's end (#479, #473): ten
/// pages of [`PAGE`](crate::store::PAGE) entries, so a pass's listing and
/// memory do not grow with the pending alarms. The index is keyed by due
/// time first, so neither one actor's entry nor one class's can be listed
/// alone. What a pass reads only spares jobs: an actor whose entry it did
/// not read is still kept by its job's check of the restored database.
pub const ALARM_PAGES_PER_PASS: usize = 10;

/// Visits a pass starts before it looks at the clock again: it starts no
/// more once its period has passed.
pub const VISITS_PER_ROUND: usize = 100;

/// Expiries running at once on the collecting node.
pub const PARALLEL: usize = 4;

/// Visits per pass that found an actor already deleted, at most (#521):
/// they have a cap of their own and do not consume [`MAX_PER_PASS`].
pub const MAX_DELETED_PER_PASS: usize = 1_000;

/// Visits per pass that kept an actor for an alarm in its database, at
/// most (#702): they have a cap of their own and do not consume
/// [`MAX_PER_PASS`].
pub const MAX_ALARMED_PER_PASS: usize = 1_000;

/// What one pass may still start (#521). A visit that found the actor
/// already deleted (the expiry's `Kept("deleted")`) spends `deleted`; one
/// that kept it for an alarm in its database (`Kept("alarm")`) spends
/// `alarmed` (#702); any other visit, an expiry or a record kept for
/// another reason, spends `expiries`. Deleted records keep their old idle
/// origin and sort first, and a collector that restarted remembers
/// neither kind, so without caps of their own it would spend pass after
/// pass on them before reaching a live actor. Which kind
/// a candidate is shows only once it is visited, so a pass takes its
/// candidates in rounds of [`Self::round`], as many as every cap still
/// allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    /// Expiries and other visits left.
    pub expiries: usize,
    /// Visits to deleted actors left.
    pub deleted: usize,
    /// Visits that kept an actor for an alarm left.
    pub alarmed: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            expiries: MAX_PER_PASS,
            deleted: MAX_DELETED_PER_PASS,
            alarmed: MAX_ALARMED_PER_PASS,
        }
    }
}

impl Budget {
    /// Candidates the next round may take: each may turn out any kind, so
    /// no more than every cap still allows. 0: the pass is done.
    #[must_use]
    pub fn round(&self) -> usize {
        self.expiries.min(self.deleted).min(self.alarmed)
    }

    /// A round's visits: `deleted` found the actor already deleted,
    /// `alarmed` kept it for an alarm, `other` anything else.
    pub fn spend(&mut self, deleted: usize, alarmed: usize, other: usize) {
        self.deleted = self.deleted.saturating_sub(deleted);
        self.alarmed = self.alarmed.saturating_sub(alarmed);
        self.expiries = self.expiries.saturating_sub(other);
    }
}

/// Parses a limit: a whole number and a unit, `s`, `m`, `h` or `d`
/// (`"7d"`, `"36h"`, `"90m"`, `"3600s"`), at least [`MIN_IDLE_SECS`] and
/// at most [`MAX_IDLE_SECS`]. In seconds.
///
/// # Errors
/// Why it is not a limit, for the operator.
pub fn parse_idle(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("{text:?}: give a unit (s, m, h or d), as in 7d"))?;
    let (number, unit) = text.split_at(split);
    let per = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        _ => {
            return Err(format!(
                "{text:?}: a whole number and one unit, s, m, h or d, as in 7d"
            ));
        }
    };
    let n: u64 = number
        .parse()
        .map_err(|_| format!("{text:?}: a whole number and one unit, as in 7d"))?;
    let secs = n.saturating_mul(per);
    if secs < MIN_IDLE_SECS {
        return Err(format!("{text:?}: the shortest limit is one hour (1h)"));
    }
    if secs > MAX_IDLE_SECS {
        return Err(format!("{text:?}: the longest limit is 36500d"));
    }
    Ok(secs)
}

/// A limit in the largest unit that divides it exactly (`604800` gives
/// `7d`); [`parse_idle`] reads it back.
#[must_use]
pub fn format_idle(secs: u64) -> String {
    for (per, unit) in [(24 * 60 * 60, "d"), (60 * 60, "h"), (60, "m")] {
        if secs.is_multiple_of(per) {
            return format!("{}{unit}", secs / per);
        }
    }
    format!("{secs}s")
}

/// One ownership record, as a listing of `owners/<class>/` shows it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Listed {
    /// The key after `owners/<class>/`: the actor's name, encoded as the
    /// record's key encodes it.
    pub name: String,
    /// When it was last written, by the bucket's clock (ms).
    pub modified_ms: u64,
    /// Its version as listed (the `ETag`), which the expiry's acquisition
    /// must find unchanged; empty if the listing gave none, and then the
    /// record is never expired.
    pub version: String,
    /// The idle origin a version 2 record carries (`idle-since`, ADR
    /// 0035), read separately: earlier than `modified_ms` when refused
    /// cycles rewrote the record without activity. `None`: the record's
    /// last-modified time is its idle origin.
    pub idle_since_ms: Option<u64>,
}

impl Listed {
    /// Since when the actor has been idle.
    pub fn idle_origin_ms(&self) -> u64 {
        self.idle_since_ms
            .map_or(self.modified_ms, |since| since.min(self.modified_ms))
    }
}

/// The records of one listing an expiry pass acts on: last written more
/// than `idle_ms` before `now_ms`, with a version, not among `alarmed`
/// (names with an entry in the alarm index, encoded as record keys are),
/// and not `skip`ped (records this node knows to be held, or that an
/// earlier pass found changed). In the listing's order.
pub fn due(
    listed: Vec<Listed>,
    alarmed: &BTreeSet<String>,
    skip: impl Fn(&Listed) -> bool,
    now_ms: u64,
    idle_ms: u64,
) -> Vec<Listed> {
    listed
        .into_iter()
        .filter(|l| {
            now_ms.saturating_sub(l.idle_origin_ms()) > idle_ms
                && !l.version.is_empty()
                && !alarmed.contains(&l.name)
                && !skip(l)
        })
        .collect()
}

/// [`due`], oldest first, at most `max`.
pub fn candidates(
    listed: Vec<Listed>,
    alarmed: &BTreeSet<String>,
    skip: impl Fn(&Listed) -> bool,
    now_ms: u64,
    idle_ms: u64,
    max: usize,
) -> Vec<Listed> {
    let mut out = due(listed, alarmed, skip, now_ms, idle_ms);
    out.sort_by(|a, b| (a.idle_origin_ms(), &a.name).cmp(&(b.idle_origin_ms(), &b.name)));
    out.truncate(max);
    out
}

/// Listings a fresh start makes, at most ([`fresh_start`]): one key each.
pub const FRESH_START_LISTINGS: usize = 48;

/// Sorts after the record segments that start with what precedes it, in
/// the store's order: a segment is spelled with `%`, `-`, `.`, digits,
/// `_`, lowercase letters and `~`, and the store escapes `%` and `~`
/// (as `%25`, `%7E`), so `z` is the highest byte a stored segment has.
/// A segment with more `z`s in a row there is listed again for the same
/// byte: the walk then steps past that segment (#702).
const PAST: &str = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";

/// Where a class's passes begin on a fresh collector (#599): a point
/// drawn among the records of the class instead of its first key, so that
/// collectors that restart (or change) more often than a full cycle of the
/// class still spread their passes over all of it, and do not list its
/// first windows again and again. The cursor between passes stays in
/// memory, as before; this only chooses where a fresh one starts.
///
/// A random walk down the keys present: at each level the bytes that
/// records have there are listed (`first_after(after)`: the first record
/// segment after `after`, `""` for the class's first, or `None`; one
/// listing per byte, and one to find the last), and one of them is drawn
/// (`draw`), so names that share a prefix (`user-`) are walked through it
/// instead of landing before or after all of them. The listings spent
/// ([`FRESH_START_LISTINGS`]) end the walk. The point is a cursor: the
/// first pass lists after it, and a pass that reaches the class's end
/// wraps to its start, as before. `Ok(None)` (the first record, as
/// before) for an empty class.
///
/// # Errors
/// A listing failed: the caller draws again later rather than keep the
/// first record as the class's start (#702).
pub async fn fresh_start<E, Fut>(
    first_after: impl Fn(String) -> Fut,
    mut draw: impl FnMut() -> u64,
) -> Result<Option<String>, E>
where
    Fut: std::future::Future<Output = Result<Option<String>, E>>,
{
    let mut walk = String::new();
    let mut listings = 0;
    while listings < FRESH_START_LISTINGS {
        // The bytes records have right after `walk`.
        let mut bytes: Vec<char> = Vec::new();
        let mut after = walk.clone();
        while listings < FRESH_START_LISTINGS {
            listings += 1;
            // Past the subtree: every byte is listed. (A key after `walk`
            // that starts with it is longer than it.)
            let Some(key) = first_after(after)
                .await?
                .filter(|k| k.starts_with(&walk) && k.len() > walk.len())
            else {
                break;
            };
            let Some(next) = key[walk.len()..].chars().next() else {
                break;
            };
            if bytes.contains(&next) {
                // A segment past the sentinel: counted once, stepped past.
                after = key;
                continue;
            }
            bytes.push(next);
            after = format!("{walk}{next}{PAST}");
        }
        let Some(&next) = u64::try_from(bytes.len())
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| bytes.get(usize::try_from(draw() % n).ok()?))
        else {
            break;
        };
        walk.push(next);
    }
    Ok((!walk.is_empty()).then_some(walk))
}

/// Where a class's next pass starts listing, after a pass over a window
/// of its records (ADR 0054, section 6; #479). The pass lists at most
/// [`PAGES_PER_PASS`] pages from the class's cursor and visits the due
/// records of that window in the listing's order. `listed_to`: the last
/// key the window listed, `None` if the listing reached the class's end.
/// `visited`: the last record the pass visited. `cut`: the pass stopped
/// with due records of the window not visited (its budget spent, its
/// period over).
///
/// Cut, the next pass lists again from just after the last record visited
/// (or from where this one began, if it visited none), so no due record
/// waits a whole cycle for the budget; otherwise from after the window, or
/// from the class's first record once the window reached its end. The
/// cursor only moves forward within a cycle: a pass that visits a record
/// moves it past that record.
#[must_use]
pub fn next_cursor(
    from: Option<String>,
    listed_to: Option<String>,
    visited: Option<String>,
    cut: bool,
) -> Option<String> {
    if cut { visited.or(from) } else { listed_to }
}

/// Whether node `me` is the one that collects: the lowest id among the
/// `live` nodes that may collect (serving the app, not draining, announcing
/// the capability word `ends`), itself included.
pub fn collects<'a>(me: &str, live: impl IntoIterator<Item = &'a str>) -> bool {
    live.into_iter().all(|other| other >= me)
}

/// The version part to compare of an `ETag`: without the quotes and the
/// weak marker some stores add, so a listing's and a read's agree.
#[must_use]
pub fn etag(raw: &str) -> &str {
    raw.trim().trim_start_matches("W/").trim_matches('"')
}

/// Whether a restored database is a delete's own empty one, nothing
/// written since: its `replaced` meta is the delete's label,
/// `delete <txid> <ms> <generation>` (ADR 0028), and the reset that label
/// names is the head the database was restored at. An expiry finding one
/// has nothing left to delete.
#[must_use]
pub fn deleted_at_head(replaced: Option<&str>, head: crate::replication::SegmentId) -> bool {
    delete_position(replaced) == Some(head)
}

/// The reset named by a well-formed delete label, before any later writes.
#[must_use]
pub fn delete_position(replaced: Option<&str>) -> Option<crate::replication::SegmentId> {
    let mut fields = replaced?.strip_prefix("delete ")?.split_whitespace();
    let txid = fields.next()?.parse().ok()?;
    fields.next()?.parse::<u64>().ok()?;
    let generation = fields.next()?.parse().ok()?;
    fields
        .next()
        .is_none()
        .then_some(crate::replication::SegmentId { generation, txid })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::BucketError;

    /// #599: a fresh collector's first pass of a class starts at a point
    /// drawn among its records, not at its first key, even when every name
    /// shares a prefix, and in the store's own order (it escapes `%` and
    /// `~`): over many restarts the starts cover the class.
    #[tokio::test]
    async fn a_fresh_cursor_starts_anywhere_in_the_class() {
        use crate::store::Store as _;
        let bucket = crate::object_store::ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "",
        );
        let folder = "state/acme/shop/owners/c/";
        // Names that share a prefix, then a hex id; a few escaped ones and
        // a few shortened with a hash (`~`) besides.
        let names: Vec<String> = (0..8_000_u64)
            .map(|i| format!("user-{:016x}", i.wrapping_mul(0x9e37_79b9_7f4a_7c15)))
            .chain((0..50).map(|i| format!("%52oom{i}")))
            .chain((0..50).map(|i| format!("{}~{i:032x}", "l".repeat(167))))
            .collect();
        for name in &names {
            bucket
                .put(&format!("{folder}{name}"), Vec::new())
                .await
                .unwrap();
        }
        // The class as the store lists it.
        let mut listed = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = bucket
                .list_page(folder, after.as_deref(), crate::store::PAGE)
                .await
                .unwrap();
            listed.extend(
                page.objects
                    .iter()
                    .map(|m| m.key.strip_prefix(folder).unwrap().to_owned()),
            );
            match page.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        assert_eq!(listed.len(), names.len());
        let first_after = |after: String| {
            let bucket = &bucket;
            async move {
                let from = (!after.is_empty()).then(|| format!("{folder}{after}"));
                let page = bucket.list_page(folder, from.as_deref(), 1).await?;
                Ok::<_, BucketError>(
                    page.objects
                        .into_iter()
                        .next()
                        .map(|m| m.key.strip_prefix(folder).unwrap().to_owned()),
                )
            }
        };
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut draw = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut quarters = [0_usize; 4];
        let draws = 200;
        for _ in 0..draws {
            let start = fresh_start(first_after, &mut draw).await.unwrap();
            // Where the first pass's listing begins.
            let from = start.map(|s| format!("{folder}{s}"));
            let page = bucket.list_page(folder, from.as_deref(), 1).await.unwrap();
            let at = page.objects.first().map_or(0, |m| {
                let name = m.key.strip_prefix(folder).unwrap();
                listed.iter().position(|l| l == name).unwrap()
            });
            quarters[(at * 4 / listed.len()).min(3)] += 1;
        }
        // Each quarter of the class is a first pass's start on some
        // restarts (an even spread gives fifty each).
        for (q, n) in quarters.iter().enumerate() {
            assert!(*n >= draws / 20, "quarter {q}: {quarters:?}");
        }
        // An empty class: from the start, drawn for good.
        assert_eq!(
            fresh_start(|_: String| async { Ok::<_, ()>(None) }, &mut draw).await,
            Ok(None)
        );
    }

    /// #702, item 8: a listing that fails is an error, not an empty class,
    /// so the pass draws again next time instead of keeping the first
    /// record as the class's start for good.
    #[tokio::test]
    async fn a_failed_walk_is_told_from_an_empty_class() {
        let mut draw = || 7_u64;
        assert_eq!(
            fresh_start(
                |_: String| async { Err::<Option<String>, _>("no answer") },
                &mut draw
            )
            .await,
            Err("no answer")
        );
        // One failure after the walk began: still an error.
        let calls = std::cell::Cell::new(0);
        let calls = &calls;
        let got = fresh_start(
            |_: String| async move {
                calls.set(calls.get() + 1);
                if calls.get() > 2 {
                    Err("no answer")
                } else {
                    Ok(Some("abc".to_owned()))
                }
            },
            &mut draw,
        )
        .await;
        assert_eq!(got, Err("no answer"));
    }

    /// #702, item 9: a record with more `z`s in a row than the sentinel is
    /// listed again for the same byte; the walk counts that byte once and
    /// steps past the record, so the bytes after it (`c`) are still
    /// drawn, and the listings are not all spent on one byte.
    #[tokio::test]
    async fn a_run_of_z_does_not_spend_the_walk() {
        let keys = [
            "a".to_owned(),
            format!("b{}", "z".repeat(40)),
            "c".to_owned(),
        ];
        let listings = std::cell::Cell::new(0);
        let listings = &listings;
        let keys = &keys;
        let first_after = |after: String| async move {
            listings.set(listings.get() + 1);
            Ok::<_, ()>(keys.iter().find(|k| k.as_str() > after.as_str()).cloned())
        };
        // The third byte of the first level, then nothing below `c`.
        let start = fresh_start(first_after, || 2).await;
        assert_eq!(start, Ok(Some("c".to_owned())));
        assert!(listings.get() <= 6, "{} listings", listings.get());
    }

    #[test]
    fn a_delete_at_the_head_is_told_from_anything_written_since() {
        use crate::replication::SegmentId;
        let head = SegmentId {
            generation: 4,
            txid: 9,
        };
        assert!(deleted_at_head(Some("delete 9 1700000000000 4"), head));
        for other in [
            None,
            Some(""),
            Some("restore 9 1700000000000 4"),
            // Written since the delete: the head moved on.
            Some("delete 8 1700000000000 4"),
            Some("delete 9 1700000000000 3"),
            // Not the label a delete writes.
            Some("delete 9 1700000000000"),
            Some("delete 9 x 4"),
            Some("delete 9 1700000000000 4 5"),
        ] {
            assert!(!deleted_at_head(other, head), "{other:?}");
        }
    }

    #[test]
    fn limits_parse_with_one_unit_and_a_floor_of_an_hour() {
        assert_eq!(parse_idle("7d"), Ok(7 * 86_400));
        assert_eq!(parse_idle("36h"), Ok(36 * 3_600));
        assert_eq!(parse_idle("90m"), Ok(5_400));
        assert_eq!(parse_idle("3600s"), Ok(3_600));
        assert_eq!(parse_idle(" 1h "), Ok(3_600));
        for bad in [
            "",
            "7",
            "d",
            "7w",
            "1.5h",
            "-1h",
            "59m",
            "3599s",
            "0d",
            "7 d",
            "7dd",
            "36501d",
            "99999999999999999999d",
        ] {
            assert!(parse_idle(bad).is_err(), "{bad:?}");
        }
        for secs in [3_600, 5_400, 86_400, 7 * 86_400, 3_601] {
            assert_eq!(parse_idle(&format_idle(secs)), Ok(secs));
        }
        assert_eq!(format_idle(7 * 86_400), "7d");
        assert_eq!(format_idle(3_601), "3601s");
    }

    fn listed(name: &str, modified_ms: u64, version: &str) -> Listed {
        Listed {
            name: name.into(),
            modified_ms,
            version: version.into(),
            idle_since_ms: None,
        }
    }

    #[test]
    fn candidates_are_old_records_without_an_alarm_oldest_first() {
        let all = vec![
            listed("fresh", 9_500, "v1"),
            listed("old", 2_000, "v2"),
            listed("older", 1_000, "v3"),
            listed("alarmed", 1_000, "v4"),
            listed("unversioned", 1_000, ""),
            listed("skipped", 1_000, "v6"),
            listed("edge", 9_000, "v7"),
        ];
        let alarmed = BTreeSet::from(["alarmed".to_owned()]);
        let got = candidates(
            all.clone(),
            &alarmed,
            |l| l.name == "skipped",
            10_000,
            1_000,
            10,
        );
        let names: Vec<&str> = got.iter().map(|l| l.name.as_str()).collect();
        // Exactly the limit is not past it.
        assert_eq!(names, ["older", "old"]);
        let got = candidates(all, &alarmed, |_| false, 10_000, 1_000, 1);
        assert_eq!(got.len(), 1);
    }

    /// ADR 0035 S3: a record rewritten by refused cycles keeps its idle
    /// origin in `idle-since`; it is a candidate by that, not by the
    /// rewrite's time.
    #[test]
    fn a_carried_idle_origin_makes_a_candidate() {
        let mut refused = listed("refused", 9_900, "v1");
        refused.idle_since_ms = Some(1_000);
        let got = candidates(
            vec![refused],
            &BTreeSet::new(),
            |_| false,
            10_000,
            1_000,
            10,
        );
        assert_eq!(got.len(), 1);
    }

    /// #521: a restarted collector meets 999 deleted records ahead of a
    /// live actor. Rounds of the budget reach the live actor in the same
    /// pass, and neither cap is ever exceeded.
    #[test]
    fn visits_to_deleted_actors_do_not_spend_the_expiry_budget() {
        let deleted: BTreeSet<String> = (1..MAX_DELETED_PER_PASS)
            .map(|i| format!("gone{i:04}"))
            .collect();
        let mut all: Vec<Listed> = deleted
            .iter()
            .enumerate()
            .map(|(i, n)| listed(n, 1_000 + i as u64, "v"))
            .collect();
        all.push(listed("live", 5_000, "v"));
        let mut budget = Budget::default();
        let mut visited: BTreeSet<String> = BTreeSet::new();
        let (mut expired, mut visits_deleted) = (Vec::new(), 0);
        loop {
            let round = budget.round();
            if round == 0 {
                break;
            }
            let chosen = candidates(
                all.clone(),
                &BTreeSet::new(),
                |l| visited.contains(&l.name),
                10_000,
                1_000,
                round,
            );
            if chosen.is_empty() {
                break;
            }
            let found = chosen.iter().filter(|l| deleted.contains(&l.name)).count();
            visits_deleted += found;
            for l in &chosen {
                if !deleted.contains(&l.name) {
                    expired.push(l.name.clone());
                }
                visited.insert(l.name.clone());
            }
            budget.spend(found, 0, chosen.len() - found);
        }
        assert_eq!(expired, ["live"]);
        assert_eq!(visits_deleted, MAX_DELETED_PER_PASS - 1);
        // One more deleted record than the cap: the live actor waits for
        // the next pass, and the cap holds.
        let mut budget = Budget {
            deleted: 3,
            ..Budget::default()
        };
        assert_eq!(budget.round(), 3);
        budget.spend(3, 0, 0);
        assert_eq!(budget.round(), 0);
        // Other visits spend only the expiries.
        let mut budget = Budget::default();
        budget.spend(0, 0, MAX_PER_PASS - 1);
        assert_eq!(budget.round(), 1);
        assert_eq!(budget.deleted, MAX_DELETED_PER_PASS);
    }

    /// #702, item 7: a collector that restarted (its memory of records
    /// kept for an alarm gone) meets them again. Visits that keep an
    /// actor for its alarm have a cap of their own, as visits to deleted
    /// actors do: they never spend the expiries, so a live actor behind
    /// them is still reached in the same pass, and neither cap is ever
    /// exceeded.
    #[test]
    fn visits_kept_for_an_alarm_do_not_spend_the_expiry_budget() {
        let alarmed: BTreeSet<String> = (1..MAX_ALARMED_PER_PASS)
            .map(|i| format!("alarm{i:04}"))
            .collect();
        let mut all: Vec<Listed> = alarmed
            .iter()
            .enumerate()
            .map(|(i, n)| listed(n, 1_000 + i as u64, "v"))
            .collect();
        all.push(listed("live", 5_000, "v"));
        let mut budget = Budget::default();
        let mut visited: BTreeSet<String> = BTreeSet::new();
        let (mut expired, mut kept) = (Vec::new(), 0);
        loop {
            let round = budget.round();
            if round == 0 {
                break;
            }
            let chosen = candidates(
                all.clone(),
                &BTreeSet::new(),
                |l| visited.contains(&l.name),
                10_000,
                1_000,
                round,
            );
            if chosen.is_empty() {
                break;
            }
            let found = chosen.iter().filter(|l| alarmed.contains(&l.name)).count();
            kept += found;
            for l in &chosen {
                if !alarmed.contains(&l.name) {
                    expired.push(l.name.clone());
                }
                visited.insert(l.name.clone());
            }
            budget.spend(0, found, chosen.len() - found);
        }
        assert_eq!(expired, ["live"]);
        assert_eq!(kept, MAX_ALARMED_PER_PASS - 1);
        assert_eq!(budget.expiries, MAX_PER_PASS - 1);
        // Spent, the alarm cap ends the pass; it never spends the others.
        let mut budget = Budget::default();
        budget.spend(0, MAX_ALARMED_PER_PASS, 0);
        assert_eq!(budget.round(), 0);
        assert_eq!(
            (budget.expiries, budget.deleted),
            (MAX_PER_PASS, MAX_DELETED_PER_PASS)
        );
    }

    /// #479: passes over windows of a class, with a budget smaller than
    /// what is due, visit every due record once per cycle, in key order,
    /// the cursor only moving forward; a window not cut moves past
    /// itself, and the class's end wraps to its start.
    #[test]
    fn windows_with_a_cursor_visit_every_due_record() {
        let names: Vec<String> = (0..25).map(|i| format!("r{i:02}")).collect();
        let all: Vec<Listed> = names
            .iter()
            .map(|n| {
                // Some records are young.
                let at = if n.ends_with('1') { 9_500 } else { 1_000 };
                listed(n, at, "v")
            })
            .collect();
        let want: Vec<String> = due(all.clone(), &BTreeSet::new(), |_| false, 10_000, 1_000)
            .into_iter()
            .map(|l| l.name)
            .collect();
        assert!(want.len() < all.len());
        let (window, budget) = (7, 3);
        let mut cursor: Option<String> = None;
        let mut visited: Vec<String> = Vec::new();
        for _ in 0..40 {
            let from = cursor.clone();
            let page: Vec<Listed> = all
                .iter()
                .filter(|l| from.as_ref().is_none_or(|c| &l.name > c))
                .take(window + 1)
                .cloned()
                .collect();
            let listed_to = (page.len() > window).then(|| page[window - 1].name.clone());
            let page: Vec<Listed> = page.into_iter().take(window).collect();
            let due_here = due(page, &BTreeSet::new(), |_| false, 10_000, 1_000);
            let chosen: Vec<String> = due_here
                .iter()
                .take(budget)
                .map(|l| l.name.clone())
                .collect();
            let cut = due_here.len() > chosen.len();
            visited.extend(chosen.iter().cloned());
            cursor = next_cursor(from.clone(), listed_to, chosen.last().cloned(), cut);
            if let (Some(before), Some(after)) = (&from, &cursor) {
                assert!(after > before, "the cursor went back: {before} to {after}");
            }
            if cursor.is_none() {
                break;
            }
        }
        assert!(cursor.is_none(), "the cycle never ended");
        assert_eq!(visited, want, "each due record once, in key order");
        // Cut with nothing visited: where it began.
        assert_eq!(
            next_cursor(Some("a".into()), Some("z".into()), None, true),
            Some("a".into())
        );
        assert_eq!(next_cursor(None, None, None, false), None);
    }

    #[test]
    fn the_lowest_live_id_collects() {
        assert!(collects("a", ["a", "b", "c"]));
        assert!(!collects("b", ["a", "b", "c"]));
        assert!(collects("b", ["b", "c"]));
        assert!(collects("a", []));
    }

    #[test]
    fn etags_compare_without_quotes() {
        assert_eq!(etag("\"abc\""), "abc");
        assert_eq!(etag("W/\"abc\""), "abc");
        assert_eq!(etag("abc"), "abc");
    }
}
