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

/// A collector whose clock is ahead by all that is allowed, and a record written at the
/// end of the second that the listing shows.
#[test]
fn an_actor_used_within_its_limit_is_never_due() {
    let (limit, skew) = (3_600_000, 1_000);
    let written = 7_999;
    let listed = Listed {
        name: "a".into(),
        modified_ms: written / 1_000 * 1_000,
        version: "v".into(),
        idle_since_ms: None,
    };
    let due_at = |now: u64| {
        let ahead = now + skew;
        let none = BTreeSet::new();
        let limit = surely_idle_ms(limit, skew);
        !due(vec![listed.clone()], &none, |_| false, ahead, limit).is_empty()
    };
    assert!(!due_at(written + limit));
    assert!(due_at(written + limit + skew + 1_000));
}
