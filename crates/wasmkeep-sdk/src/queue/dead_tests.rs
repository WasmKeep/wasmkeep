//! Dead letters page by page, and their deletion.
use super::*;

fn bury(id: u64, failed_at: u64, body: &str) {
    let sql = format!(
        "INSERT INTO wasmkeep_queue_dead VALUES (?1, {body}, 5, 3, ?2, 'attempts exhausted')"
    );
    storage::exec(&sql, &params![id as i64, failed_at as i64]).unwrap();
}

/// Every page, each after the last dead letter of the one before, as a caller gets them.
fn pages(limit: u32) -> Vec<Vec<DeadLetter>> {
    let mut all: Vec<Vec<DeadLetter>> = vec![];
    let mut place = (0, 0);
    loop {
        let page = store::dead_letters_for_a_call(place, limit).unwrap();
        let Some(last) = page.last() else { return all };
        let next = (last.failed_at, last.message.id);
        assert!(next > place, "{next:?} after {place:?}");
        place = next;
        all.push(page);
    }
}

fn ids(pages: &[Vec<DeadLetter>]) -> Vec<Vec<u64>> {
    let of = |p: &Vec<DeadLetter>| p.iter().map(|d| d.message.id).collect();
    pages.iter().map(of).collect()
}

#[test]
fn pages_give_every_dead_letter_once_and_in_order() {
    store::init_tables().unwrap();
    // Several died at one moment, and an older message can die later.
    for (id, at) in [(5, 10), (2, 20), (3, 20), (9, 20), (4, 20), (1, 30)] {
        bury(id, at, "x'61'");
    }
    let order = [5, 2, 3, 4, 9, 1];
    for limit in 1..8 {
        let got = ids(&pages(limit));
        assert_eq!(got.concat(), order, "limit {limit}");
        assert!(got.iter().all(|p| p.len() <= limit as usize));
    }
    // The first page is what the listing without a place gives.
    assert_eq!(store::dead_letters(3), store::dead_letters_after(0, 0, 3));
    // A place whose dead letter is deleted is still a place.
    assert_eq!(store::delete_dead_letters(&[3]), Ok(vec![true]));
    let after = store::dead_letters_after(20, 3, 9).unwrap();
    assert_eq!(ids(&[after]).concat(), [4, 9, 1]);
    assert_eq!(store::dead_letters_after(u64::MAX, u64::MAX, 9), Ok(vec![]));
}

#[test]
fn dead_letters_that_fill_several_calls_are_all_reached() {
    store::init_tables().unwrap();
    let size = 6 << 20;
    for id in 1..=5 {
        bury(id, 7, &format!("zeroblob({size})"));
    }
    // One that no call can carry is in its page without its body, and holds up nothing.
    bury(6, 7, "zeroblob(16777216 - 100)");
    bury(7, 7, "x'61'");
    let got = pages(1000);
    assert_eq!(got.iter().flatten().count(), 7);
    assert_eq!(ids(&got), [vec![1, 2], vec![3, 4], vec![5, 6, 7]]);
    let large = &got[2][1];
    assert!(large.message.body.is_empty() && large.reason.starts_with("too large: "));
    for page in &got {
        assert!(encode_dead(page).len() <= MAX_BODY);
    }
}

#[test]
fn a_deletion_is_one_durable_write_or_none() {
    store::init_tables().unwrap();
    for id in 1..=4 {
        bury(id, 7, "x'61'");
    }
    storage::DURABLE.take();
    let flags = store::delete_dead_letters(&[4, 9, 2, 2, u64::MAX]);
    assert_eq!(flags, Ok(vec![true, false, true, false, false]));
    assert_eq!(storage::DURABLE.take().len(), 1);
    // Nothing to delete, nothing to wait for.
    assert_eq!(store::delete_dead_letters(&[4, 2]), Ok(vec![false, false]));
    assert_eq!(store::delete_dead_letters(&[]), Ok(vec![]));
    assert!(storage::DURABLE.take().is_empty());
    // A commit that fails keeps them.
    storage::FAIL_COMMIT.set(true);
    assert!(store::delete_dead_letters(&[1, 3]).is_err());
    assert_eq!(ids(&pages(9)).concat(), [1, 3]);
    let many = vec![1; MAX_BATCH + 1];
    let refused = store::delete_dead_letters(&many);
    assert!(matches!(refused, Err(Error::Refused(413, _))));
}

#[test]
fn a_page_begins_in_an_index() {
    store::init_tables().unwrap();
    let sql = "EXPLAIN QUERY PLAN SELECT id FROM wasmkeep_queue_dead \
               WHERE (failed_at, id) > (?1, ?2) ORDER BY failed_at, id LIMIT 9";
    let plan = storage::query(sql, &params![1, 1]).unwrap();
    let said = format!("{:?}", plan.values);
    assert!(said.contains("wasmkeep_queue_dead_order"), "{said}");
    assert!(!said.contains("TEMP B-TREE"), "{said}");
}
