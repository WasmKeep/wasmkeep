//! Dead letters page by page, and their deletion.
use super::*;

fn bury(id: u64, failed_at: u64, body: &str) {
    let sql = format!(
        "INSERT INTO wasmkeep_queue_dead VALUES (?1, {body}, 5, 3, ?2, 'attempts exhausted')"
    );
    storage::exec(&sql, &params![id as i64, failed_at as i64]).unwrap();
}

/// A page as the class answers it.
fn asked(place: (u64, u64), limit: u32) -> (u16, Vec<u8>) {
    let line = format!("GET {}", dead_page_path(place.0, place.1, limit));
    store::answer(&Config::new(), &wire::Asked::test(&line, b""), |_: &str| {
        true
    })
}

/// Every page, each after the last dead letter of the one before, as a caller gets them.
fn pages(limit: u32) -> Vec<Vec<DeadLetter>> {
    let mut all: Vec<Vec<DeadLetter>> = vec![];
    let mut place = (0, 0);
    loop {
        let (status, body) = asked(place, limit);
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        assert!(body.len() <= MAX_BODY);
        let response = crate::actors::Response {
            status,
            headers: vec![],
            body,
        };
        let page = dead_page_answered(response).unwrap();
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
    store::init().unwrap();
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
    store::init().unwrap();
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
    assert!(large.body_omitted && got.iter().flatten().filter(|d| d.body_omitted).count() == 1);
}

/// 0.25 kept what a consumer said whole, whatever its size.
#[test]
fn a_reason_that_fills_a_call_holds_up_no_page() {
    store::init().unwrap();
    let sql = "INSERT INTO wasmkeep_queue_dead VALUES (?1, x'61', 5, 3, ?1, ?2)";
    let size = MAX_BODY - 256;
    storage::exec(sql, &params![1, "a".repeat(size)]).unwrap();
    // Cut between two characters, and not in one.
    storage::exec(sql, &params![2, format!("a{}", "é".repeat(1 << 20))]).unwrap();
    bury(3, 3, "x'62'");
    let got = pages(1000).concat();
    let ids: Vec<u64> = got.iter().map(|d| d.message.id).collect();
    assert_eq!(ids, [1, 2, 3]);
    assert!(got[0].reason.len() > 1000 && got[0].reason.bytes().all(|b| b == b'a'));
    assert!(got[1].reason.len() > 1000 && got[1].reason.ends_with('é'));
    assert_eq!(store::dead_letters(3).unwrap().len(), 3);
    let kept = storage::query("SELECT length(reason) FROM wasmkeep_queue_dead", &[]).unwrap();
    assert_eq!(kept.values[0][0].as_i64(), Some(size as i64));
}

/// The largest body that a call carries, with as long a reason as its row can have.
#[test]
fn the_largest_letter_fits_a_page_with_its_reason() {
    store::init().unwrap();
    for (id, spare) in [(1, 128), (2, 600), (3, 5000)] {
        let sql = format!(
            "INSERT INTO wasmkeep_queue_dead VALUES (?1, zeroblob({}), 5, 3, 1, ?2)",
            MAX_BODY - spare
        );
        storage::exec(&sql, &params![id, "r".repeat(spare - 40)]).unwrap();
    }
    let got = pages(10);
    assert_eq!(ids(&got), [[1], [2], [3]]);
    for (page, spare) in got.iter().zip([128, 600, 5000]) {
        assert_eq!(page[0].message.body.len(), MAX_BODY - spare);
        assert!(!page[0].body_omitted && page[0].reason.starts_with("rrr"));
    }
}

#[test]
fn a_page_of_nothing_is_refused_and_does_not_look_like_the_end() {
    store::init().unwrap();
    bury(1, 1, "x'61'");
    let said = "a page of dead letters has a limit of at least 1";
    let refused = Err(Error::Refused(400, said.into()));
    assert_eq!(store::dead_letters_after(0, 0, 0), refused);
    assert_eq!(asked((0, 0), 0), (400, format!("{said}\n").into_bytes()));
    // The client does not even ask.
    assert_eq!(
        Client::new("queue/jobs").dead_letters_after(0, 0, 0),
        refused
    );
    // The listing of before gives none, as it always did.
    assert_eq!(store::dead_letters(0), Ok(vec![]));
}

/// The row of a queue of 0.26, without the index of 0.27, whose database is full.
#[test]
fn a_full_queue_starts_without_the_index_and_deletes() {
    let c = Config::new();
    store::init().unwrap();
    storage::exec("DROP INDEX wasmkeep_queue_dead_order", &[]).unwrap();
    store::send(&c, &[b"alive".to_vec()], 0).unwrap();
    for id in 10..20 {
        bury(id, 100 - id, "zeroblob(50000)");
    }
    let number = |sql: &str| storage::query(sql, &[]).unwrap().values[0][0].as_i64();
    let full = number("PRAGMA page_count").unwrap();
    assert_eq!(number("PRAGMA freelist_count"), Some(0));
    number(&format!("PRAGMA max_page_count = {full}"));
    store::init().unwrap();
    let index = "SELECT count(*) FROM sqlite_master WHERE name = 'wasmkeep_queue_dead_order'";
    assert_eq!(number(index), Some(0));
    // The pages are the same without it, and the live messages go on.
    let newest_first: Vec<u64> = (10..20).rev().collect();
    assert_eq!(ids(&pages(3)).concat(), newest_first);
    let leased = store::lease(&c, 1, 1000).unwrap();
    assert_eq!(leased[0].body, b"alive");
    let item = (leased[0].id, leased[0].attempt, Outcome::Ack);
    assert_eq!(store::settle(&c, &[item]), Ok(vec![true]));
    assert_eq!(store::delete_dead_letters(&[10, 11]), Ok(vec![true, true]));
    // With room again, a later start makes it.
    store::init().unwrap();
    assert_eq!(number(index), Some(1));
    assert_eq!(ids(&pages(3)).concat(), newest_first[..8]);
}

/// An operator can give an app far less SQL time for an event than the index takes. What
/// uses it up fails, and so does all that the event asks of the database after it.
#[test]
fn a_queue_starts_when_the_index_takes_all_the_time_of_its_init() {
    store::init().unwrap();
    storage::exec("DROP INDEX wasmkeep_queue_dead_order", &[]).unwrap();
    for statement in [
        "SELECT count(*)",
        "CREATE INDEX IF NOT EXISTS wasmkeep_queue_dead_order",
    ] {
        storage::SPENT_BY.set(Some(statement));
        assert!(store::init().is_ok(), "{statement}");
        assert_eq!(
            storage::SPENT_BY.take(),
            Some(""),
            "{statement} did not run"
        );
    }
}

/// To build it over very many letters would take the time of the class's init.
#[test]
fn a_start_does_not_build_the_index_over_very_many_letters() {
    store::init().unwrap();
    storage::exec("DROP INDEX wasmkeep_queue_dead_order", &[]).unwrap();
    let many = format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i <= {}) \
                INSERT INTO wasmkeep_queue_dead SELECT i, x'61', 5, 3, 7, '' FROM n",
        store::ORDERED_LETTERS
    );
    storage::exec(&many, &[]).unwrap();
    let index = "SELECT 1 FROM sqlite_master WHERE name = 'wasmkeep_queue_dead_order'";
    store::init().unwrap();
    assert!(storage::query(index, &[]).unwrap().is_empty());
    assert_eq!(store::delete_dead_letters(&[1]), Ok(vec![true]));
    store::init().unwrap();
    assert!(!storage::query(index, &[]).unwrap().is_empty());
}

/// The procedure of docs/build/kv-and-queues.md for a letter: send it again, then delete it.
/// It must not send the empty body that stands for one left out.
#[test]
fn a_body_left_out_is_told_from_an_empty_one() {
    store::init().unwrap();
    bury(1, 7, "x''");
    bury(2, 7, "zeroblob(16777216 - 100)");
    let got = pages(10).concat();
    assert_eq!(
        got.iter()
            .map(|d| (d.message.body.len(), d.body_omitted))
            .collect::<Vec<_>>(),
        [(0, false), (0, true)]
    );
    // The queue's own class has the whole of it.
    let own = store::dead_letters_after(7, 1, 1).unwrap();
    assert!(!own[0].body_omitted && own[0].message.body.len() == MAX_BODY - 100);
}

/// What ADR 0066 says of letters that come while somebody pages.
#[test]
fn who_follows_new_letters_starts_again() {
    store::init().unwrap();
    bury(9, 1000, "x'61'");
    assert_eq!(ids(&pages(5)).concat(), [9]);
    bury(2, 1000, "x'61'"); // In the same millisecond.
    bury(3, 999, "x'61'"); // After a clock was set back.
    assert_eq!(store::dead_letters_after(1000, 9, 5), Ok(vec![]));
    assert_eq!(ids(&pages(5)).concat(), [3, 2, 9]);
}

#[test]
fn a_deletion_is_one_durable_write_or_none() {
    store::init().unwrap();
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
    store::init().unwrap();
    let sql = "EXPLAIN QUERY PLAN SELECT id FROM wasmkeep_queue_dead \
               WHERE (failed_at, id) > (?1, ?2) ORDER BY failed_at, id LIMIT 9";
    let plan = storage::query(sql, &params![1, 1]).unwrap();
    let said = format!("{:?}", plan.values);
    assert!(said.contains("wasmkeep_queue_dead_order"), "{said}");
    assert!(!said.contains("TEMP B-TREE"), "{said}");
}
