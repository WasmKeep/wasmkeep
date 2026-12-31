//! The request ledger: what each single operation of an actor asks of the
//! bucket, against the table in `request_ledger.md` beside this file.
//!
//! A change that adds a request, or makes one wait for another, fails here
//! with the operation that got dearer. A change that saves one fails too:
//! the message gives the line to put in the table, so that the next change
//! cannot lose the gain unseen. How an operation's requests are told from
//! the background's, and those in sequence from those sent together:
//! `support/operations.rs`. The same operations, timed behind a delay:
//! `benches/operations.rs`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::fmt::Write as _;
use std::time::Duration;

use wasmkeep_server::LeaseConfig;

#[allow(dead_code, reason = "the bench has a pace and times of its own")]
#[path = "support/operations.rs"]
mod operations;

use operations::{
    ALARMS, ASLEEP, AWAKE, Bed, Counts, DELETE, FIRST, LEFTOVER, Observed, Pace, RESTORE, SLOW,
    Settings, TAKEOVER,
};

const TABLE: &str = include_str!("request_ledger.md");

/// Shorter leases than the product's, so that a start and a takeover take
/// seconds, and long enough that a stalled machine lapses none.
fn settings(idle: Duration) -> Settings {
    Settings {
        pace: Pace::Turns,
        idle,
        lease: LeaseConfig::new(6_000, 500, 1_000, 100).unwrap(),
        heartbeat: Duration::from_millis(500),
        placement: true,
    }
}

/// One line of the table.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    operation: String,
    in_sequence: u32,
    waited: Counts,
    after: Counts,
}

fn cell(counts: &Counts) -> String {
    if counts.is_empty() {
        return "-".to_owned();
    }
    let cells: Vec<String> = counts.iter().map(|(r, n)| format!("{n} {r}")).collect();
    cells.join(", ")
}

/// `2 GET owners, 1 LIST history`, or `-` for none.
fn parse(cell: &str) -> Counts {
    cell.split(", ")
        .filter(|request| *request != "-")
        .map(|request| {
            let (n, request) = request.split_once(' ').expect("a count, then a request");
            (request.to_owned(), n.parse().expect("a count"))
        })
        .collect()
}

impl Row {
    fn of(seen: &Observed) -> Self {
        Self {
            operation: seen.operation.to_owned(),
            in_sequence: seen.in_sequence,
            waited: seen.waited.clone(),
            after: seen.after.clone(),
        }
    }

    fn line(&self) -> String {
        format!(
            "| {} | {} | {} | {} |",
            self.operation,
            self.in_sequence,
            cell(&self.waited),
            cell(&self.after)
        )
    }
}

fn table(text: &str) -> Vec<Row> {
    text.lines()
        .filter(|line| line.starts_with('|'))
        .skip(2) // the head and its rule
        .map(|line| {
            let cells: Vec<&str> = line.trim_matches('|').split('|').map(str::trim).collect();
            let [operation, in_sequence, waited, after] = cells[..] else {
                panic!("four cells: {line}");
            };
            Row {
                operation: operation.to_owned(),
                in_sequence: in_sequence.parse().expect("a count"),
                waited: parse(waited),
                after: parse(after),
            }
        })
        .collect()
}

/// What changed between the table's line and the one measured, for the
/// person whose change did it; nothing if they agree.
fn difference(want: &Row, got: &Row) -> Option<String> {
    if want == got {
        return None;
    }
    let mut changes = Vec::new();
    let mut dearer = got.in_sequence > want.in_sequence;
    let mut compare = |want: &Counts, got: &Counts, when: &str| {
        let requests: std::collections::BTreeSet<&String> = want.keys().chain(got.keys()).collect();
        for request in requests {
            let n = |counts: &Counts| counts.get(request).copied().unwrap_or(0);
            if n(want) != n(got) {
                dearer |= n(got) > n(want);
                changes.push(format!("{request} {when}: {} -> {}", n(want), n(got)));
            }
        }
    };
    compare(&want.waited, &got.waited, "before the answer");
    compare(&want.after, &got.after, "after the answer");
    if want.in_sequence != got.in_sequence {
        changes.push(format!(
            "requests waited for one after the other: {} -> {}",
            want.in_sequence, got.in_sequence
        ));
    }
    let verdict = if dearer {
        "got dearer"
    } else {
        "asks for less: keep it"
    };
    Some(format!(
        "`{}` {verdict} ({}).\n    If it is meant, its line in tests/request_ledger.md is now:\n    {}\n",
        got.operation,
        changes.join("; "),
        got.line()
    ))
}

/// What a node at rest sends (docs/operate/cluster.md, "What an idle cluster asks
/// of the bucket"): the only requests that may go by beside an operation.
/// How many depends on the time the test takes; how many a node sends at
/// rest is measured by `bench/idle-requests.py`.
const AT_REST: [&str; 9] = [
    "GET nodes",
    "PUT nodes",
    "LIST nodes",
    "GET control",
    "LIST control",
    "LIST moves",
    "LIST deletes",
    "LIST restores",
    "LIST alarms",
];

fn check(seen: &[Observed]) {
    let table = table(TABLE);
    let mut wrong = String::new();
    for seen in seen {
        let got = Row::of(seen);
        match table.iter().find(|row| row.operation == got.operation) {
            Some(want) => wrong.extend(difference(want, &got)),
            None => {
                let _ = writeln!(wrong, "no line for it in the table:\n    {}", got.line());
            }
        }
        for (request, n) in &seen.background {
            if !AT_REST.contains(&request.as_str()) {
                let _ = writeln!(
                    wrong,
                    "`{}`: {n} {request} beside it, neither its own nor a node's at rest",
                    seen.operation
                );
            }
        }
    }
    assert!(wrong.is_empty(), "the bucket's requests changed.\n{wrong}");
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_of_an_actor_in_use() {
    let bed = Bed::start(settings(Duration::from_secs(600))).await;
    let mut seen = vec![operations::first(&bed).await];
    seen.extend(operations::awake(&bed, "x").await);
    seen.push(operations::slow(&bed, "slow").await);
    seen.extend(operations::alarms(&bed, "alarmed").await);
    check(&seen);
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_of_an_actor_that_sleeps_and_wakes() {
    let bed = Bed::start(settings(Duration::from_secs(3))).await;
    operations::first(&bed).await;
    check(&operations::asleep(&bed, "x").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_of_a_sweep_that_finds_nothing_left() {
    check(&[operations::leftover(settings(Duration::from_secs(600))).await]);
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_of_an_operator_delete() {
    let bed = Bed::start(settings(Duration::from_secs(600))).await;
    operations::first(&bed).await;
    check(&[operations::deleted(&bed, "x").await]);
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_of_an_operator_restore() {
    let bed = Bed::start(settings(Duration::from_secs(600))).await;
    operations::first(&bed).await;
    check(&[operations::restored(&bed, "x").await]);
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_of_a_takeover() {
    let bed = Bed::start(settings(Duration::from_secs(600))).await;
    operations::first(&bed).await;
    check(&operations::takeovers(&bed, &["x".to_owned()]).await);
}

/// A history read while its owner's lease ran out costs one listing more than
/// one read after it, and each object is read once all the same: the last
/// segment by the restore, the others early.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_read_early_costs_one_listing_more() {
    let bed = Bed::start(settings(Duration::from_secs(600))).await;
    let (asked, objects) = operations::restored_from_early_reads(&bed, "x").await;
    let of = |request: &str| asked.get(request).copied().unwrap_or(0);
    assert_eq!(of("LIST history"), 2, "{asked:?}");
    assert_eq!(of("GET snapshot") + of("GET wal"), objects, "{asked:?}");
}

/// No line outlives the operation it was measured on.
#[test]
fn the_table_has_a_line_for_each_operation_and_no_other() {
    let lines: Vec<String> = table(TABLE).into_iter().map(|row| row.operation).collect();
    let measured: Vec<&str> = [
        &[FIRST],
        &AWAKE[..],
        &[SLOW],
        &ALARMS[..],
        &[LEFTOVER],
        &ASLEEP[..],
        &[DELETE],
        &[RESTORE],
        &[TAKEOVER],
    ]
    .concat();
    assert_eq!(lines, measured);
}

#[test]
fn a_change_says_which_operation_got_dearer_or_cheaper() {
    let want = &table(
        "| operation | in sequence | before | after |\n| --- | --- | --- | --- |\n\
         | wake | 2 | 1 GET owners, 1 PUT owners | - |\n",
    )[0];
    assert_eq!(want.line(), "| wake | 2 | 1 GET owners, 1 PUT owners | - |");
    assert_eq!(difference(want, want), None);

    let mut got = want.clone();
    got.waited.insert("GET owners".to_owned(), 2);
    let text = difference(want, &got).unwrap();
    assert!(
        text.starts_with("`wake` got dearer (GET owners before the answer: 1 -> 2)."),
        "{text}"
    );
    assert!(
        text.contains("| wake | 2 | 2 GET owners, 1 PUT owners | - |"),
        "{text}"
    );

    // As many requests, one more of them waited for on its own.
    let mut got = want.clone();
    got.in_sequence = 3;
    let text = difference(want, &got).unwrap();
    assert!(
        text.starts_with("`wake` got dearer (requests waited for one after the other: 2 -> 3)."),
        "{text}"
    );

    let mut got = want.clone();
    got.waited.remove("GET owners");
    let text = difference(want, &got).unwrap();
    assert!(text.starts_with("`wake` asks for less"), "{text}");
}
