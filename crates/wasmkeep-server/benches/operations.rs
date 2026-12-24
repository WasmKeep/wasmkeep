//! The request ledger's operations (`tests/request_ledger.md`), timed with
//! a fixed delay on every request to the bucket: how long each takes when
//! the bucket is 0, 20 or 200 ms away.
//!
//! ```sh
//! cargo bench -p wasmkeep-server --bench operations -- \
//!     --delays 0,20,200 --repeats 5 --output bench/results/DATE-COMMIT-operations.csv
//! ```
//!
//! Two nodes in this process on an in-memory bucket, one after the other
//! (nothing else runs, no concurrency), with the product's timings (lease
//! ttl 10 s, heartbeat 3 s) but for the idle timeout, 5 s. A time is what a
//! client on this machine waits for its whole answer, connecting included;
//! for an actor going to sleep, from its first request to the end of its
//! last. A takeover is timed once the dead node is fenced: the up to 15 s
//! its lease takes to run out are not in it. The delay is the bucket's
//! whole answer time: no bandwidth, no connection setup, no error.
//!
//! Without `--delays` it does nothing, so that `bench/run.sh`, which runs
//! every Criterion bench, passes over it.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // bench code

use std::fmt::Write as _;
use std::process::Command;
use std::time::Duration;

use wasmkeep_server::{DEFAULT_HEARTBEAT, LeaseConfig};

#[allow(dead_code, reason = "the ledger has a pace and counts of its own")]
#[path = "../tests/support/operations.rs"]
mod operations;

use operations::{ALARMS, ASLEEP, AWAKE, Bed, FIRST, Observed, Pace, Settings, TAKEOVER};

struct Args {
    delays: Vec<u64>,
    repeats: usize,
    output: Option<String>,
}

/// `None` without `--delays`.
fn args() -> Option<Args> {
    let given: Vec<String> = std::env::args().collect();
    let after = |flag: &str| {
        let at = given.iter().position(|a| a == flag)?;
        Some(
            given
                .get(at + 1)
                .unwrap_or_else(|| panic!("{flag}: a value")),
        )
    };
    let delays = after("--delays")?;
    Some(Args {
        delays: delays
            .split(',')
            .map(|d| d.parse().expect("--delays: milliseconds"))
            .collect(),
        repeats: after("--repeats").map_or(5, |r| r.parse().expect("--repeats: a count")),
        output: after("--output").cloned(),
    })
}

fn git(args: &[&str]) -> String {
    let out = Command::new("git").args(args).output().expect("git");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

async fn measured(delay: Duration, repeats: usize) -> Vec<Observed> {
    let settings = |idle| Settings {
        pace: Pace::Delay(delay),
        idle: Duration::from_secs(idle),
        lease: LeaseConfig::default_safe(),
        heartbeat: DEFAULT_HEARTBEAT,
        placement: true,
    };
    // Started together (each start waits a lease out), measured in turn.
    let (awake, asleep, dying) = tokio::join!(
        Bed::start(settings(600)),
        Bed::start(settings(5)),
        Bed::start(settings(600)),
    );
    let names: Vec<String> = (0..repeats).map(|n| format!("x{n}")).collect();
    let mut seen = vec![
        operations::first(&awake).await,
        operations::first(&asleep).await,
        operations::first(&dying).await,
    ];
    for name in &names {
        seen.extend(operations::awake(&awake, name).await);
        seen.extend(operations::alarms(&awake, &format!("{name}-alarmed")).await);
        seen.extend(operations::asleep(&asleep, name).await);
    }
    seen.extend(operations::takeovers(&dying, &names).await);
    seen
}

/// The smallest, the middle and the largest of `values`.
fn range<T: Ord + Copy>(values: impl Iterator<Item = T>) -> (T, T, T) {
    let mut values: Vec<T> = values.collect();
    values.sort_unstable();
    (
        values[0],
        values[values.len() / 2],
        values[values.len() - 1],
    )
}

fn main() {
    let Some(args) = args() else {
        eprintln!("operations: nothing measured without --delays (see its documentation)");
        return;
    };
    let mut commit = git(&["rev-parse", "--short=8", "HEAD"]);
    if !git(&["status", "--porcelain", "--untracked-files=no"]).is_empty() {
        commit.push_str("-dirty");
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut csv = "commit,workload,delay_ms,repeats,requests_waited_for_min,\
                   requests_waited_for_max,median_ms,min_ms,max_ms\n"
        .to_owned();
    let mut table = format!(
        "commit {commit}, {} repeats, milliseconds: median (smallest to largest)\n\n| Operation |",
        args.repeats
    );
    let operations = [&[FIRST], &AWAKE[..], &ALARMS[..], &ASLEEP[..], &[TAKEOVER]].concat();
    let mut rows: Vec<String> = operations
        .iter()
        .map(|operation| format!("| {operation} |"))
        .collect();
    for delay in &args.delays {
        eprintln!("a delay of {delay} ms");
        let seen = runtime.block_on(measured(Duration::from_millis(*delay), args.repeats));
        let _ = write!(table, " {delay} ms |");
        for (operation, row) in operations.iter().zip(&mut rows) {
            let of = || seen.iter().filter(|s| s.operation == *operation);
            let (fewest, _, most) = range(of().map(|s| s.waited.values().sum::<usize>()));
            let (min, median, max) = range(of().map(|s| s.took));
            let ms = |d: Duration| d.as_secs_f64() * 1e3;
            let (min, median, max) = (ms(min), ms(median), ms(max));
            let repeats = of().count();
            let _ = writeln!(
                csv,
                "{commit},\"{operation}\",{delay},{repeats},{fewest},{most},{median:.2},{min:.2},{max:.2}"
            );
            let _ = write!(row, " {median:.1} ({min:.1} to {max:.1}) |");
        }
    }
    let _ = writeln!(table, "\n|{}", " --- |".repeat(args.delays.len() + 1));
    println!("{table}{}", rows.join("\n"));
    if let Some(output) = args.output {
        std::fs::write(&output, csv).unwrap_or_else(|e| panic!("{output}: {e}"));
    }
}
