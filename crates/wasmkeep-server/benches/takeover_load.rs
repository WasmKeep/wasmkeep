//! A node dies under many actors at once: how long until each takes a write
//! again, and how long its restore took.
//!
//! ```sh
//! cargo bench -p wasmkeep-server --bench takeover_load -- \
//!     --delay 90 --actors 40 --writes 37 --repeats 3 \
//!     --output bench/results/DATE-COMMIT-takeover-load.csv
//! ```
//!
//! Two nodes in this process on an in-memory bucket, with a fixed delay on
//! every request to it, and the product's timings (lease ttl 10 s, heartbeat
//! 3 s). Every actor lives on node a, with one snapshot and as many segments
//! after it as `--writes`. Then a dies: nothing more of it reaches the bucket,
//! and connections to it are refused. One client an actor writes to b every
//! 100 ms until b acknowledges, as the kill test's do. Times are from the
//! death; a restore's is the one the server logs. The delay is the bucket's
//! whole answer time, whatever goes on beside it: a bucket that gets slower
//! under load is not here.
//!
//! Without `--delay` it does nothing, so that `bench/run.sh`, which runs every
//! Criterion bench, passes over it.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // bench code

use std::fmt::Write as _;
use std::process::Command;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use wasmkeep_server::{DEFAULT_HEARTBEAT, LeaseConfig};

#[allow(dead_code, reason = "the ledger has a pace and counts of its own")]
#[path = "../tests/support/operations.rs"]
mod operations;

use operations::{Bed, Pace, Settings};

/// What the server logged.
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct Log;

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut log = LOG.lock().unwrap_or_else(PoisonError::into_inner);
        log.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// How long each restore logged since the last call took, for those with
/// `segments` segments after their snapshot (ms).
fn restores(segments: usize) -> Vec<u64> {
    let log = std::mem::take(&mut *LOG.lock().unwrap_or_else(PoisonError::into_inner));
    let log = String::from_utf8_lossy(&log);
    let field = |line: &str, name: &str| {
        let at = line.find(&format!(" {name}="))? + name.len() + 2;
        line[at..].split_whitespace().next().map(str::to_owned)
    };
    log.lines()
        .filter(|l| l.contains("restored the acquired actor"))
        .filter(|l| field(l, "segments").as_deref() == Some(&segments.to_string()))
        .map(|l| {
            let took = field(l, "elapsed").expect("a duration");
            let (number, unit) = match took.strip_suffix("ms") {
                Some(n) => (n, 1.0),
                None => match took.strip_suffix("µs") {
                    Some(n) => (n, 0.001),
                    None => (took.strip_suffix('s').expect("seconds"), 1_000.0),
                },
            };
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let ms = (number.parse::<f64>().expect("a number") * unit) as u64;
            ms
        })
        .collect()
}

fn git(args: &[&str]) -> String {
    let out = Command::new("git").args(args).output().expect("git");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// The middle and the largest.
fn middle_and_worst(mut ms: Vec<u64>) -> (u64, u64) {
    ms.sort_unstable();
    (ms[ms.len() / 2], ms[ms.len() - 1])
}

fn main() {
    let given: Vec<String> = std::env::args().collect();
    let after = |flag: &str| {
        let at = given.iter().position(|a| a == flag)?;
        given.get(at + 1).cloned()
    };
    let count =
        |flag: &str, default: usize| after(flag).map_or(default, |v| v.parse().expect("a count"));
    let Some(delay) = after("--delay") else {
        eprintln!("takeover_load: nothing measured without --delay (see its documentation)");
        return;
    };
    let delay: u64 = delay.parse().expect("--delay: milliseconds");
    let (actors, writes) = (count("--actors", 40), count("--writes", 37));
    let repeats = count("--repeats", 3);
    tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=info")
        .with_ansi(false)
        .with_writer(|| Log)
        .init();
    let mut commit = git(&["rev-parse", "--short=8", "HEAD"]);
    if !git(&["status", "--porcelain", "--untracked-files=no"]).is_empty() {
        commit.push_str("-dirty");
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut csv = "commit,delay_ms,actors,segments,run,fenced_ms,writable_median_ms,\
                   writable_worst_ms,restores,restore_median_ms,restore_worst_ms\n"
        .to_owned();
    for run in 1..=repeats {
        let (fenced, writable) = runtime.block_on(async {
            let bed = Bed::start(Settings {
                pace: Pace::Delay(Duration::from_millis(delay)),
                idle: Duration::from_secs(600),
                lease: LeaseConfig::default_safe(),
                heartbeat: DEFAULT_HEARTBEAT,
                // Every actor on the node that dies.
                placement: false,
            })
            .await;
            operations::die_under_load(&bed, actors, writes, || drop(restores(0))).await
        });
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap();
        let (median, worst) = middle_and_worst(writable.into_iter().map(ms).collect());
        let took = restores(writes);
        let n = took.len();
        assert_eq!(n, actors, "restores of {writes} segments");
        let (restore_median, restore_worst) = middle_and_worst(took);
        let line = format!(
            "{commit},{delay},{actors},{writes},{run},{},{median},{worst},{n},{restore_median},\
             {restore_worst}",
            ms(fenced)
        );
        eprintln!("{line}");
        let _ = writeln!(csv, "{line}");
    }
    print!("{csv}");
    if let Some(path) = after("--output") {
        std::fs::write(path, csv).unwrap();
    }
}
