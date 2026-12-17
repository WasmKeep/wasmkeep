//! Load generator for the page-views aggregation tree
//! (`examples/ts-page-views`; see `bench/aggload/README.md`).
//!
//! ```text
//! aggload run   --target http://HOST:PORT [--target ...] --rate ADDS_PER_S
//!               --duration SECS --log FILE [--pages N] [--skew S] [--paid-rate R] [...]
//! aggload probe --target http://HOST:PORT --log FILE [--page NAME] [--count N] [...]
//! ```
//!
//! `run` sends `POST /hit/<page>` at `--rate` a second, open loop (an add
//! starts on schedule whether or not earlier ones were answered), with no
//! retry: an add without an answer is `unknown`, as the record's workload
//! says. Pages `PREFIX0` to `PREFIX(N-1)` are drawn with a Zipf skew; each
//! add carries a random `X-Forwarded-For`, the key that picks its leaf.
//! `--paid-rate` adds `POST /paid` (a durable add) beside them. One JSON
//! object per line (`--log`, which must not exist), `time` the add's start in
//! Unix seconds:
//!
//! ```text
//! {"t":"start", "time", settings...}
//! {"t":"add"|"paid", "time", "page", "outcome", "status", "ms", "target"}
//! {"t":"skip", "time", "kind"}         not sent: --max-in-flight reached
//! {"t":"end", "time", counts...}
//! ```
//!
//! `outcome` is `ack` (the front answered 204), `refused` (a 4xx: not
//! counted), `unknown` (a 5xx, a timeout or a connection lost after the
//! request was written: it may or may not be counted) or `unsent` (the
//! connection or the write failed: not counted).
//!
//! `probe` measures how late an add is visible at the root: it adds one to a
//! page of its own (`--page`), waits for the answer, then reads
//! `GET /count/<page>` every `--poll-ms` until the root shows it, and logs
//! `{"t":"visible", "n", "ack_ms", "visible_s"}` (seconds from the answer to
//! the first read that shows it) or `{"t":"not-visible", ...}` after
//! `--give-up-secs`; an add without an answer is logged `probe-err` and not
//! waited for. `bench/aggcheck.py` reads both kinds of log.

// A benchmark harness: a broken setup should stop the run loudly.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Parser)]
#[command(about = "Load generator for the page-views aggregation tree")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Sends adds open loop and logs each one's outcome.
    Run(RunArgs),
    /// Adds to a page of its own and logs how late the root shows it.
    Probe(ProbeArgs),
}

#[derive(Debug, Args)]
struct RunArgs {
    /// A node, `http://HOST:PORT`; repeat for each node (adds go round robin).
    #[arg(long = "target", required = true)]
    targets: Vec<String>,
    /// The front's path prefix before `/hit/...` (empty: the front's root).
    #[arg(long, default_value = "")]
    path: String,
    /// Plain adds a second.
    #[arg(long)]
    rate: f64,
    /// Seconds during which adds start.
    #[arg(long)]
    duration: u64,
    /// Pages, named `PAGE_PREFIX0` to `PAGE_PREFIX(N-1)`.
    #[arg(long, default_value_t = 1000)]
    pages: usize,
    /// Prefix of the page names (`a-z`, `0-9`, `_`, `-`).
    #[arg(long, default_value = "p")]
    page_prefix: String,
    /// Zipf exponent of the page draw (0: uniform).
    #[arg(long, default_value_t = 1.0)]
    skew: f64,
    /// Durable adds (`POST /paid`) a second, beside the plain adds.
    #[arg(long, default_value_t = 0.0)]
    paid_rate: f64,
    /// Adds in flight at most; an add due beyond it is logged `skip`.
    #[arg(long, default_value_t = 4096)]
    max_in_flight: u64,
    /// Milliseconds to wait for one answer.
    #[arg(long, default_value_t = 5000)]
    timeout_ms: u64,
    /// This generator's id (in the log's start line; seeds the draws).
    #[arg(long = "gen", default_value = "g0")]
    generator: String,
    /// The log file (NDJSON); it must not exist.
    #[arg(long)]
    log: PathBuf,
}

#[derive(Debug, Args)]
struct ProbeArgs {
    /// The node to add through and read from, `http://HOST:PORT`.
    #[arg(long)]
    target: String,
    /// The front's path prefix (empty: the front's root).
    #[arg(long, default_value = "")]
    path: String,
    /// The probe's own page (no other generator may add to it).
    #[arg(long, default_value = "probe")]
    page: String,
    /// Adds to make, one at a time.
    #[arg(long, default_value_t = 60)]
    count: u64,
    /// Milliseconds between the starts of two adds (at least).
    #[arg(long, default_value_t = 1000)]
    every_ms: u64,
    /// Milliseconds between two reads of the page.
    #[arg(long, default_value_t = 100)]
    poll_ms: u64,
    /// Seconds after which an add not yet visible is logged `not-visible`.
    #[arg(long, default_value_t = 60)]
    give_up_secs: u64,
    /// Milliseconds to wait for one answer.
    #[arg(long, default_value_t = 5000)]
    timeout_ms: u64,
    /// The log file (NDJSON); it must not exist.
    #[arg(long)]
    log: PathBuf,
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

/// Why an attempt has no status: the request was not written (`Unsent`),
/// or it was and no answer came (`Lost`).
#[derive(Debug)]
enum Failure {
    Unsent(String),
    Lost(String),
}

/// One request over its own connection: the status and body.
async fn request(
    target: &str,
    method: &str,
    path: &str,
    headers: &str,
    timeout: Duration,
) -> Result<(u16, String), Failure> {
    let host = target
        .strip_prefix("http://")
        .ok_or_else(|| Failure::Unsent("target must be http://HOST:PORT".into()))?
        .trim_end_matches('/');
    let mut written = false;
    let attempt = async {
        let mut stream = TcpStream::connect(host)
            .await
            .map_err(|e| Failure::Unsent(format!("connect:{}", e.kind())))?;
        let message = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{headers}Content-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream
            .write_all(message.as_bytes())
            .await
            .map_err(|e| Failure::Unsent(format!("write:{}", e.kind())))?;
        written = true;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .await
            .map_err(|e| Failure::Lost(format!("read:{}", e.kind())))?;
        parse(&raw).map_err(Failure::Lost)
    };
    match tokio::time::timeout(timeout, attempt).await {
        Ok(r) => r,
        // A connect that never finished wrote nothing.
        Err(_) if !written => Err(Failure::Unsent("timeout".into())),
        Err(_) => Err(Failure::Lost("timeout".into())),
    }
}

/// Status and body of a `Connection: close` response (chunked bodies too).
fn parse(raw: &[u8]) -> Result<(u16, String), String> {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = text.split_once("\r\n\r\n").ok_or("truncated")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or("no-status")?;
    let chunked = head
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("transfer-encoding:") && l.contains("chunked"));
    let body = if chunked {
        dechunk(body).ok_or("bad-chunks")?
    } else {
        body.to_string()
    };
    Ok((status, body))
}

fn dechunk(mut rest: &str) -> Option<String> {
    let mut out = String::new();
    loop {
        let (size, after) = rest.split_once("\r\n")?;
        let size = usize::from_str_radix(size.split(';').next()?.trim(), 16).ok()?;
        if size == 0 {
            return Some(out);
        }
        out.push_str(after.get(..size)?);
        rest = after.get(size..)?.strip_prefix("\r\n")?;
    }
}

/// The outcome of one add from its attempt's result.
fn outcome(r: &Result<(u16, String), Failure>) -> (&'static str, String) {
    match r {
        Ok((s, _)) if (200..300).contains(s) => ("ack", s.to_string()),
        Ok((s, _)) if *s < 500 => ("refused", s.to_string()),
        Ok((s, _)) => ("unknown", s.to_string()),
        Err(Failure::Lost(e)) => ("unknown", e.clone()),
        Err(Failure::Unsent(e)) => ("unsent", e.clone()),
    }
}

#[derive(Clone)]
struct Log(Arc<Mutex<Box<dyn std::io::Write + Send>>>);

impl std::fmt::Debug for Log {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Log")
    }
}

impl Log {
    fn create(path: &PathBuf) -> Self {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .unwrap_or_else(|e| panic!("cannot create {}: {e}", path.display()));
        Self(Arc::new(Mutex::new(Box::new(std::io::BufWriter::new(
            file,
        )))))
    }
    /// Writes `value`; `time` is set to now unless it is there already.
    fn line(&self, mut value: Value) {
        if value.get("time").is_none() {
            value["time"] = json!((now() * 1e6).round() / 1e6);
        }
        let mut out = self.0.lock().unwrap();
        writeln!(out, "{value}").unwrap();
    }
    fn flush(&self) {
        self.0.lock().unwrap().flush().unwrap();
    }
}

/// xorshift64*: the page and key draws (no cryptographic use).
struct Rng(u64);
impl Rng {
    fn new(seed: &str) -> Self {
        let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ (now().to_bits());
        for b in seed.bytes() {
            h = (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
        }
        Self(h | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// The cumulative weights of a Zipf draw over `n` pages.
fn zipf_cdf(n: usize, skew: f64) -> Vec<f64> {
    let mut acc = 0.0;
    let cumulative: Vec<f64> = (1..=n)
        .map(|i| {
            acc += 1.0 / (i as f64).powf(skew);
            acc
        })
        .collect();
    cumulative.into_iter().map(|w| w * acc.recip()).collect()
}

fn draw(cdf: &[f64], u: f64) -> usize {
    cdf.partition_point(|w| *w < u).min(cdf.len() - 1)
}

#[derive(Debug, Default)]
struct Counts {
    sent: AtomicU64,
    ack: AtomicU64,
    unknown: AtomicU64,
    refused: AtomicU64,
    unsent: AtomicU64,
    skipped: AtomicU64,
    in_flight: AtomicU64,
}

fn valid_page(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 64
        && p.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

async fn run(args: RunArgs) {
    assert!(args.rate > 0.0, "--rate must be positive");
    assert!(args.pages > 0, "--pages must be positive");
    assert!(
        valid_page(&format!("{}{}", args.page_prefix, args.pages - 1)),
        "--page-prefix makes invalid page names"
    );
    let log = Log::create(&args.log);
    log.line(json!({
        "t": "start", "gen": args.generator, "targets": args.targets, "path": args.path,
        "rate": args.rate, "duration": args.duration, "pages": args.pages,
        "page_prefix": args.page_prefix, "skew": args.skew, "paid_rate": args.paid_rate,
        "max_in_flight": args.max_in_flight, "timeout_ms": args.timeout_ms,
    }));
    let counts = Arc::new(Counts::default());
    let cdf = zipf_cdf(args.pages, args.skew);
    let mut rng = Rng::new(&args.generator);
    let timeout = Duration::from_millis(args.timeout_ms);
    let path = args.path.trim_end_matches('/').to_string();
    let begin = Instant::now();
    let end = begin + Duration::from_secs(args.duration);
    let (mut plain, mut paid, mut next_target) = (0u64, 0u64, 0usize);
    let mut tasks = tokio::task::JoinSet::new();
    while Instant::now() < end {
        let elapsed = begin.elapsed().as_secs_f64();
        let due_plain = (elapsed * args.rate) as u64;
        let due_paid = (elapsed * args.paid_rate) as u64;
        while plain < due_plain || paid < due_paid {
            let kind = if plain < due_plain { "add" } else { "paid" };
            if kind == "add" {
                plain += 1;
            } else {
                paid += 1;
            }
            if counts.in_flight.load(Ordering::Relaxed) >= args.max_in_flight {
                counts.skipped.fetch_add(1, Ordering::Relaxed);
                log.line(json!({"t": "skip", "kind": kind}));
                continue;
            }
            let page = format!("{}{}", args.page_prefix, draw(&cdf, rng.unit()));
            let key = format!("{:016x}", rng.next());
            let target = args.targets[next_target % args.targets.len()].clone();
            next_target += 1;
            let url = if kind == "add" {
                format!("{path}/hit/{page}")
            } else {
                format!("{path}/paid")
            };
            let (log, counts) = (log.clone(), counts.clone());
            counts.in_flight.fetch_add(1, Ordering::Relaxed);
            counts.sent.fetch_add(1, Ordering::Relaxed);
            tasks.spawn(async move {
                let start = now();
                let t0 = Instant::now();
                let headers = format!("X-Forwarded-For: {key}\r\n");
                let r = request(&target, "POST", &url, &headers, timeout).await;
                let ms = (t0.elapsed().as_secs_f64() * 1e6).round() / 1e3;
                let (out, status) = outcome(&r);
                let counter = match out {
                    "ack" => &counts.ack,
                    "refused" => &counts.refused,
                    "unknown" => &counts.unknown,
                    _ => &counts.unsent,
                };
                counter.fetch_add(1, Ordering::Relaxed);
                counts.in_flight.fetch_sub(1, Ordering::Relaxed);
                let page = if kind == "add" { page } else { "paid".into() };
                log.line(json!({
                    "t": kind, "time": (start * 1e6).round() / 1e6, "page": page,
                    "outcome": out, "status": status, "ms": ms, "target": target,
                }));
            });
        }
        // Reap finished tasks so the set stays small.
        while tasks.try_join_next().is_some() {}
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    while tasks.join_next().await.is_some() {}
    let summary = json!({
        "t": "end",
        "sent": counts.sent.load(Ordering::Relaxed),
        "ack": counts.ack.load(Ordering::Relaxed),
        "unknown": counts.unknown.load(Ordering::Relaxed),
        "refused": counts.refused.load(Ordering::Relaxed),
        "unsent": counts.unsent.load(Ordering::Relaxed),
        "skipped": counts.skipped.load(Ordering::Relaxed),
        "seconds": begin.elapsed().as_secs_f64(),
    });
    log.line(summary.clone());
    log.flush();
    eprintln!("{summary}");
}

/// The page's count in a `GET /count/<page>` answer.
fn views_of(body: &str) -> Option<u64> {
    serde_json::from_str::<Value>(body)
        .ok()?
        .get("views")?
        .as_u64()
}

async fn probe(args: ProbeArgs) {
    assert!(valid_page(&args.page), "--page must be a valid page name");
    let log = Log::create(&args.log);
    log.line(json!({
        "t": "start", "probe": true, "target": args.target, "page": args.page,
        "count": args.count, "every_ms": args.every_ms, "poll_ms": args.poll_ms,
    }));
    let timeout = Duration::from_millis(args.timeout_ms);
    let path = args.path.trim_end_matches('/').to_string();
    let read_url = format!("{path}/count/{}", args.page);
    let read = || async {
        match request(&args.target, "GET", &read_url, "", timeout).await {
            Ok((200, body)) => views_of(&body),
            _ => None,
        }
    };
    let mut base = None;
    while base.is_none() {
        base = read().await;
        if base.is_none() {
            tokio::time::sleep(Duration::from_millis(args.poll_ms)).await;
        }
    }
    let base = base.unwrap();
    log.line(json!({"t": "base", "views": base}));
    let mut acked = 0u64;
    for n in 1..=args.count {
        let started = Instant::now();
        let key = format!("probe-{n}");
        let start = now();
        let r = request(
            &args.target,
            "POST",
            &format!("{path}/hit/{}", args.page),
            &format!("X-Forwarded-For: {key}\r\n"),
            timeout,
        )
        .await;
        let ack_ms = (started.elapsed().as_secs_f64() * 1e6).round() / 1e3;
        let (out, status) = outcome(&r);
        if out != "ack" {
            log.line(json!({"t": "probe-err", "time": start, "n": n, "outcome": out, "status": status, "ms": ack_ms}));
        } else {
            acked += 1;
            let acked_at = Instant::now();
            let give_up = acked_at + Duration::from_secs(args.give_up_secs);
            let mut seen = None;
            while Instant::now() < give_up {
                if read().await.is_some_and(|v| v >= base + acked) {
                    seen = Some(acked_at.elapsed().as_secs_f64());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(args.poll_ms)).await;
            }
            match seen {
                Some(s) => log.line(json!({
                    "t": "visible", "time": start, "n": n, "ack_ms": ack_ms,
                    "visible_s": (s * 1e3).round() / 1e3,
                })),
                None => {
                    log.line(json!({"t": "not-visible", "time": start, "n": n, "ack_ms": ack_ms}))
                }
            }
        }
        let wait = Duration::from_millis(args.every_ms).saturating_sub(started.elapsed());
        tokio::time::sleep(wait).await;
    }
    log.line(json!({"t": "end", "acked": acked}));
    log.flush();
}

fn main() {
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    match cli.command {
        Command::Run(args) => rt.block_on(run(args)),
        Command::Probe(args) => rt.block_on(probe(args)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_chunked_answers() {
        let plain = b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n";
        assert_eq!(parse(plain).unwrap(), (204, String::new()));
        let chunked = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n4\r\n{\"a\"\r\n3\r\n:1}\r\n0\r\n\r\n";
        assert_eq!(parse(chunked).unwrap(), (200, "{\"a\":1}".to_string()));
        assert!(parse(b"HTTP/1.1").is_err());
    }

    #[test]
    fn classifies_outcomes() {
        assert_eq!(outcome(&Ok((204, String::new()))).0, "ack");
        assert_eq!(outcome(&Ok((409, String::new()))).0, "refused");
        assert_eq!(outcome(&Ok((503, String::new()))).0, "unknown");
        assert_eq!(outcome(&Err(Failure::Lost("timeout".into()))).0, "unknown");
        assert_eq!(
            outcome(&Err(Failure::Unsent("connect:x".into()))).0,
            "unsent"
        );
    }

    #[test]
    fn zipf_draw_covers_and_skews() {
        let cdf = zipf_cdf(1000, 1.0);
        assert!((cdf[999] - 1.0).abs() < 1e-9);
        assert_eq!(draw(&cdf, 0.0), 0);
        assert_eq!(draw(&cdf, 1.0), 999);
        let mut rng = Rng::new("t");
        let mut hits = [0u32; 1000];
        for _ in 0..20_000 {
            hits[draw(&cdf, rng.unit())] += 1;
        }
        assert!(
            hits[0] > hits[10] && hits[10] > hits[500],
            "{:?}",
            &hits[..12]
        );
        let uniform = zipf_cdf(4, 0.0);
        assert_eq!(uniform, vec![0.25, 0.5, 0.75, 1.0]);
    }

    #[test]
    fn reads_a_page_count() {
        assert_eq!(views_of("{\"page\":\"probe\",\"views\":12}"), Some(12));
        assert_eq!(views_of("not json"), None);
    }

    #[test]
    fn checks_page_names() {
        assert!(valid_page("p999"));
        assert!(!valid_page("P1"));
        assert!(!valid_page(""));
    }
}
