//! Load generator for the sharded key-value example (`examples/sharded-kv`;
//! see `bench/shardload/README.md`).
//!
//! ```text
//! shardload run    --target http://HOST:PORT [--target ...] --keys N
//!                  --rate OPS_PER_S --duration SECS --log FILE [...]
//! shardload status --target http://HOST:PORT [--target ...] --out FILE
//!                  [--interval-ms MS] [--until STEP] [...]
//! ```
//!
//! `run` writes keys `PREFIX0` to `PREFIX(N-1)` through the app's data API
//! (`PUT PATH/ACTOR/kv/KEY`), one operation in flight per key, `--rate`
//! operations a second over all keys (with `--reads`, every second one is a
//! `GET` of the key). Write `n` of a key carries the value `GEN-KEY-n`
//! (padded to `--value-bytes` with `.`), so every value is unique and a
//! key's values are ordered. A failed attempt (a connection error, a 5xx, or
//! no answer) is sent again with the **same value**, to the next target,
//! after a backoff that doubles from `--retry-ms` up to `--retry-max-ms`,
//! until it is acknowledged, `--max-attempts` have failed or
//! `--give-up-secs` have passed; any other answer is not retried. An attempt
//! not answered within `--timeout-ms` is logged `timeout` and then waited
//! for, up to the give-up time: no other attempt of that write starts while
//! it may still run, and its late answer counts. Each key starts on its own
//! target and the next operation moves on to the next. One JSON object per
//! line (`--log`, which must not exist), times in Unix seconds, `ms` the
//! milliseconds since the write was first sent (since the read was sent):
//!
//! ```text
//! {"t":"start", "time", settings...}
//! {"t":"sent",  "time", "key", "n", "value"}                    first attempt
//! {"t":"ack",   "time", "key", "n", "value", "version", "target", "attempts", "ms", ["late"], ["shard", "map"]}
//! {"t":"err",   "time", "key", "n", "value", "target", "reason", "ms"} an attempt failed
//! {"t":"read",  "time", "key", "status", "ms", "target", ["shard", "map"]}
//! {"t":"scrape", "time", "at", "url", "file" | "reason"}
//! {"t":"end",   "time", counts...}
//! ```
//!
//! An `err` with reason `gave-up` ends that write unacknowledged; one with
//! `refused-STATUS` is an answer that is not retried. `shard` and `map` are
//! the `x-shard` and `x-shard-map` headers of the answer (the shard that
//! answered and the map version it answered under), when the app sends them.
//! `bench/shardcheck.py` reads these files.
//!
//! `status` polls the app's `GET PATH/ACTOR/admin/status` every
//! `--interval-ms` (the operator token from `--token-file` or the
//! environment variable `--token-env`, never from the command line) and
//! writes a line each time the answer changes, and one for each failed
//! poll; a poll that no node answers doubles the wait before the next, up to
//! 5 s:
//!
//! ```text
//! {"t":"status", "time", "target", "raw", "op", "source", "step", "shard", "last_ended", ...}
//! {"t":"poll-err", "time", "target", "reason"}
//! ```
//!
//! `step` is the source's step, `unknown` once the source has finished and
//! before the keeper has ended the change, or `idle`; `shard` is the
//! change's target shard; any other `NAME=VALUE` word of the answer is a
//! field of its own. With `--until STEP` it exits with status 0 once a poll
//! shows that step, so a script can act inside a step, and with status 3 if
//! `--duration` runs out first.

// A benchmark harness: a broken setup should stop the run loudly.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Parser)]
#[command(about = "Load generator for the sharded key-value example")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Writes keys and logs every value sent and acknowledged.
    Run(RunArgs),
    /// Polls the change in progress and logs each new answer.
    Status(StatusArgs),
}

#[derive(Debug, Args)]
struct Common {
    /// A node, `http://HOST:PORT`; repeat for each node.
    #[arg(long = "target", required = true)]
    targets: Vec<String>,
    /// The app class's path, before the actor name.
    #[arg(long, default_value = "actor/app")]
    path: String,
    /// Milliseconds to wait for one answer.
    #[arg(long, default_value_t = 5000)]
    timeout_ms: u64,
}

#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)]
struct RunArgs {
    #[command(flatten)]
    common: Common,
    /// Keys, named `PREFIX0` to `PREFIX(N-1)`.
    #[arg(long, default_value_t = 256)]
    keys: usize,
    /// Prefix of the key names (simple URL-safe text).
    #[arg(long, default_value = "key-")]
    key_prefix: String,
    /// App actors the operations go through, named `ACTOR_PREFIX0` to
    /// `ACTOR_PREFIX(N-1)`; key `i` uses actor `i % N`.
    #[arg(long, default_value_t = 8)]
    actors: usize,
    /// App actors per operation a second (`ceil(X * --rate)`, at least
    /// one), instead of `--actors`: an app actor runs one request at a time,
    /// so a slow write holds every later request of its keys. 4 to 8 keeps
    /// an actor's queue short at the knee. The actors are then this
    /// generator's own, named `ACTOR_PREFIX GEN - i` (`writerg0-3`), so
    /// generators do not share them.
    #[arg(long)]
    actors_per_rate: Option<f64>,
    /// Prefix of the app actor names.
    #[arg(long, default_value = "writer")]
    actor_prefix: String,
    /// Operations a second, over all keys.
    #[arg(long, default_value_t = 50.0)]
    rate: f64,
    /// This generator's phase, as a fraction of one send interval
    /// (`1 / --rate`): `0` to `1`, or `random`. Give generator `g` of `G`
    /// sending at the same rate `g / G`, so they interleave instead of
    /// sending together.
    #[arg(long, default_value = "0")]
    phase: String,
    /// Seconds during which new operations start.
    #[arg(long, default_value_t = 60)]
    duration: u64,
    /// This generator's id, the first part of every value. Give each
    /// generator writing the same keys its own.
    #[arg(long = "gen", default_value = "g0")]
    generator: String,
    /// Pad each value to this many bytes with `.` (0: the value as it is).
    #[arg(long, default_value_t = 0)]
    value_bytes: usize,
    /// Every second operation of a key is a `GET` of it (logged `read`,
    /// not retried) instead of a write.
    #[arg(long)]
    reads: bool,
    /// Milliseconds before the first retry; each next one waits twice the
    /// last, up to `--retry-max-ms`, each drawn between half and all of it.
    #[arg(long, default_value_t = 250)]
    retry_ms: u64,
    /// The longest wait between two attempts, in milliseconds.
    #[arg(long, default_value_t = 8000)]
    retry_max_ms: u64,
    /// Failed attempts after which a write is given up (0: no limit but
    /// `--give-up-secs`).
    #[arg(long, default_value_t = 12)]
    max_attempts: u32,
    /// Seconds after which a write is given up.
    #[arg(long, default_value_t = 120)]
    give_up_secs: u64,
    /// A node's metrics page (`http://HOST:PORT/metrics`), read at the start
    /// and at the end of the run into `LOG.start-I.prom` and
    /// `LOG.end-I.prom` (`I` its place among `--scrape`); repeat for each
    /// node. `bench/metrics_delta.py` compares the two.
    #[arg(long)]
    scrape: Vec<String>,
    /// The log file (NDJSON); it must not exist.
    #[arg(long)]
    log: PathBuf,
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[command(flatten)]
    common: Common,
    /// The app actor asked.
    #[arg(long, default_value = "status")]
    actor: String,
    /// Milliseconds between polls.
    #[arg(long, default_value_t = 200)]
    interval_ms: u64,
    /// A file holding the operator token, raw or as an `ADMIN_TOKEN=` line
    /// (the example's env file).
    #[arg(long)]
    token_file: Option<PathBuf>,
    /// The environment variable holding the token, without `--token-file`.
    #[arg(long, default_value = "ADMIN_TOKEN")]
    token_env: String,
    /// Exit (status 0) once a poll shows this step (`idle`: no change in
    /// progress); status 3 if `--duration` runs out first.
    #[arg(long)]
    until: Option<String>,
    /// Seconds after which polling stops (0: never).
    #[arg(long, default_value_t = 0)]
    duration: u64,
    /// The log file (NDJSON); it must not exist. `-` writes to standard
    /// output.
    #[arg(long)]
    out: PathBuf,
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

/// Milliseconds since `since`, to the microsecond.
fn ms_since(since: Instant) -> f64 {
    (since.elapsed().as_secs_f64() * 1e6).round() / 1e3
}

/// The answer the app sent; `shard` and `map` from its `x-shard` and
/// `x-shard-map` headers.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Answer {
    status: u16,
    body: String,
    shard: Option<String>,
    map: Option<u64>,
}

/// One attempt's result: the answer, or why there was none.
async fn request(
    target: &str,
    method: &str,
    path: &str,
    headers: &str,
    body: &[u8],
    timeout: Duration,
) -> Result<Answer, String> {
    let host = target
        .strip_prefix("http://")
        .ok_or("target must be http://HOST:PORT")?
        .trim_end_matches('/');
    let attempt = async {
        let mut stream = TcpStream::connect(host)
            .await
            .map_err(|e| format!("connect:{}", e.kind()))?;
        let mut message = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        message.extend_from_slice(body);
        stream
            .write_all(&message)
            .await
            .map_err(|e| format!("write:{}", e.kind()))?;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .await
            .map_err(|e| format!("read:{}", e.kind()))?;
        parse(&raw)
    };
    tokio::time::timeout(timeout, attempt)
        .await
        .map_err(|_| "timeout".to_string())?
}

/// A `Connection: close` response (chunked bodies too).
fn parse(raw: &[u8]) -> Result<Answer, String> {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = text.split_once("\r\n\r\n").ok_or("truncated")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or("no-status")?;
    let header = |name: &str| {
        head.lines().skip(1).find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case(name)
                .then(|| v.trim().to_owned())
        })
    };
    let chunked = header("transfer-encoding").is_some_and(|v| v.contains("chunked"));
    let body = if chunked {
        dechunk(body).ok_or("bad-chunks")?
    } else {
        body.to_string()
    };
    Ok(Answer {
        status,
        body,
        shard: header("x-shard").filter(|s| !s.is_empty()),
        map: header("x-shard-map").and_then(|v| v.parse().ok()),
    })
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

/// `PATH/ACTOR/ENDPOINT`, with a leading slash.
fn actor_path(path: &str, actor: &str, endpoint: &str) -> String {
    [
        "",
        path.trim_matches('/'),
        actor,
        endpoint.trim_start_matches('/'),
    ]
    .join("/")
}

/// `http://HOST:PORT` and the path after it (`/` when there is none).
fn split_url(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("http://")?;
    let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
    let mut path = path.to_owned();
    path.insert(0, '/');
    Some((format!("http://{host}"), path))
}

/// A log of one JSON object per line, written whole.
#[derive(Clone)]
struct Log(Arc<Mutex<Box<dyn std::io::Write + Send>>>);

impl std::fmt::Debug for Log {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Log")
    }
}

impl Log {
    fn create(path: &PathBuf) -> Self {
        let out: Box<dyn std::io::Write + Send> = if path.as_os_str() == "-" {
            Box::new(std::io::stdout())
        } else {
            Box::new(
                std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path)
                    .unwrap_or_else(|e| panic!("{}: {e}", path.display())),
            )
        };
        Self(Arc::new(Mutex::new(out)))
    }
    fn line(&self, mut value: Value) {
        value["time"] = json!((now() * 1e6).round() / 1e6);
        let mut out = self.0.lock().unwrap();
        // One write per line, so a killed generator leaves whole lines.
        out.write_all(format!("{value}\n").as_bytes()).unwrap();
        out.flush().unwrap();
    }
}

/// Reads each metrics page into `LOG.AT-I.prom` and logs where it went.
async fn scrape(urls: &[String], log_path: &Path, at: &str, log: &Log) {
    for (i, url) in urls.iter().enumerate() {
        let Some((target, path)) = split_url(url) else {
            log.line(
                json!({"t": "scrape", "at": at, "url": url, "reason": "not http://HOST:PORT/PATH"}),
            );
            continue;
        };
        match request(&target, "GET", &path, "", b"", Duration::from_secs(10)).await {
            Ok(a) if a.status == 200 => {
                let mut file = log_path.as_os_str().to_owned();
                file.push(format!(".{at}-{i}.prom"));
                let file = PathBuf::from(file);
                std::fs::write(&file, a.body.as_bytes())
                    .unwrap_or_else(|e| panic!("{}: {e}", file.display()));
                log.line(json!({"t": "scrape", "at": at, "url": url, "file": file}));
            }
            Ok(a) => {
                log.line(json!({"t": "scrape", "at": at, "url": url, "reason": format!("http-{}", a.status)}));
            }
            Err(reason) => log.line(json!({"t": "scrape", "at": at, "url": url, "reason": reason})),
        }
    }
}

/// Raises the open-file limit to its hard limit: one connection per
/// request in flight, thousands at a knee. Returns the soft limit then.
fn raise_open_files() -> Option<u64> {
    #[cfg(unix)]
    {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
        let limit = getrlimit(Resource::Nofile);
        if limit.current < limit.maximum {
            let _ = setrlimit(
                Resource::Nofile,
                Rlimit {
                    current: limit.maximum,
                    maximum: limit.maximum,
                },
            );
        }
        getrlimit(Resource::Nofile).current
    }
    #[cfg(not(unix))]
    None
}

/// The phase, a fraction of one interval in `[0, 1)`.
fn phase_of(text: &str, seed: u64) -> Result<f64, String> {
    if text == "random" {
        return Ok(Rng::new(seed).unit());
    }
    match text.parse::<f64>() {
        Ok(p) if (0.0..1.0).contains(&p) => Ok(p),
        _ => Err(format!(
            "--phase must be a fraction in [0, 1) or `random`, not {text}"
        )),
    }
}

/// The wait before retry `failed + 1` (after `failed` failed attempts):
/// `first` doubled `failed - 1` times, at most `max`, drawn between half
/// and all of it by `unit` (in `[0, 1)`).
fn backoff(first: u64, max: u64, failed: u32, unit: f64) -> Duration {
    let full = first
        .saturating_mul(1u64 << failed.saturating_sub(1).min(20))
        .min(max);
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let ms = (full as f64 * (0.5 + unit / 2.0)) as u64;
    Duration::from_millis(ms)
}

/// xorshift64*: the jitter and a random phase (no cryptographic use).
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ now().to_bits();
        for b in seed.to_le_bytes() {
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

/// The value of write `n` of `key`: unique, padded to `bytes`.
fn value_of(generator: &str, key: &str, n: u64, bytes: usize) -> String {
    let mut value = format!("{generator}-{key}-{n}");
    if value.len() < bytes {
        value.extend(std::iter::repeat_n('.', bytes - value.len()));
    }
    value
}

/// Adds the answer's shard and map version to a log line, when it had them.
fn with_shard(mut line: Value, answer: &Answer) -> Value {
    if let Some(shard) = &answer.shard {
        line["shard"] = json!(shard);
    }
    if let Some(map) = answer.map {
        line["map"] = json!(map);
    }
    line
}

#[derive(Debug, Default)]
struct Counts {
    sent: AtomicU64,
    acked: AtomicU64,
    late: AtomicU64,
    errors: AtomicU64,
    timeouts: AtomicU64,
    gave_up: AtomicU64,
    refused: AtomicU64,
    reads: AtomicU64,
    read_ok: AtomicU64,
}

/// Key `index`'s operations, one at a time, every `interval`, from `start`.
#[allow(clippy::too_many_lines)]
async fn key_writer(
    args: Arc<RunArgs>,
    (actor_prefix, actors): (Arc<str>, usize),
    log: Log,
    counts: Arc<Counts>,
    index: usize,
    start: Instant,
    end: Instant,
) {
    let common = &args.common;
    let key = format!("{}{index}", args.key_prefix);
    let actor = format!("{actor_prefix}{}", index % actors);
    let path = actor_path(&common.path, &actor, &format!("kv/{key}"));
    let interval = Duration::from_secs_f64(args.keys as f64 / args.rate);
    let timeout = Duration::from_millis(common.timeout_ms);
    let mut rng = Rng::new(index as u64);
    let mut next = start;
    let mut node = index;
    let mut n: u64 = 0;
    let mut op: u64 = 0;
    while next < end {
        tokio::time::sleep_until(next.into()).await;
        next = (next + interval).max(Instant::now());
        op += 1;
        // Half the keys start with a read, so reads are half the operations
        // even when most keys are visited once.
        if args.reads && (op + index as u64).is_multiple_of(2) {
            let target = &common.targets[node % common.targets.len()];
            let t0 = Instant::now();
            let r = request(target, "GET", &path, "", b"", timeout).await;
            let ms = ms_since(t0);
            counts.reads.fetch_add(1, Ordering::Relaxed);
            let line = match &r {
                Ok(a) => {
                    if matches!(a.status, 200 | 404) {
                        counts.read_ok.fetch_add(1, Ordering::Relaxed);
                    }
                    with_shard(
                        json!({"t": "read", "key": key, "status": a.status.to_string(), "ms": ms, "target": target}),
                        a,
                    )
                }
                Err(e) => {
                    json!({"t": "read", "key": key, "status": e, "ms": ms, "target": target})
                }
            };
            log.line(line);
            node += 1;
            continue;
        }
        n += 1;
        let value = value_of(&args.generator, &key, n, args.value_bytes);
        let sent_at = Instant::now();
        log.line(json!({"t": "sent", "key": key, "n": n, "value": value}));
        counts.sent.fetch_add(1, Ordering::Relaxed);
        let deadline = sent_at + Duration::from_secs(args.give_up_secs);
        let mut failed: u32 = 0;
        loop {
            let target = &common.targets[node % common.targets.len()];
            let err = |reason: &str| {
                log.line(json!({
                    "t": "err", "key": key, "n": n, "value": value,
                    "target": target, "reason": reason, "ms": ms_since(sent_at),
                }));
            };
            // The attempt may run until the write is given up: past
            // `timeout` it is logged, then waited for, so no other attempt
            // of this write starts while it may still be applied.
            let hard = deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1));
            let attempt = request(target, "PUT", &path, "", value.as_bytes(), hard);
            tokio::pin!(attempt);
            let (result, late) = match tokio::time::timeout(timeout, &mut attempt).await {
                Ok(r) => (r, false),
                Err(_) => {
                    err("timeout");
                    counts.timeouts.fetch_add(1, Ordering::Relaxed);
                    (attempt.await, true)
                }
            };
            match result {
                Ok(a) if a.status == 200 => {
                    let version = a.body.trim().parse::<u64>().ok();
                    let mut line = with_shard(
                        json!({
                            "t": "ack", "key": key, "n": n, "value": value,
                            "version": version, "target": target,
                            "attempts": failed + 1, "ms": ms_since(sent_at),
                        }),
                        &a,
                    );
                    if late {
                        line["late"] = json!(true);
                        counts.late.fetch_add(1, Ordering::Relaxed);
                    }
                    log.line(line);
                    counts.acked.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                Ok(a) if a.status < 500 => {
                    err(&format!("refused-{}", a.status));
                    counts.refused.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                Ok(a) => err(&format!("http-{}", a.status)),
                // The timeout was logged; the attempt then ran out of time.
                Err(reason) if late && reason == "timeout" => {}
                Err(reason) if late => err(&format!("late-{reason}")),
                Err(reason) => err(&reason),
            }
            failed += 1;
            counts.errors.fetch_add(1, Ordering::Relaxed);
            node += 1;
            let wait = backoff(args.retry_ms, args.retry_max_ms, failed, rng.unit());
            if (args.max_attempts > 0 && failed >= args.max_attempts)
                || Instant::now() + wait >= deadline
            {
                err("gave-up");
                counts.gave_up.fetch_add(1, Ordering::Relaxed);
                break;
            }
            tokio::time::sleep(wait).await;
        }
        node += 1;
    }
}

async fn run(args: RunArgs) {
    assert!(args.rate > 0.0, "--rate must be positive");
    let actors = match args.actors_per_rate {
        Some(x) => {
            assert!(x > 0.0, "--actors-per-rate must be positive");
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let n = (x * args.rate).ceil().max(1.0) as usize;
            n
        }
        None => args.actors,
    };
    assert!(
        args.keys > 0 && actors > 0,
        "--keys and --actors must be positive"
    );
    let actor_prefix: Arc<str> = if args.actors_per_rate.is_some() {
        format!("{}{}-", args.actor_prefix, args.generator).into()
    } else {
        args.actor_prefix.as_str().into()
    };
    let seed = args
        .generator
        .bytes()
        .fold(0u64, |h, b| h.wrapping_mul(31).wrapping_add(u64::from(b)));
    let phase = phase_of(&args.phase, seed).unwrap_or_else(|e| panic!("{e}"));
    let open_files = raise_open_files();
    let log = Log::create(&args.log);
    log.line(json!({
        "t": "start",
        "gen": args.generator,
        "targets": args.common.targets,
        "path": args.common.path,
        "keys": args.keys,
        "key_prefix": args.key_prefix,
        "actors": actors,
        "actor_prefix": &*actor_prefix,
        "rate": args.rate,
        "phase": phase,
        "duration": args.duration,
        "retry_ms": args.retry_ms,
        "retry_max_ms": args.retry_max_ms,
        "max_attempts": args.max_attempts,
        "give_up_secs": args.give_up_secs,
        "timeout_ms": args.common.timeout_ms,
        "value_bytes": args.value_bytes,
        "reads": args.reads,
        "open_files": open_files,
    }));
    scrape(&args.scrape, &args.log, "start", &log).await;
    let counts = Arc::new(Counts::default());
    let args = Arc::new(args);
    let begin = Instant::now();
    let end = begin + Duration::from_secs(args.duration);
    let mut tasks = Vec::new();
    for index in 0..args.keys {
        // Keys start 1 / rate apart, so the operations are spread over one
        // interval, shifted by this generator's phase.
        let start = begin + Duration::from_secs_f64((index as f64 + phase) / args.rate);
        tasks.push(tokio::spawn(key_writer(
            args.clone(),
            (actor_prefix.clone(), actors),
            log.clone(),
            counts.clone(),
            index,
            start,
            end,
        )));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let seconds = begin.elapsed().as_secs_f64();
    scrape(&args.scrape, &args.log, "end", &log).await;
    let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
    let summary = json!({
        "t": "end",
        "sent": load(&counts.sent),
        "acked": load(&counts.acked),
        "late": load(&counts.late),
        "errors": load(&counts.errors),
        "timeouts": load(&counts.timeouts),
        "gave_up": load(&counts.gave_up),
        "refused": load(&counts.refused),
        "reads": load(&counts.reads),
        "read_ok": load(&counts.read_ok),
        "seconds": seconds,
    });
    log.line(summary.clone());
    eprintln!("{summary}");
}

/// The operator token: the file's `ADMIN_TOKEN=` line, or its whole text.
fn token_from_file(text: &str) -> Option<String> {
    let line = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("ADMIN_TOKEN="))
        .unwrap_or(text);
    Some(line.trim().to_owned()).filter(|t| !t.is_empty())
}

/// The fields of a status answer: `op=N source=S step=STEP target=T ...`,
/// or `idle last_ended=N`. `target` is logged as `shard`; a value that is
/// a number is logged as one.
fn status_fields(raw: &str) -> Value {
    let raw = raw.trim();
    let mut fields = json!({"raw": raw});
    let words = if let Some(rest) = raw.strip_prefix("idle") {
        fields["step"] = json!("idle");
        rest
    } else {
        raw
    };
    for word in words.split_whitespace() {
        let Some((name, v)) = word.split_once('=') else {
            continue;
        };
        let name = if name == "target" { "shard" } else { name };
        if name == "raw" || name == "t" || name == "time" {
            continue;
        }
        fields[name] = match v.parse::<u64>() {
            Ok(n) if name != "source" && name != "shard" && name != "step" => json!(n),
            _ => json!(v),
        };
    }
    fields
}

/// Polls until `--duration` (false when `--until` was given and never
/// seen) or until the `--until` step (true).
async fn status(args: StatusArgs) -> bool {
    let token = match &args.token_file {
        Some(path) => token_from_file(
            &std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display())),
        ),
        None => std::env::var(&args.token_env)
            .ok()
            .filter(|t| !t.is_empty()),
    }
    .expect("no operator token (--token-file, or the variable --token-env names)");
    let headers = format!("Authorization: Bearer {token}\r\n");
    let common = &args.common;
    let path = actor_path(&common.path, &args.actor, "admin/status");
    let timeout = Duration::from_millis(common.timeout_ms);
    let interval = Duration::from_millis(args.interval_ms);
    let mut wait = interval;
    let stop = (args.duration > 0).then(|| Instant::now() + Duration::from_secs(args.duration));
    let log = Log::create(&args.out);
    let mut last: Option<String> = None;
    let mut node = 0;
    loop {
        let started = Instant::now();
        let mut answered = false;
        // A node that does not answer is skipped for the next, in the same poll.
        for _ in 0..common.targets.len() {
            let target = &common.targets[node % common.targets.len()];
            match request(target, "GET", &path, &headers, b"", timeout).await {
                Ok(a) if a.status == 200 => {
                    let fields = status_fields(&a.body);
                    let step = fields["step"].as_str().map(str::to_owned);
                    if last.as_deref() != Some(a.body.trim()) {
                        let mut line = fields;
                        line["t"] = json!("status");
                        line["target"] = json!(target);
                        log.line(line);
                        last = Some(a.body.trim().to_owned());
                    }
                    if args.until.is_some() && step == args.until {
                        return true;
                    }
                    answered = true;
                    break;
                }
                Ok(a) => {
                    let reason = format!("http-{} {}", a.status, a.body.trim());
                    log.line(json!({"t": "poll-err", "target": target, "reason": reason}));
                    // A refused token is not a node down.
                    assert!(a.status != 403, "{target}: the operator token was refused");
                }
                Err(reason) => {
                    log.line(json!({"t": "poll-err", "target": target, "reason": reason}));
                }
            }
            node += 1;
        }
        // No node answered: wait longer before asking again, so a poller
        // does not add to the load of a node that is already slow.
        wait = if answered {
            interval
        } else {
            (wait * 2).min(Duration::from_secs(5).max(interval))
        };
        if stop.is_some_and(|s| Instant::now() >= s) {
            return args.until.is_none();
        }
        tokio::time::sleep_until((started + wait).into()).await;
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    match Cli::parse().command {
        Command::Run(args) => runtime.block_on(run(args)),
        Command::Status(args) => {
            let until = args.until.clone();
            if !runtime.block_on(status(args)) {
                eprintln!("shardload status: --duration ran out before step {until:?}");
                std::process::exit(3);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_chunked_answers() {
        let plain = b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n42\n";
        let a = parse(plain).unwrap();
        assert_eq!((a.status, a.body.as_str()), (200, "42\n"));
        assert_eq!((a.shard, a.map), (None, None));
        let chunked =
            b"HTTP/1.1 503 Service Unavailable\r\ntransfer-encoding: chunked\r\n\r\n6\r\nretry:\r\n2\r\n x\r\n0\r\n\r\n";
        let a = parse(chunked).unwrap();
        assert_eq!((a.status, a.body.as_str()), (503, "retry: x"));
        assert_eq!(parse(b"HTTP/1.1 200 OK\r\n").unwrap_err(), "truncated");
    }

    #[test]
    fn reads_the_shard_headers() {
        let raw = b"HTTP/1.1 200 OK\r\nX-Shard: users.3\r\nx-shard-map: 7\r\ncontent-length: 2\r\n\r\n5\n";
        let a = parse(raw).unwrap();
        assert_eq!(a.shard.as_deref(), Some("users.3"));
        assert_eq!(a.map, Some(7));
        let line = with_shard(json!({"t": "ack"}), &a);
        assert_eq!(line["shard"], "users.3");
        assert_eq!(line["map"], 7);
    }

    #[test]
    fn reads_the_token_from_an_env_file_or_raw() {
        assert_eq!(
            token_from_file("# x\nADMIN_TOKEN=abc\n").as_deref(),
            Some("abc")
        );
        assert_eq!(token_from_file("  abc\n").as_deref(), Some("abc"));
        assert_eq!(token_from_file("\n"), None);
    }

    #[test]
    fn splits_a_status_answer() {
        let busy =
            status_fields("op=3 source=users.0 step=copying target=users.1 pages=12 closed_ms=0\n");
        assert_eq!(busy["op"], 3);
        assert_eq!(busy["source"], "users.0");
        assert_eq!(busy["step"], "copying");
        assert_eq!(busy["shard"], "users.1");
        assert_eq!(busy["pages"], 12);
        assert_eq!(busy["closed_ms"], 0);
        let idle = status_fields("idle last_ended=4\n");
        assert_eq!(idle["step"], "idle");
        assert_eq!(idle["last_ended"], 4);
    }

    #[test]
    fn builds_actor_paths_and_splits_urls() {
        assert_eq!(
            actor_path("/actor/app/", "w0", "kv/k1"),
            "/actor/app/w0/kv/k1"
        );
        assert_eq!(
            actor_path("actor/app", "status", "/admin/status"),
            "/actor/app/status/admin/status"
        );
        assert_eq!(
            split_url("http://n1:9200/metrics"),
            Some(("http://n1:9200".into(), "/metrics".into()))
        );
        assert_eq!(
            split_url("http://h:1"),
            Some(("http://h:1".into(), "/".into()))
        );
        assert_eq!(split_url("https://h/x"), None);
    }

    #[test]
    fn backs_off_doubling_up_to_the_cap() {
        let at = |failed, unit| backoff(250, 8000, failed, unit).as_millis();
        assert_eq!(at(1, 0.999_999), 249);
        assert_eq!(at(1, 0.0), 125);
        assert_eq!(at(2, 0.0), 250);
        assert_eq!(at(3, 0.0), 500);
        assert_eq!(at(6, 0.0), 4000);
        assert_eq!(at(7, 0.0), 4000);
        assert_eq!(at(40, 0.0), 4000);
    }

    #[test]
    fn reads_the_phase() {
        assert!((phase_of("0", 1).unwrap()).abs() < f64::EPSILON);
        assert!((phase_of("0.5", 1).unwrap() - 0.5).abs() < f64::EPSILON);
        assert!(phase_of("1", 1).is_err());
        assert!(phase_of("-0.1", 1).is_err());
        assert!(phase_of("x", 1).is_err());
        let r = phase_of("random", 7).unwrap();
        assert!((0.0..1.0).contains(&r));
    }

    #[test]
    fn pads_values() {
        assert_eq!(value_of("g0", "k1", 2, 0), "g0-k1-2");
        assert_eq!(value_of("g0", "k1", 2, 10), "g0-k1-2...");
        assert_eq!(value_of("g0", "k1", 2, 3), "g0-k1-2");
    }

    /// A node that answers every request `200 5` after `delay`, counting
    /// connections; returns its `http://` target and the count.
    async fn slow_node(delay: Duration) -> (String, Arc<AtomicU64>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!("http://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicU64::new(0));
        let seen = connections.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                seen.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    tokio::time::sleep(delay).await;
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nx-shard: users.0\r\nx-shard-map: 2\r\ncontent-length: 2\r\n\r\n5\n")
                        .await;
                });
            }
        });
        (target, connections)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waits_for_a_timed_out_attempt_and_counts_its_late_answer() {
        let (target, connections) = slow_node(Duration::from_millis(400)).await;
        let log = std::env::temp_dir().join(format!(
            "shardload-test-{}-{}.ndjson",
            std::process::id(),
            now().to_bits()
        ));
        let cli = Cli::parse_from([
            "shardload",
            "run",
            "--target",
            &target,
            "--keys",
            "1",
            "--rate",
            "1",
            "--duration",
            "1",
            "--timeout-ms",
            "50",
            "--retry-ms",
            "10",
            "--give-up-secs",
            "5",
            "--log",
            log.to_str().unwrap(),
        ]);
        let Command::Run(args) = cli.command else {
            panic!("not run")
        };
        run(args).await;
        let text = std::fs::read_to_string(&log).unwrap();
        std::fs::remove_file(&log).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let of = |t: &str| lines.iter().filter(|l| l["t"] == t).count();
        // One write: its attempt timed out, was waited for, and its answer counted.
        assert_eq!(of("sent"), 1, "{text}");
        assert_eq!(of("err"), 1, "{text}");
        assert_eq!(of("ack"), 1, "{text}");
        let ack = lines.iter().find(|l| l["t"] == "ack").unwrap();
        assert_eq!(ack["late"], true);
        assert_eq!(ack["attempts"], 1);
        assert_eq!(ack["shard"], "users.0");
        assert_eq!(ack["map"], 2);
        assert!(ack["ms"].as_f64().unwrap() >= 400.0, "{ack}");
        assert_eq!(
            connections.load(Ordering::Relaxed),
            1,
            "a second attempt started"
        );
    }
}
